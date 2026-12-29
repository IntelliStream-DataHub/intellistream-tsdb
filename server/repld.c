/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's replication driver (docs/design-cluster.md 5.1-5.4; r3d-stream). One `struct rvol` per cluster volume this
 * server holds: a `repl` core (src/repl.h), its thread, and the volume's engine, which it takes by reference for each
 * step (tsdb_cvol_ref), never across a swap. The data links (server/peerlink.h) are the node's: every node dials a log
 * and a bulk link to each server it shares a volume with, sends on the ones it dialed and takes frames from the ones it
 * accepted; the payloads are server/replwire.h's and carry the volume number.
 *
 * The core is sans-IO; this file carries its actions out, in order, on the volume's thread:
 *   WRITE     a replica: replica_append of the record's bytes, at the segment and offset they have at the leader (the
 *             APPEND being handled holds them). The leader's own records are the engine's: nothing to do (an EPOCH
 *             marker of a leader that is still a replica engine: replica_epoch_begin, whose position must be the one the
 *             core gave it).
 *   SYNC      a replica: deferred until the inbox is empty (group commit: one fdatasync for every APPEND that came in
 *             meanwhile), then replica_sync and repl_synced(replica_durable_end): a COMMIT marker is not durable before
 *             its files are staged. The writer: its WAL syncs itself; jr_ops.synced reports each move (repl_synced).
 *   TRUNCATE  replica_cut.   SAVE  the REPL file (replfile_save: fdatasync) before anything that follows, then the floor
 *             to the engine (replica_floor_saved; the leader's keep bound, eng_leader_keep).
 *   SEND      the core's message on the log link of its addressee; an APPEND gets its records here (below).
 *   APPLY     replica_apply, or eng_leader_commit on the writer. A leader that is still a replica engine promotes
 *             itself once the commit point passed its EPOCH marker (tsdb_cvol_replace: replica_promote, then
 *             eng_leader_attach before the writer is listed, so no write goes unreplicated).
 *   REPLY     the writer's waits are the engine's (eng_leader_wait); REPL_MOVED deposes it.
 *   FAIL      the volume stops: deposed, quiesced, reported failed (DECISION D13; the process goes on).
 * Messages from peers go through the volume's inbox (their bytes copied), and the thread hands one to the core and
 * carries out every action it caused before it takes the next: a WRITE needs that message's bytes.
 *
 * Records on the wire are WAL records, byte for byte. The core's records on the leader are admissions (one repl_write
 * per jr_ops.admit), several of which may join one WAL rows record, so the driver keeps its own cursor per peer
 * (`sent`, a WAL record end) and the core's SEND APPEND says only where the peer wants to be (`want`) or that it has to
 * go back (a resync). The writer's records go out at once from jr_ops.bytes (after the leader's write(), before its
 * fdatasync, design 5.1 step 2) to every peer whose cursor is at their start; a peer behind is caught up from the log
 * (replica_read, which on the writer reads its kept segments and the current one as far as it is written). A resync
 * moves the cursor back only once what was sent after it has had RESEND_MS to arrive: the core's heartbeat acks ask for
 * a resync every time, and in-flight records would otherwise be sent twice. "Had time to arrive" is also the peer's
 * acknowledged end standing still for LOST_MS while the cursor is ahead of it: under writes that never pause the fast
 * path moves the cursor (and sent_ms) with every record, and a peer that refuses them all for a gap (a replica
 * restarted below the cursor) was never sent the records it lacks (the merge's jepsen-cluster kill run: a replica's log
 * stayed where it died for 30 minutes; rejoin, mutant fastride).
 *
 * rec_find answers from the driver's index of WAL record starts (fed by the leader's bytes and the replica's WRITEs,
 * built at open by reading the log), and (pos, 1) for a position the writer admitted but has not written yet.
 *
 * Mutants (TSDB_REPLD_MUTANT, tests only; NOTES of r3d-stream says which test catches each): `commitbyleader` commits
 * at the writer's own durable end, `ackbeforesync` has a follower report its written end as durable without a sync,
 * `floornotsaved` skips the REPL file's SAVE, `nodepose` never deposes a failed writer, `noquiesce` leaves a failed
 * volume's engine reachable (D13; test_cluster writerfail catches both); test_cluster repcheck catches `floornottold`
 * (a replica's saved floor never reaches its engine: its flushed segments stay), `unsureignored` (an unsure REPL taken
 * as it stands) and `admitnocheck` (no check of the core's position against the log number), and measures
 * `nofastpath` (records go out on the tick only; caught only by the latency bound TSDB_TEST_ACK_MS that
 * tests/repld_mutants.sh sets); `hbnoclamp` (a heartbeat names positions not sent yet) SURVIVES: no scenario delays a
 * link yet;
 * `nocursorup` never moves a peer's cursor up to what it acknowledged (repcheck's `stalesent` step catches it);
 * `fastride` moves the cursor back on a resync only once sent_ms is RESEND_MS old (rejoin).
 * `nojoinhold` holds no commit point for a learner close behind (join_hold_ticks 0: it joins only in a pause of the
 * writes; rejoinsteady), `inboxstarve` gives the inbox no time after a tick while the next one is due (a catch-up read
 * longer than a tick starved the other peers' ACKs; rejoinslow), `opennohold` starts a replica's core with its whole
 * log durable, past a COMMIT marker whose file it has not staged (reopenhold), `tickstretch` drops the ticks a slow
 * catch-up step made late, so the core's clock (isr_lag, the join hold) runs slower than the wall's (tickwall),
 * `stepcurrentonly` runs catch-up steps only on ticks that are not late (a thread always late never catches a peer
 * up: rejoinlate), `stallcatchup` catches a stop of the whole process up in ticks and counts its own stop as its peers'
 * silence (jointpause).
 * `demotestaleidx` rebuilds a deposed writer's index of record starts over the entry its old engine pushed after demote
 * cleared it (core_build), so the cut of its uncommitted tail stops the volume (deposetail).
 * `commitpastremoved` takes an ISR request as the record at once, before the metadata group commits it (isr),
 * `nominisr` never checks min_isr (minisr), `ackbelowminisr` hands the writer a commit point reached after a shrink
 * below min_isr (minisr), `nocap` keeps the leader's segments for a lagging replica without the caps repl_retain_mb and
 * repl_retain_s (keepcap), `noseal` leaves an idle leader's last segment unsealed (no idle flush; the NOW markers go
 * on) (idleseal), `keepwritten` keeps the leader's segments by its peers' written ends, not their durable ones
 * (replicate); tests/repld_mutants.sh names the rest and pins each mutant to its scenario's FAIL line.
 * Faults for tests, TSDB_REPLD_TEST=NAME[,NAME]: `admithold` holds one marker's admit until a transfer drains (admit_held); `dropbulk` has the first bulk file this process receives taken as staged but not kept, so its COMMIT marker finds
 * the file missing and FETCHes it; `fetchlate` has a replica send its first FETCH of a name only 5 s after it found
 * the file missing (the leader has sealed and flushed the marker's segment by then); `fetchhold` has it send none while
 * <dir>/fetchhold exists, and say so once per name; `nofetch` has a replica send no
 * FETCH at all and say once per name that it withholds it (reopenhold kills it there); `syncpause` has a replica's
 * SYNCs wait 4 s after its core's open (its ACKs carry the durable end it opened with; reopenhold); `synchold` holds a
 * replica's SYNCs while <dir>/synchold exists (drvcheck-ack); `promotewait` waits 1 s between
 * the promotion's engine swap and the mode M_WRITER
 * (writes then reach the new writer while the driver still promotes: they must be refused for a retry, never depose
 * it); `noclock` has a leader write no NOW markers and no idle seal (writersync); `skippos` has one admit take a
 * position more once the file <dir>/skippos exists (the check in op_admit must
 * fail the volume before the write is acknowledged); `stalesent` sets one peer's cursor (of a peer that acknowledged
 * since the file appeared) back to 0 once the file <dir>/stalesent exists and the leader's log starts above position 1, so 0 is below the log's start (what a resync
 * that raced records in flight left behind; the cursor must move up to what the peer acknowledged, or it is never sent
 * another record; with the log still starting at 1 the catch-up from 0 finds every record and the fault proves
 * nothing: `nocursorup` survived such a run); `slowread` has every catch-up
 * read take SLOW_READ_MS more (a slow disk or NFS); `slowtick` has a writer's catch-up step take SLOW_TICK_MS at every
 * tick it runs (tickwall); `latetick` has every tick of a writer take LATE_TICK_MS more (rejoinlate); `drainhold` keeps
 * a transfer's drain from READY while <dir>/drainhold exists (rtransfer.c, transferraftdrain); `slowack` has a replica's ACKs report the durable end it had
 * SLOW_ACK_MS before (a far replica: always a few writes behind the leader's end while it keeps up); `steadysend` has
 * the last send to a peer count as new while <dir>/steadysend exists, as under writes that never pause (rejoin);
 * `steadycommit` has a writer take a learner's ACK for one position short of its commit point while <dir>/steadycommit
 * exists and the commit point is not held for that learner: again as under writes that never pause (rejoinsteady);
 * `demotehold` keeps a deposed writer's engine open while <dir>/demotehold exists (ecgc); `promotehold` keeps a new
 * leader from its reopen as the writer while <dir>/promotehold exists, for a minute at most (leadlate);
 * `latebytes` holds
 * the writer's first rows record written while <dir>/latebytes exists in op_bytes, after its write(), until a demote has
 * begun (deposetail); `lateappend` holds one, and the demote, until the core follows a newer epoch (lateappend), and
 * `oldsender` then sends it under that epoch, as versions before may_append_locked() did.
 * TSDB_REPLD_TRACE=1 (debugging; jepsen-cluster passes the environment on) logs every 2 s per volume a line of the
 * core's state (repl_debug: per peer next, match, acked) and the driver's cursors (sent, want, acked, ages, link).
 */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "../src/compat.h"
#include <time.h>
#include <unistd.h>

#include "repld.h"
#include "chunkpeer.h"
#include "creport.h"
#include "cvol.h"
#include "disks.h"
#include "tsdb_protocol.h"
#include "crashpt.h"
#include "peerlink.h"
#include "replwire.h"
#include "../src/cvol.h"
#include "../src/eccold.h"
#include "../src/ecapply.h"
#include "../src/ecdiverge.h"
#include "../src/ecsalvage.h"
#include "../src/ecunsettle.h"
#include "../src/marker.h"
#include "../src/repl.h"
#include "../src/replfile.h"
#include "../src/replica.h"
#include "../src/snapshot.h"

#include "repld_int.h"
#include "retain.h"
#include "rset.h"
#include "rsnap.h"
#include "rtransfer.h"
#include "scrubd.h"
#include "stagepool.h"

struct repld_g G = {.mu = PTHREAD_MUTEX_INITIALIZER};

/* Guards unlocked plink_send/plink_sendv calls against repld_stop() -> peerlink_free(G.pl).
 * Dekker seq_cst fence: senders increment pl_inflight before checking pl_stopping; repld_stop() sets pl_stopping = 1
 * before waiting for pl_inflight == 0, establishing happens-before between every unlocked send and peerlink_free(). */
static _Atomic uint32_t pl_inflight;
static _Atomic int pl_stopping;

static int pl_send_enter(void)
{
    atomic_fetch_add_explicit(&pl_inflight, 1, memory_order_seq_cst);
    if (atomic_load_explicit(&pl_stopping, memory_order_seq_cst)) {
        atomic_fetch_sub_explicit(&pl_inflight, 1, memory_order_release);
        return 0;
    }
    return 1;
}

static void pl_send_leave(void)
{
    atomic_fetch_sub_explicit(&pl_inflight, 1, memory_order_seq_cst);
}

static void repld_collect_peerlink_bytes(void *ctx, struct creport_sink *sink)
{
    (void)ctx;
    if (!pl_send_enter())
        return;
    pthread_mutex_lock(&G.mu);
    struct peerlink *pl = G.pl;
    pthread_mutex_unlock(&G.mu);
    if (pl) {
        struct pl_stats ps;
        peerlink_stats(pl, &ps);
        struct creport_label l_out = {"dir", "out"};
        struct creport_label l_in = {"dir", "in"};
        struct creport_label l_bulk = {"dir", "bulk"};
        creport_sink_put_u64(sink, &l_out, 1, ps.bytes_out);
        creport_sink_put_u64(sink, &l_in, 1, ps.bytes_in);
        creport_sink_put_u64(sink, &l_bulk, 1, ps.bulk_bytes);
    }
    pl_send_leave();
}

void say(const char *fmt, ...)
{
    char b[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    fprintf(stderr, "tsdbd: replication: %s\n", b);
}

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

struct rvol *vol_find(uint32_t number)
{
    struct rvol *rv = NULL;
    pthread_mutex_lock(&G.mu);
    for (uint32_t i = 0; i < G.nvols && !rv; i++)
        if (G.vols[i]->number == number)
            rv = G.vols[i];
    if (rv)
        rv->refs++;
    pthread_mutex_unlock(&G.mu);
    return rv;
}

/* whether volume `number` has a driver listed (no reference kept) */
static int vol_listed(uint32_t number)
{
    struct rvol *rv = vol_find(number);
    vol_put(rv);
    return rv != NULL;
}

/* Frees a driver nobody refers to any more (vol_put's last reference): its thread joined, its engine closed (so no
 * jr_ops hook runs on it), unlisted, and no vol_find holder left. What it owns goes with it: the core, the REPL handle
 * and state, the record index, the message arrays, the inbox items posted after its thread stopped, R4's state. */
static void vol_free(struct rvol *rv)
{
    repl_free(rv->core);
    if (rv->rf)
        replfile_close(rv->rf);
    replfile_state_free(&rv->st);
    free(rv->idx);
    free(rv->hist);
    free(rv->recs);
    free(rv->lens);
    free(rv->coff);
    for (struct item *it = rv->in_head, *nx; it; it = nx) {
        nx = it->next;
        free(it);
    }
    free(rv->set);
    free(rv->tr); /* rv->snap is rsnap.c's static marker, never allocated */
    pthread_cond_destroy(&rv->in_space);
    pthread_cond_destroy(&rv->cv);
    pthread_mutex_destroy(&rv->mu);
    free(rv);
}

void vol_put(struct rvol *rv)
{
    if (!rv)
        return;
    pthread_mutex_lock(&G.mu);
    int last = --rv->refs == 0;
    pthread_mutex_unlock(&G.mu);
    if (last)
        vol_free(rv);
}

static int node_index(const struct rvol *rv, uint32_t node)
{
    for (uint32_t i = 0; i < rv->rec.nrep; i++)
        if (rv->rec.rep[i].node == node)
            return (int)i;
    return -1;
}

static int peer_in_isr_locked(const struct rvol *rv, int idx)
{
    if (idx < 0 || (uint32_t)idx >= rv->rec.nrep)
        return 0;
    uint32_t node = rv->rec.rep[idx].node;
    for (uint32_t i = 0; i < rv->rec.nisr && i < META_REPLICAS_MAX; i++)
        if (rv->rec.isr[i] == node)
            return 1;
    return 0;
}

static int self_in_isr_locked(const struct rvol *rv)
{
    return peer_in_isr_locked(rv, rv->self);
}

static int isr_full_locked(const struct rvol *rv)
{
    for (uint32_t i = 0; i < rv->rec.nisr && i < META_REPLICAS_MAX; i++) {
        int k = node_index(rv, rv->rec.isr[i]);
        if (k >= 0 && k != rv->self && rv->peer[k].full)
            return 1;
    }
    return 0;
}

static int vol_local_full(uint32_t v)
{
    if (cluster_fill_override_active())
        return cluster_self_full();
    if (disks_usage_active())
        return disks_vol_full(v);
    return cluster_self_full();
}

static uint8_t vol_local_fill_pct(uint32_t v)
{
    if (cluster_fill_override_active() || !disks_usage_active())
        return cluster_get_fill_pct();
    uint8_t pct = disks_vol_fill_pct(v);
    return pct != 0xff ? pct : cluster_get_fill_pct();
}

static int vol_full_locked(const struct rvol *rv)
{
    return vol_local_full(rv->number) || isr_full_locked(rv);
}

/* R12 (D7): checks whether this damaged follower should ask to leave the ISR via RW_ACK_DAMAGED.
 * Only asks to leave when (nisr - 1) >= min_isr (or when already out of ISR so the leader does not re-add it).
 * If stuck at min_isr, logs clearly once and marks tsdb_young_scrub_min_isr_held=1. A damaged leader keeps leading. */
static int damaged_want_leave_locked(struct rvol *rv)
{
    if (rv->mode != M_REPLICA || rv->failed || !scrubd_vol_damaged(rv->number)) {
        scrubd_set_min_isr_held(rv->number, 0);
        rv->dmg_leave_said = 0;
        rv->dmg_minisr_said = 0;
        return 0;
    }
    if (!self_in_isr_locked(rv)) {
        scrubd_set_min_isr_held(rv->number, 0);
        return 1; /* already out of ISR: keep advertising damaged so leader does not re-add us */
    }
    uint32_t min_isr = rv->rec.min_isr ? rv->rec.min_isr : 1;
    int can_leave = rv->rec.nisr > 1 && rv->rec.nisr - 1 >= min_isr;
#ifdef TSDB_TEST_HOOKS
    if (G.mutant == RM_YOUNGLB)
        can_leave = 1;
#endif
    if (can_leave) {
        scrubd_set_min_isr_held(rv->number, 0);
        rv->dmg_minisr_said = 0;
        if (!rv->dmg_leave_said) {
            say("volume %" PRIu32 ": damaged replica asks to leave ISR (nisr %" PRIu32 ", min_isr %" PRIu32 ")",
                rv->number, rv->rec.nisr, min_isr);
            rv->dmg_leave_said = 1;
        }
        return 1;
    }
    scrubd_set_min_isr_held(rv->number, 1);
    if (!rv->dmg_minisr_said) {
        say("volume %" PRIu32 ": damaged replica stays in ISR (leaving would drop below min_isr: nisr %" PRIu32
            ", min_isr %" PRIu32 ")", rv->number, rv->rec.nisr, min_isr);
        rv->dmg_minisr_said = 1;
    }
    return 0;
}

/* R12 (D7): on the volume leader, keeps every damaged follower out of ISR joins via repl_set_nojoin() and shrinks
 * one in-ISR damaged follower at a time through repl_leave() (respecting min_isr, unless planted mutant
 * youngleavebelow is active). Never interferes with an active replica move's repl_leave slot.
 * The join side keeps the same min_isr guard as the leave: while the ISR is below min_isr (a healthy member was away
 * past isr_lag) a damaged follower may join, as it would have stayed had it been in the ISR. Kept out, it left the
 * volume refusing every write for good: no healthy member to join, and r12-heal resets a damaged replica only while
 * healthy ISR >= min_isr (test_cluster youngscrub, step 4b). Joins go one at a time, and once the ISR is back at
 * min_isr the others are kept out again. */
static void damaged_leader_sync_locked(struct rvol *rv)
{
    if (rv->mode != M_WRITER || rv->failed || !rv->core || !repl_is_leader(rv->core))
        return;
    uint32_t dmg_mask = 0;
    int pick_in = -1;
    for (int k = 0; k < (int)rv->rec.nrep && k < REPL_MAX_NODES; k++) {
        if (k == rv->self || !rv->peer[k].damaged)
            continue;
        dmg_mask |= 1u << k;
        if (pick_in < 0 && peer_in_isr_locked(rv, k))
            pick_in = k;
    }
    uint32_t min_isr = rv->rec.min_isr ? rv->rec.min_isr : 1;
    int below = rv->rec.nisr < min_isr;
    if (below && dmg_mask && !rv->dmg_below_said) {
        say("volume %" PRIu32 ": ISR of %" PRIu32 " below min_isr %" PRIu32 ": damaged followers may join it",
            rv->number, rv->rec.nisr, min_isr);
        rv->dmg_below_said = 1;
    } else if (!below) {
        rv->dmg_below_said = 0;
    }
    repl_set_nojoin(rv->core, below ? 0 : dmg_mask);

    int move_active = 0;
    for (uint32_t k = 0; k < rv->rec.nrep && k < META_REPLICAS_MAX; k++)
        if (rv->rec.rep[k].replaces)
            move_active = 1;
    if (move_active || rset_drop_nomove(rv))
        return;

    if (G.mutant == RM_SETKEEPLEAVE)
        return; /* the leaving member that the mutant keeps at a set change (rset.c) would be cleared here instead */
    int lv = repl_leaving(rv->core);
    if (lv >= 0 && (uint32_t)lv < rv->rec.nrep && (!rv->peer[lv].damaged || !peer_in_isr_locked(rv, lv))) {
        if (!rv->peer[lv].damaged)
            say("volume %" PRIu32 ": follower %d (node %" PRIu32 ") no longer reports damaged; clearing leave",
                rv->number, lv, rv->rec.rep[lv].node);
        repl_leave(rv->core, -1, 0);
        lv = -1;
    }
    if (lv >= 0 || pick_in < 0)
        return;

    uint32_t leave_min = min_isr;
#ifdef TSDB_TEST_HOOKS
    if (G.mutant == RM_YOUNGLB)
        leave_min = 1;
#endif
    if (repl_leave(rv->core, pick_in, leave_min) == REPL_OK) {
        say("volume %" PRIu32 ": damaged follower %d (node %" PRIu32
            ") asks to leave ISR through core (leave_min %" PRIu32 ")",
            rv->number, pick_in, rv->rec.rep[pick_in].node, leave_min);
    }
}

static void full_sync_locked(struct rvol *rv)
{
    int f = isr_full_locked(rv);
    if (f != rv->isr_full) {
        rv->isr_full = f;
        __atomic_add_fetch(&G.nfull_isr, f ? 1 : -1, __ATOMIC_RELEASE);
    }
    if (rv->mode == M_WRITER && !rv->failed) {
        struct eng *edb = G.t ? tsdb_cvol_ref(G.t, rv->number) : NULL;
        if (edb) {
            eng_feed_set_isr_free_pct(edb, f ? 0 : 100);
            tsdb_cvol_unref(&edb);
        }
        int vf = vol_local_full(rv->number) || f;
        if (vf && !rv->full_said) {
            say("volume %" PRIu32 ": FULL (backpressure active; refusing writes with UNAVAILABLE FULL)", rv->number);
            rv->full_said = 1;
        } else if (!vf && rv->full_said) {
            say("volume %" PRIu32 ": FULL cleared; accepting writes", rv->number);
            rv->full_said = 0;
        }
    }
}

static struct plink *link_of(uint32_t node, int bulk)
{
    struct plink *l = NULL;
    pthread_mutex_lock(&G.mu);
    for (uint32_t i = 0; i < G.nn; i++)
        if (G.nodes[i].node == node)
            l = bulk ? G.nodes[i].bulk : G.nodes[i].log;
    pthread_mutex_unlock(&G.mu);
    return l;
}

/* Stops and unlists dialed LOG/BULK/SNAP links to peers that share no open volume (nor pending set change) with this
 * node. Preserves lock order: rv->mu is never held across G.mu, and plink_stop() runs outside G.mu. */
static void repld_prune_links(void)
{
    struct rvol *vs[CLUSTER_REPORT_VOLS];
    uint32_t nv = 0, nn0 = 0;
    uint64_t gen0;
    pthread_mutex_lock(&G.mu);
    if (G.nn == 0) {
        pthread_mutex_unlock(&G.mu);
        return;
    }
    if (G.opening > 0) {
        G.prune_needed = 1;
        pthread_mutex_unlock(&G.mu);
        return;
    }
    gen0 = G.link_gen;
    nn0 = G.nn;
    nv = G.nvols;
    for (uint32_t i = 0; i < nv; i++) {
        vs[i] = G.vols[i];
        vs[i]->refs++;
    }
    pthread_mutex_unlock(&G.mu);

    uint32_t *keep = NULL;
    uint32_t nkeep = 0, keep_cap = 0;
    int oom = 0;
    for (uint32_t i = 0; i < nv; i++) {
        if (!oom && keep_cap - nkeep < 2u * META_REPLICAS_MAX) {
            uint32_t ncap = keep_cap ? keep_cap * 2 : 64;
            while (ncap - nkeep < 2u * META_REPLICAS_MAX)
                ncap *= 2;
            uint32_t *nk = realloc(keep, (size_t)ncap * sizeof *nk);
            if (!nk)
                oom = 1;
            else {
                keep = nk;
                keep_cap = ncap;
            }
        }
        if (!oom) {
            pthread_mutex_lock(&vs[i]->mu);
            for (uint32_t k = 0; k < vs[i]->rec.nrep && k < META_REPLICAS_MAX; k++) {
                uint32_t id = vs[i]->rec.rep[k].node;
                if (!id || id == G.self)
                    continue;
                int seen = 0;
                for (uint32_t j = 0; j < nkeep; j++)
                    if (keep[j] == id) {
                        seen = 1;
                        break;
                    }
                if (!seen && nkeep < keep_cap)
                    keep[nkeep++] = id;
            }
            rset_collect_peers(vs[i], keep, &nkeep, keep_cap, G.self);
            pthread_mutex_unlock(&vs[i]->mu);
        }
        vol_put(vs[i]);
    }
    if (!oom) {
        if (keep_cap - nkeep < 64) {
            uint32_t ncap = keep_cap ? keep_cap * 2 : 64;
            while (ncap - nkeep < 64)
                ncap *= 2;
            uint32_t *nk = realloc(keep, (size_t)ncap * sizeof *nk);
            if (!nk)
                oom = 1;
            else
                keep = nk, keep_cap = ncap;
        }
        if (!oom)
            rsnap_collect_peers(keep, &nkeep, keep_cap);
    }

    size_t stop_cap = (size_t)nn0 * 3u;
    struct plink **stop_list = (!oom && stop_cap) ? malloc(stop_cap * sizeof *stop_list) : NULL;
    if (oom || (stop_cap && !stop_list)) {
        free(keep);
        free(stop_list);
        return;
    }
    uint32_t nstop = 0;
    pthread_mutex_lock(&G.mu);
    if (G.link_gen == gen0 && G.opening == 0) {
        uint32_t w = 0;
        for (uint32_t i = 0; i < G.nn; i++) {
            int needed = 0;
            for (uint32_t j = 0; j < nkeep; j++)
                if (keep[j] == G.nodes[i].node) {
                    needed = 1;
                    break;
                }
            if (needed) {
                if (w != i)
                    G.nodes[w] = G.nodes[i];
                w++;
            } else {
                if (G.nodes[i].log && nstop < stop_cap)
                    stop_list[nstop++] = G.nodes[i].log;
                if (G.nodes[i].bulk && nstop < stop_cap)
                    stop_list[nstop++] = G.nodes[i].bulk;
                if (G.nodes[i].snap && nstop < stop_cap)
                    stop_list[nstop++] = G.nodes[i].snap;
                say("pruned data links to peer %" PRIu32 " (no shared open volumes)", G.nodes[i].node);
            }
        }
        if (w < G.nn)
            memset(&G.nodes[w], 0, (size_t)(G.nn - w) * sizeof G.nodes[0]);
        G.nn = w;
    }
    pthread_mutex_unlock(&G.mu);

    for (uint32_t i = 0; i < nstop; i++)
        plink_stop(stop_list[i]);
    free(stop_list);
    free(keep);
}

static void opening_done(void)
{
    int run_prune = 0;
    pthread_mutex_lock(&G.mu);
    if (G.opening > 0)
        G.opening--;
    if (G.opening == 0 && G.prune_needed) {
        G.prune_needed = 0;
        run_prune = 1;
    }
    pthread_mutex_unlock(&G.mu);
    if (run_prune)
        repld_prune_links();
}

/* ------------------------------------------------------------------ the index and the epoch history (under rv->mu) */

static int test_file(const char *name);

static int idx_push(struct rvol *rv, uint64_t start, uint64_t end)
{
    if (start <= rv->idx_end)
        return 0; /* known already (the leader's catch-up read and its bytes may both report a record) */
    if (rv->nidx == rv->cidx) {
        size_t c = rv->cidx ? rv->cidx * 2 : 1024;
        uint64_t *p = NULL;
        int sim_oom = 0;
#ifdef TSDB_TEST_HOOKS
        if (G.idx_oom && rv->cidx == 1024) {
            char f[sizeof G.dir + 24];
            snprintf(f, sizeof f, "%s/idxoom", G.dir);
            if (unlink(f) == 0) {
                say("test: volume %" PRIu32 ": failing idx_push realloc at %zu entries (idxoom)", rv->number, rv->cidx);
                sim_oom = 1;
            }
        }
#endif
        if (!sim_oom)
            p = realloc(rv->idx, c * sizeof *p);
        if (!p) {
            if (G.mutant == RM_IDXOOMIGNORE)
                return 0; /* planted (CR-D-28): silent hole merges this record into its predecessor */
            return TSDB_ERR_NOMEM;
        }
        rv->idx = p, rv->cidx = c;
    }
    rv->idx[rv->nidx++] = start;
    rv->idx_end = end;
    return 0;
}

static void idx_cut(struct rvol *rv, uint64_t last)
{
    while (rv->nidx && rv->idx[rv->nidx - 1] > last)
        rv->nidx--;
    rv->idx_end = last;
}

static void idx_trim(struct rvol *rv, uint64_t start)
{
    size_t k = 0;
    while (k < rv->nidx && k + 1 < rv->nidx && rv->idx[k + 1] <= start)
        k++;
    if (k && rv->nidx > k && rv->idx[k] <= start) {
        memmove(rv->idx, rv->idx + k, (rv->nidx - k) * sizeof *rv->idx);
        rv->nidx -= k;
    }
}

static int idx_find(void *ctx, uint64_t pos, uint64_t *s, uint32_t *n)
{
    struct rvol *rv = ctx;
    if (pos < rv->log_start)
        return 1;
    if (pos > rv->idx_end || rv->nidx == 0 || rv->idx[0] > pos) {
        if (pos <= rv->idx_end && rv->nidx && rv->idx[0] > pos)
            return 1; /* below what the index holds: trimmed with the log */
        *s = pos, *n = 1;
        return 0;
    }
    size_t lo = 0, hi = rv->nidx; /* the last start <= pos */
    while (hi - lo > 1) {
        size_t m = (lo + hi) / 2;
        if (rv->idx[m] <= pos)
            lo = m;
        else
            hi = m;
    }
    uint64_t end = lo + 1 < rv->nidx ? rv->idx[lo + 1] - 1 : rv->idx_end;
    *s = rv->idx[lo];
    *n = (uint32_t)(end - rv->idx[lo] + 1);
    return 0;
}

static uint64_t rec_start(struct rvol *rv, uint64_t pos)
{
    uint64_t s;
    uint32_t n;
    return idx_find(rv, pos, &s, &n) == 0 ? s : pos;
}

/* An epoch's first position, noted as its first record is written. None is ever forgotten: a leader that dropped the
 * oldest once there were 247 told a member that returned with one of them that its log had nothing in common, although
 * it still held those positions (Specular D-31). Not 0: no memory, which is the volume's end here. */
static int hist_note(struct rvol *rv, uint64_t epoch, uint64_t pos)
{
    if (rv->nhist && rv->hist[rv->nhist - 1].epoch >= epoch)
        return 0;
    if (G.mutant == RM_HISTDROP && rv->nhist >= replfile_test_max_hist)
        memmove(rv->hist, rv->hist + 1, --rv->nhist * sizeof rv->hist[0]);
    if (rv->nhist == rv->chist) {
        uint32_t c = rv->chist ? 2 * rv->chist : 16;
        struct repl_epoch *p = realloc(rv->hist, c * sizeof *p);
        if (!p)
            return TSDB_ERR_NOMEM;
        rv->hist = p, rv->chist = c;
    }
    rv->hist[rv->nhist++] = (struct repl_epoch){.epoch = epoch, .start = pos};
    return 0;
}

static void hist_cut(struct rvol *rv, uint64_t last)
{
    while (rv->nhist && rv->hist[rv->nhist - 1].start > last)
        rv->nhist--;
}

static uint64_t epoch_at(const struct rvol *rv, uint64_t pos)
{
    uint32_t lo = 0, hi = rv->nhist; /* the entries that start at or below pos: hist[0 .. lo) */
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (rv->hist[mid].start <= pos)
            lo = mid + 1;
        else
            hi = mid;
    }
    return pos && lo ? rv->hist[lo - 1].epoch : 0;
}

/* The floor the engine may remove its log up to: the saved one, but never past the positions whose epoch REPL tells.
 * It stores 247 epochs; of a log with more it lacks the newest, which only their segments name. (rv->mu held, or the
 * driver not started.) */
static uint64_t floor_told(const struct rvol *rv, uint64_t floor)
{
    uint64_t end = replfile_hist_end(&rv->st);
    return floor < end ? floor : end;
}

/* ------------------------------------------------------------------ the log on disk */

struct segscan {
    uint64_t first_fno; /* of the lowest segment (0: none) */
};

/* The segments of the volume's directory: the epoch history they name (a segment `e << 40` and above belongs to epoch
 * e; its first record starts the epoch where it is the first of its epoch), malloc'd in *hp unless hp is NULL, and the
 * first position the log holds. What cannot be read is an error: a segment left out would be a hole in the history. */
static int scan_segments(struct rvol *rv, struct repl_epoch **hp, uint32_t *nh, uint64_t *first)
{
    *nh = 0;
    *first = 0;
    DIR *d = opendir(rv->dir);
    if (!d)
        return TSDB_ERR_IO;
    uint64_t *seqs = NULL;
    size_t n = 0, c = 0;
    struct dirent *e;
    int rc = 0;
    while ((errno = 0, e = readdir(d))) {
        uint64_t seq;
        char tail[8];
        if (sscanf(e->d_name, "wal_%16" SCNx64 ".lo%1s", &seq, tail) != 2 || strlen(e->d_name) != 24)
            continue;
        if (n == c) {
            c = c ? 2 * c : 64;
            uint64_t *p = realloc(seqs, c * sizeof *p);
            if (!p) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            seqs = p;
        }
        seqs[n++] = seq;
    }
    if (rc == 0 && errno != 0)
        rc = TSDB_ERR_IO;
    closedir(d);
    struct repl_epoch *h = hp ? malloc((n ? n : 1) * sizeof *h) : NULL;
    if (hp && !h)
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 1; i < n; i++) /* insertion sort: a few segments */
        for (size_t j = i; j > 0 && seqs[j - 1] > seqs[j]; j--) {
            uint64_t x = seqs[j];
            seqs[j] = seqs[j - 1], seqs[j - 1] = x;
        }
    for (size_t i = 0; rc == 0 && i < n; i++) {
        char nm[4300];
        uint8_t hd[WAL_HDR];
        snprintf(nm, sizeof nm, "%s/wal_%016" PRIx64 ".log", rv->dir, seqs[i]);
        int fd = open(nm, O_RDONLY | O_CLOEXEC);
        if (fd < 0 && errno == ENOENT)
            continue; /* gone meanwhile */
        ssize_t got = fd >= 0 ? pread(fd, hd, sizeof hd, 0) : -1;
        if (fd >= 0)
            close(fd);
        if (got < 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        if (got != (ssize_t)sizeof hd)
            continue; /* empty (a new segment) */
        uint64_t fno;
        memcpy(&fno, hd + 16, 8);
        if (!*first)
            *first = fno;
        uint64_t ep = seqs[i] >> 40;
        if (h && ep && (*nh == 0 || h[*nh - 1].epoch < ep))
            h[(*nh)++] = (struct repl_epoch){.epoch = ep, .start = fno};
    }
    free(seqs);
    if (rc)
        free(h);
    else if (hp)
        *hp = h;
    return rc;
}

/* The epochs that the log's own segments name, malloc'd in *h, and its first position: from the engine's index of its
 * segments, or from the directory where it has none. */
static int log_epochs(struct rvol *rv, struct eng *db, struct repl_epoch **h, uint32_t *nh, uint64_t *first)
{
    *h = NULL;
    *nh = 0;
    *first = 0;
    for (uint32_t cap = 64;;) {
        uint64_t *eps = malloc(2 * (size_t)cap * sizeof *eps); /* the epochs, then their starts */
        if (!eps)
            return TSDB_ERR_NOMEM;
        if (!db || replica_log_epochs(db, eps, eps + cap, cap, nh, first) != 0) {
            free(eps);
            return scan_segments(rv, h, nh, first);
        }
        if (*nh > cap) { /* more than there was room for: once more (a replica's log may grow meanwhile, so a loop) */
            cap = *nh + 16;
            free(eps);
            continue;
        }
        if (*nh && !(*h = malloc(*nh * sizeof **h))) {
            free(eps);
            return TSDB_ERR_NOMEM;
        }
        for (uint32_t i = 0; i < *nh; i++)
            (*h)[i] = (struct repl_epoch){.epoch = eps[i], .start = eps[cap + i]};
        free(eps);
        return 0;
    }
}

/* Reads the log from `from` into the index (at open or demote). Returns 0 or error (e.g. TSDB_ERR_NOMEM from idx_push,
 * or I/O, OOM, or corruption from replica_read / wal_rec_hdr). */
static int index_log(struct rvol *rv, struct eng *db, uint64_t from, uint64_t end)
{
    int rc = 0;
    while (rc == 0 && from && from <= end) {
        uint8_t *buf = NULL;
        size_t len = 0;
        uint64_t seq, off, last;
        int rrc = 0;
#ifdef TSDB_TEST_HOOKS
        if (G.idx_read_fail) {
            char f[sizeof G.dir + 24], fv[sizeof G.dir + 40];
            snprintf(f, sizeof f, "%s/idxreadfail", G.dir);
            snprintf(fv, sizeof fv, "%s/idxreadfail.%" PRIu32, G.dir, rv->number);
            if (unlink(fv) == 0 || unlink(f) == 0) {
                say("test: volume %" PRIu32 ": failing index_log replica_read at %" PRIu64 " (idxreadfail)",
                    rv->number, from);
                rrc = TSDB_ERR_IO;
            }
        }
#endif
        if (rrc == 0)
            rrc = replica_read(db, from, &buf, &len, READ_CAP, &seq, &off, &last);
        if (rrc != 0) {
            free(buf);
            /* TSDB_ERR_NOTFOUND (below retained log start) or TSDB_ERR_INVALID (from past the last retained WAL record
             * when FNO is ahead after a torn/cut open) ends the walk; genuine I/O, OOM, or corruption errors must fail
             * open/demote rather than leaving a partial index with a silent hole (CR-D-28). */
            if ((rrc == TSDB_ERR_IO || rrc == TSDB_ERR_NOMEM || rrc == TSDB_ERR_CORRUPT) &&
                G.mutant != RM_IDXREADIGNORE)
                rc = rrc;
            break;
        }
        if (len == 0) {
            free(buf);
            break;
        }
        size_t o = 0;
        while (o < len) {
            wal_rec wr;
            size_t sz = wal_rec_hdr(buf + o, len - o, &wr);
            if (!sz) {
                if (G.mutant != RM_IDXREADIGNORE)
                    rc = TSDB_ERR_CORRUPT;
                break;
            }
            if ((rc = idx_push(rv, wr.fno, wr.fno + wr.span - 1)) != 0)
                break;
            o += sz;
        }
        free(buf);
        from = last + 1;
    }
    return rc;
}

/* ------------------------------------------------------------------ sending */

static void send_msg(struct rvol *rv, const struct repl_msg *m)
{
    if (m->to < 0 || (uint32_t)m->to >= rv->rec.nrep)
        return; /* the metadata group's messages go through the cluster thread (ISR changes: not wired yet) */
    uint32_t node = rv->rec.rep[m->to].node;
    uint32_t vol = rv->number;
    /* the core's own messages: it stamps its set version (src/repl.h), and one queued before a reconfiguration is in the
     * old record's indexes, so it must keep the old version (rset.h: rset_stamp is for what the driver builds) */
    struct repl_msg copy = *m;
    pthread_mutex_unlock(&rv->mu);
    uint8_t b[RW_HEAD + RW_CHECK];
    size_t n = rw_encode_msg(b, sizeof b, vol, &copy, NULL, 0, 0, NULL, 0);
    if (n && pl_send_enter()) {
        struct plink *l = link_of(node, 0);
        if (l)
            plink_send(l, RW_T_MSG, b, n, 0);
        pl_send_leave();
    }
    pthread_mutex_lock(&rv->mu);
}

/* Tells the leader of `rec` that this member is fenced at `fence`, above the epoch it leads: the REFUSE that a running
 * replica's core answers an APPEND of an older epoch with. For a replica that has none: it stopped, or its volume was
 * refused at its open (rsnap.c). The leader steps down on it (msg_refused lets one epoch above its own pass), and the
 * group elects the next one at `fence` or above. `held`, or NULL, is let go of for the send, as in send_msg. */
void rd_tell_fence(const struct cluster_vol_rec *rec, uint64_t fence, pthread_mutex_t *held)
{
    struct repl_msg m = {.type = REPL_M_REFUSE, .from = -1, .to = -1, .epoch = fence, .leader = -1};
    m.set_version = rec->set_version;
    for (uint32_t k = 0; k < rec->nrep; k++) {
        if (rec->rep[k].node == G.self)
            m.from = (int)k;
        else if (rec->rep[k].node == rec->leader)
            m.to = (int)k;
    }
    if (m.from < 0 || m.to < 0)
        return;
    uint32_t node = rec->leader;
    uint8_t b[RW_HEAD + RW_CHECK];
    size_t n = rw_encode_msg(b, sizeof b, rec->number, &m, NULL, 0, 0, NULL, 0);
    if (held)
        pthread_mutex_unlock(held);
    if (n && pl_send_enter()) {
        struct plink *l = link_of(node, 0);
        if (l)
            plink_send(l, RW_T_MSG, b, n, 0); /* lost: the caller says it again */
        pl_send_leave();
    }
    if (held)
        pthread_mutex_lock(held);
}

static void cvol_close(uint32_t v);

/* a file `name` in the server's directory, by which a test switches one of its hooks on and off */
static int test_file(const char *name)
{
    char f[sizeof G.dir + 24];
    snprintf(f, sizeof f, "%s/%s", G.dir, name);
    return access(f, F_OK) == 0;
}

/* steadysend (tests): while <dir>/steadysend exists the last send to a peer is never old, whatever the disk does to the
 * writes (test_cluster rejoin) */
static int steady_send(void) { return G.steady_send && test_file("steadysend"); }

/* steadycommit (tests; test_cluster rejoinsteady): under writes that never pause the commit point is always past what a
 * learner one round trip away has reported, and only holding it for the learner lets that one join. A disk that takes
 * 100 ms for one write makes such a pause and hides a leader that holds nothing (mutant nojoinhold). So the learner's
 * ACK is taken for one position short of the commit point, which is always true of it, until it is counted. */
static void steady_commit(const struct rvol *rv, int from, struct repl_msg *m)
{
    uint64_t c = repl_commit(rv->core);
    if (rv->mode == M_WRITER && c > 0 && m->durable >= c && !repl_counted(rv->core, from) &&
        test_file("steadycommit"))
        m->durable = c - 1;
}

/* slowack (tests): the ACK reports the highest durable end an ACK of SLOW_ACK_MS ago had, never more than it has now
 * (a lower durable end is always true). Coalesces multiple ACKs within the same millisecond so high write rates
 * (> SLOW_ACK_RING / SLOW_ACK_MS = 5120 ACKs/s) do not wrap the ring before SLOW_ACK_MS elapses. */
static void slow_ack(struct rvol *rv, struct repl_msg *m)
{
    uint64_t now = now_ms(), lag = rv->sa_last;
    if (rv->sa_n > 0 && rv->sa_ms[(rv->sa_n - 1) % SLOW_ACK_RING] == now) {
        uint64_t idx = (rv->sa_n - 1) % SLOW_ACK_RING;
        if (m->durable > rv->sa_dur[idx])
            rv->sa_dur[idx] = m->durable;
    } else {
        rv->sa_ms[rv->sa_n % SLOW_ACK_RING] = now;
        rv->sa_dur[rv->sa_n++ % SLOW_ACK_RING] = m->durable;
    }
    for (uint64_t i = 0; i < SLOW_ACK_RING && i < rv->sa_n; i++)
        if (rv->sa_ms[i] + SLOW_ACK_MS <= now && rv->sa_dur[i] > lag)
            lag = rv->sa_dur[i];
    rv->sa_last = lag;
    if (m->durable > lag)
        m->durable = lag;
}

/* A message of the core to the metadata group. ISR_REQ is kept for this server's heartbeats (repld_isr_requests: the
 * Raft leader proposes ISR_CHANGE on the request's own basis) until the record moves. FENCE_REPLY (after the core's SAVE
 * of the fence: the action order) goes to the Raft leader that sent the fence, RESIGN to the Raft leader, both through
 * the cluster thread (cluster_vol_msg); the core repeats a RESIGN while the record names it, the proposer a fence. */
/* TSDB_CLUSTER_TEST vol_trace=1 (tests only): "req v<N> epoch <e> isrv <basis> why <drop|join|leave> isr <a,b,..>" for
 * every ISR request of the core, before any heartbeat carries it, so the request precedes its record in this node's
 * voltrace. A record that took a member out at that basis was asked for for that reason (test_cluster move_watch and
 * jepsen-cluster's churn judge only a move's own shrinks, review F3). */
static void trace_isr_req(struct rvol *rv, const struct repl_vmeta *q)
{
    const char *path = cluster_vol_trace_path();
    if (!path || !rv->core)
        return;
    static const char *const why[] = {"none", "drop", "join", "leave"};
    int w = repl_isr_why(rv->core);
    char line[512];
    int r = snprintf(line, sizeof line, "req v%" PRIu32 " epoch %" PRIu64 " isrv %" PRIu64 " why %s isr ", rv->number,
                     q->epoch, q->isr_version, w >= 0 && w <= REPL_WHY_LEAVE ? why[w] : "?");
    size_t o = r > 0 ? ((size_t)r < sizeof line ? (size_t)r : sizeof line - 1) : 0;
    for (uint32_t k = 0, n = 0; k < rv->rec.nrep && k < META_REPLICAS_MAX && o + 16 < sizeof line; k++)
        if (q->isr & (1u << k)) {
            r = snprintf(line + o, sizeof line - o, "%s%" PRIu32, n++ ? "," : "", rv->rec.rep[k].node);
            if (r > 0)
                o += (size_t)r < sizeof line - o ? (size_t)r : sizeof line - o - 1;
        }
    FILE *f = fopen(path, "a");
    if (f) {
        fprintf(f, "%s\n", line);
        fclose(f);
    }
}

static void meta_msg(struct rvol *rv, const struct repl_msg *m)
{
    if (m->type == REPL_M_ISR_REQ) {
        if (!rv->isr_want || memcmp(&rv->isr_req, &m->meta, sizeof m->meta)) {
            trace_isr_req(rv, &m->meta);
            char detail[640] = "";
            if (rv->core && repl_isr_why(rv->core) == REPL_WHY_DROP) {
                char tb[512];
                repl_debug(rv->core, tb, sizeof tb);
                uint64_t now = now_ms();
                long long res_age = rv->resumed_ms ? (long long)(now - rv->resumed_ms) : -1;
                snprintf(detail, sizeof detail, ": drop, resumed_age_ms %lld, %s", res_age, tb);
            }
            say("volume %" PRIu32 ": asks for an ISR of %d members (ISR version %" PRIu64 ")%s", rv->number,
                __builtin_popcount(m->meta.isr), m->meta.isr_version, detail);
        }
        rv->isr_req = m->meta;
        rv->isr_want = 1;
        cluster_beat_soon();
        if (G.mutant == RM_COMMITPASTREMOVED) { /* planted: the core is told the change committed when it asks */
            struct repl_msg mm = {.type = REPL_M_META, .from = REPL_META, .to = rv->self, .leader = -1};
            mm.meta = m->meta;
            mm.meta.isr_version++;
            mm.epoch = mm.meta.epoch;
            /* in the core's set version like every META the driver hands over (IN_META): unstamped (0) it was dropped
             * by the core's set-version check from r4-setchg on (a volume starts at set version 1), and the mutant
             * planted nothing; a drop says so, and scen isr dies with that reason (not by the mutant's own line) */
            rset_stamp(rv, &mm);
            uint64_t d0 = repl_dropped_meta(rv->core);
            repl_recv(rv->core, &mm);
            if (repl_dropped_meta(rv->core) != d0)
                say("volume %" PRIu32 ": test: the planted META was dropped by the core", rv->number);
        }
    } else if (m->type == REPL_M_FENCE_REPLY) {
        struct cluster_vmsg q = {.kind = CL_VMSG_FENCE_REPLY, .volume = rv->number, .epoch = m->epoch,
                                 .durable = m->durable, .last_epoch = m->last_epoch, .rid = m->rid, .start = m->start,
                                 .to = rv->fence_from};
        crash_point(CP_FENCE_SAVED); /* the fence is in REPL, the reply not yet out */
        if (G.no_fence_reply) {
            char f[sizeof G.dir + 16];
            snprintf(f, sizeof f, "%s/nofencereply", G.dir);
            if (access(f, F_OK) == 0) {
                /* once per epoch and volume is enough for a test's log; per volume, not a static: every volume has
                 * a thread of its own, and many withhold at once (test_cluster manystuck, a TSan race) */
                if (rv->nofence_said != m->epoch)
                    say("volume %" PRIu32 ": withholds its answer to the fence for epoch %" PRIu64 " (nofencereply)",
                        rv->number, m->epoch);
                rv->nofence_said = m->epoch;
                return;
            }
        }
        cluster_vol_msg(&q);
    } else if (m->type == REPL_M_RESIGN) {
        if (rv->resigned != m->epoch)
            say("volume %" PRIu32 ": cannot lead epoch %" PRIu64 " (led it before a restart); resigns", rv->number,
                m->epoch);
        rv->resigned = m->epoch;
        struct cluster_vmsg q = {.kind = CL_VMSG_RESIGN, .volume = rv->number, .epoch = m->epoch, .rid = m->rid};
        cluster_vol_msg(&q);
    }
}

enum { SEND_STACK_RECS = 64 };

struct wal_batch {
    struct repl_rec srec[SEND_STACK_RECS];
    uint32_t slen[SEND_STACK_RECS];
    struct repl_rec *recs;
    uint32_t *lens;
    uint32_t nrec, cap;
    int rows, has_class;
};

static void wal_batch_init(struct wal_batch *wb)
{
    wb->recs = wb->srec;
    wb->lens = wb->slen;
    wb->nrec = 0;
    wb->cap = SEND_STACK_RECS;
    wb->rows = 0;
    wb->has_class = 0;
}

static void wal_batch_free(struct wal_batch *wb)
{
    if (wb->recs != wb->srec)
        free(wb->recs);
    if (wb->lens != wb->slen)
        free(wb->lens);
}

/* Parses WAL record headers in buf[0, len) once without re-hashing xxh64 (caller's bytes were just sealed by wal_seal
 * or already verified by replica_read). Returns 0 on success, -1 on OOM or malformed record. */
static int wal_batch_parse(struct wal_batch *wb, const uint8_t *buf, size_t len)
{
    for (size_t o = 0; o < len;) {
        wal_rec wr;
        size_t sz = wal_rec_hdr(buf + o, len - o, &wr);
        if (!sz)
            return -1;
        if (wb->nrec == wb->cap) {
            uint32_t nc = wb->cap * 2;
            struct repl_rec *nr = wb->recs == wb->srec ? malloc(nc * sizeof *nr) : realloc(wb->recs, nc * sizeof *nr);
            if (!nr)
                return -1;
            if (wb->recs == wb->srec)
                memcpy(nr, wb->srec, wb->nrec * sizeof *nr);
            wb->recs = nr;
            uint32_t *nl = wb->lens == wb->slen ? malloc(nc * sizeof *nl) : realloc(wb->lens, nc * sizeof *nl);
            if (!nl)
                return -1;
            if (wb->lens == wb->slen)
                memcpy(nl, wb->slen, wb->nrec * sizeof *nl);
            wb->lens = nl;
            wb->cap = nc;
        }
        if (wr.kind == WAL_KIND_MARKER && wr.mtype == MK_CLASS)
            wb->has_class = 1;
        wb->rows |= wal_rec_is_rows(&wr);
        wb->recs[wb->nrec] = (struct repl_rec){.pos = wr.fno, .epoch = 0, .n = (uint32_t)wr.span};
        wb->lens[wb->nrec++] = (uint32_t)sz;
        o += sz;
    }
    return 0;
}

struct send_target {
    int idx;
    uint32_t node;
    int also_bulk;
    int sent_ok;
};

/* Encodes the APPEND header once and scatters [hdr, buf] to targets[0..nt-1] outside rv->mu.
 * Returns the number of targets queued successfully (each marked in targets[t].sent_ok). */
static int send_append_unlocked(uint32_t volume, int from, uint64_t epoch, uint64_t prev_pos, uint64_t prev_epoch,
                                uint64_t commit, uint64_t set_version, uint64_t seq, uint64_t off,
                                const struct repl_rec *recs, const uint32_t *lens, uint32_t nrec, const uint8_t *buf,
                                size_t len, struct send_target *targets, int nt)
{
    if (nt <= 0 || !nrec)
        return 0;
    size_t hcap = RW_HEAD + RW_APPEND_HEAD + (size_t)nrec * RW_DESC + RW_CHECK;
    uint8_t shdr[RW_HEAD + RW_APPEND_HEAD + SEND_STACK_RECS * RW_DESC + RW_CHECK];
    uint8_t *hdr = hcap <= sizeof shdr ? shdr : malloc(hcap);
    if (!hdr)
        return 0;
    struct repl_msg m = {.type = REPL_M_APPEND,
                         .from = from,
                         .to = targets[0].idx,
                         .leader = from,
                         .epoch = epoch,
                         .prev_pos = prev_pos,
                         .prev_epoch = prev_epoch,
                         .commit = commit,
                         .set_version = set_version,
                         .meta.leader = -1,
                         .rec = recs,
                         .nrec = nrec};
    size_t hlen = rw_encode_append_hdr(hdr, hcap, volume, &m, lens, seq, off, len);
    int nsent = 0;
    if (hlen && pl_send_enter()) {
        for (int t = 0; t < nt; t++) {
            if (t > 0)
                rw_append_hdr_set_to(hdr, hlen, targets[t].idx);
            struct plink *l = link_of(targets[t].node, 0);
            if (l && plink_sendv(l, 0, RW_T_MSG, hdr, hlen, buf, len, 0, 0, 0, 0) == PL_OK) {
                targets[t].sent_ok = 1;
                nsent++;
            }
            if (targets[t].also_bulk) { /* a frame on the wrong link (test_cluster replbulk) */
                struct plink *bl = link_of(targets[t].node, 1);
                if (bl)
                    plink_sendv(bl, 0, RW_T_MSG, hdr, hlen, buf, len, 0, 0, 0, 0);
            }
        }
        pl_send_leave();
    }
    if (hdr != shdr)
        free(hdr);
    return nsent;
}

/* After `sent` or `wrote` changed: whether the cursor is ahead of what the peer acknowledged having, and since when */
static void ahead_mark(struct rpeer *p, uint64_t now)
{
    if (p->sent <= p->wrote)
        p->ahead_ms = 0;
    else if (!p->ahead_ms)
        p->ahead_ms = now;
}

/* Whether this member may send records under the core's epoch: only its leader may. The core sends nothing once it has
 * stepped down, but the writer's bytes and the catch-up reads go out past it (op_bytes, catch_up), and a core that
 * learns of a newer epoch follows it at once: repl_epoch() is then the epoch of another leader, while this driver
 * saves REPL and has yet to demote its engine. An APPEND sent in that window names this member as the leader of an
 * epoch it does not lead (Specular's D-5). A member that has not heard the record of that epoch yet follows it, and
 * the record that comes after does not put that right (the epoch is no newer): it waited for the wrong leader, out of
 * the ISR, until the next failover. rv->mu held. */
static int may_append_locked(const struct rvol *rv)
{
    return repl_is_leader(rv->core) || G.mutant == RM_STAMPDEPOSED || G.old_sender;
}

/* Catch-up of the peers whose cursor is behind what the core wants them to have: one read per peer per call. */
static int catch_up(struct rvol *rv, struct eng *db)
{
    int did_read = 0;
    for (int i = 0; !rv->stop && rv->core && may_append_locked(rv) && i < (int)rv->rec.nrep; i++) {
        struct rpeer *p = &rv->peer[i];
        if (i == rv->self || p->sent >= p->want)
            continue;
        if (!peer_in_isr_locked(rv, i) && p->full) {
            /* E30 (D17): a FULL non-ISR replica pauses its own catch-up; skip WAL reads/sends while it reports FULL,
             * and send a periodic empty heartbeat APPEND so its next ACK clears p->full once fill drops. */
            uint64_t now = now_ms();
            if (!p->full_probe_ms || now - p->full_probe_ms >= 500) {
                p->full_probe_ms = now;
                uint64_t ppos = p->acked <= p->sent ? p->acked : p->sent;
                struct repl_msg hm = {.type = REPL_M_APPEND,
                                      .from = rv->self,
                                      .to = i,
                                      .leader = rv->self,
                                      .epoch = repl_epoch(rv->core),
                                      .prev_pos = ppos,
                                      .prev_epoch = epoch_at(rv, ppos),
                                      .commit = repl_commit(rv->core),
                                      .set_version = repl_get_set_version(rv->core),
                                      .meta.leader = -1};
                send_msg(rv, &hm);
            }
            continue;
        }
        did_read = 1;
        uint64_t from = p->sent + 1;
        pthread_mutex_unlock(&rv->mu);
        uint8_t *buf = NULL;
        size_t len = 0;
        uint64_t seq = 0, off = 0, last = 0;
        int rc = replica_read(db, from, &buf, &len, READ_CAP, &seq, &off, &last);
        if (G.slow_read && rc == 0 && len) {
            struct timespec sl = {0, SLOW_READ_MS * 1000000L};
            nanosleep(&sl, NULL);
        }
        struct wal_batch wb;
        wal_batch_init(&wb);
        int parsed = rc == 0 && len ? (wal_batch_parse(&wb, buf, len) == 0 && wb.nrec > 0) : 0;
        pthread_mutex_lock(&rv->mu);
        if (rc < 0 && rc != TSDB_ERR_NOTFOUND) { /* NOTFOUND: in parts, the core sends a snapshot */
            uint64_t now = now_ms();
            if (rc != p->rderr || now - p->rderr_ms >= 10000) {
                say("volume %" PRIu32 ": cannot read its log at %" PRIu64 " for member %d (error %d): the member does not"
                    " catch up", rv->number, from, i, rc);
                p->rderr = rc;
                p->rderr_ms = now;
            }
        }
        if (parsed && !rv->stop && rv->core && i < (int)rv->rec.nrep && rv->peer[i].sent + 1 == from &&
            wb.recs[0].pos == from) {
            size_t cap = rw_msg_size(wb.nrec, len);
            if (cap > PL_FRAME_MAX) {
                if (wb.nrec == 1) /* never sent, so never committed: a backstop for jr_rec_max_rows (src/internal.h) */
                    vol_fail(rv, "a WAL record larger than a peer frame");
            } else {
                int snap_self = rv->self;
                uint64_t snap_epoch = repl_epoch(rv->core);
                uint64_t snap_commit = repl_commit(rv->core);
                uint64_t snap_setv = repl_get_set_version(rv->core);
                uint64_t snap_rec_setv = rv->rec.set_version;
                uint64_t snap_prev_epoch = epoch_at(rv, from - 1);
                for (uint32_t k = 0; k < wb.nrec; k++)
                    wb.recs[k].epoch = epoch_at(rv, wb.recs[k].pos);
                struct send_target tgt = {.idx = i, .node = rv->rec.rep[i].node,
                                          .also_bulk = G.bulk_frame && ++rv->peer[i].bulk_n % 16 == 0};
                uint32_t vol = rv->number;
                pthread_mutex_unlock(&rv->mu);
                int nsent = send_append_unlocked(vol, snap_self, snap_epoch, from - 1, snap_prev_epoch, snap_commit,
                                                 snap_setv, seq, off, wb.recs, wb.lens, wb.nrec, buf, len, &tgt, 1);
                pthread_mutex_lock(&rv->mu);
                if (nsent && !rv->stop && rv->core && rv->rec.set_version == snap_rec_setv &&
                    repl_epoch(rv->core) == snap_epoch && rv->self == snap_self && i < (int)rv->rec.nrep) {
                    struct rpeer *pp = &rv->peer[i];
                    if (pp->sent >= from - 1 && pp->sent < last) {
                        uint64_t now = now_ms();
                        pp->sent = last;
                        pp->sent_ms = now;
                        ahead_mark(pp, now);
                    }
                }
            }
        }
        wal_batch_free(&wb);
        free(buf);
    }
    return did_read;
}

/* latebytes (tests): a writer's record admitted before its depose whose bytes reach op_bytes only after the demote
 * began (a write held in the WAL writer while the process was stopped: jepsen-cluster pause, 2026-11-22). Held here
 * after the write() and before anything is indexed or shipped, with no lock, until the driver has no core. */
static int bytes_have_rows(const void *buf, size_t len)
{
    int rows = 0;
    for (size_t o = 0; o < len;) {
        wal_rec wr;
        size_t sz = wal_rec_hdr((const uint8_t *)buf + o, len - o, &wr);
        if (!sz)
            break;
        rows |= wal_rec_is_rows(&wr);
        o += sz;
    }
    return rows;
}

static void late_bytes_hold(struct rvol *rv, const void *buf, size_t len, uint64_t seq, uint64_t off, uint64_t first,
                            uint64_t last)
{
    (void)seq, (void)off;
    int rows = bytes_have_rows(buf, len);
    char f[sizeof G.dir + 16];
    snprintf(f, sizeof f, "%s/latebytes", G.dir);
    if (!rows || access(f, F_OK) != 0 || atomic_exchange(&G.late_bytes_done, 1))
        return;
    say("test: volume %" PRIu32 ": the bytes of %" PRIu64 "..%" PRIu64 " are held until the writer is deposed", rv->number,
        first, last);
    uint64_t t0 = now_ms();
    for (;;) {
        pthread_mutex_lock(&rv->mu);
        int gone = rv->core == NULL;
        pthread_mutex_unlock(&rv->mu);
        if (gone || now_ms() - t0 > 30000)
            break;
        struct timespec ts = {0, 10000000};
        nanosleep(&ts, NULL);
    }
    say("test: volume %" PRIu32 ": the bytes of %" PRIu64 "..%" PRIu64 " %s", rv->number, first, last,
        now_ms() - t0 > 30000 ? "go on after 30 s" : "released by the demote");
}

/* lateappend (tests): a writer's record whose bytes reach op_bytes when the core follows a newer epoch already and the
 * driver, still saving REPL, has not begun the demote: a window of one fdatasync, held open here. It lasts until the
 * peers' links have been up for a second as well: the process was stopped meanwhile, and a link that its peer gave up
 * looks up until its thread has read so; what is sent on that goes nowhere. */
static int late_append_asked(void)
{
    char f[sizeof G.dir + 16];
    snprintf(f, sizeof f, "%s/lateappend", G.dir);
    return access(f, F_OK) == 0;
}

static void late_append_hold(struct rvol *rv, const void *buf, size_t len, uint64_t first, uint64_t last)
{
    if (!bytes_have_rows(buf, len) || atomic_load(&G.late_append_at) || !late_append_asked())
        return;
    pthread_mutex_lock(&rv->mu);
    uint64_t e = G.late_append_epoch = rv->core ? repl_epoch(rv->core) : 0;
    atomic_store(&G.late_append_at, 1);
    pthread_mutex_unlock(&rv->mu);
    say("test: volume %" PRIu32 ": the bytes of %" PRIu64 "..%" PRIu64 " are held until a newer epoch than %" PRIu64,
        rv->number, first, last, e);
    uint64_t since = 0;
    for (uint64_t t0 = now_ms(); now_ms() - t0 < 60000;) {
        uint32_t peers[REPL_MAX_NODES], np = 0;
        pthread_mutex_lock(&rv->mu);
        int ready = !rv->core || repl_epoch(rv->core) > e;
        for (int i = 0; i < (int)rv->rec.nrep; i++)
            if (i != rv->self)
                peers[np++] = rv->rec.rep[i].node;
        pthread_mutex_unlock(&rv->mu);
        for (uint32_t i = 0; i < np; i++) {
            struct plink *l = link_of(peers[i], 0);
            ready &= l && plink_up(l);
        }
        if (!ready)
            since = 0;
        else if (!since)
            since = now_ms();
        else if (now_ms() - since >= 1000)
            break;
        struct timespec ts = {0, 5000000};
        nanosleep(&ts, NULL);
    }
}

/* jr_ops.bytes: the writer's records, before its fdatasync; out at once to every peer whose cursor is at them.
 * WAL headers are parsed once outside rv->mu, targets are snapshotted under a brief lock, and the APPEND header is
 * encoded once and scattered with buf via plink_sendv() outside rv->mu (no payload copy, no lock held across send). */
static void op_bytes(void *ctx, struct eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len,
                     uint64_t first, uint64_t last)
{
    (void)db;
    struct rvol *rv = ctx;
    /* crash points (design-cluster 13.2): the leader has written, not synced and not sent: wal-before-send only for
     * bytes with a client's rows (r3d-isr review L3: the NOW markers, one a second, and the idle seal took the hit
     * when no write was pending); class-switch when a CLASS marker is among the records (the switch's record in the
     * log, its CLASSES record not yet) */
    if (G.late_bytes)
        late_bytes_hold(rv, buf, len, seq, off, first, last);
    if (G.late_append)
        late_append_hold(rv, buf, len, first, last);
    struct wal_batch wb;
    wal_batch_init(&wb);
    int parsed = wal_batch_parse(&wb, buf, len) == 0;
    if (wb.has_class)
        crash_point(CP_CLASS_SWITCH);
    if (wb.rows)
        crash_point(CP_WAL_BEFORE_SEND);
    struct send_target targets[REPL_MAX_NODES];
    int nt = 0, snap_self = 0;
    uint64_t snap_epoch = 0, snap_commit = 0, snap_setv = 0, snap_rec_setv = 0, snap_prev_epoch = 0;
    uint32_t vol = rv->number;
    pthread_mutex_lock(&rv->mu);
    for (uint32_t k = 0; k < wb.nrec; k++) {
        if (idx_push(rv, wb.recs[k].pos, wb.recs[k].pos + wb.recs[k].n - 1) != 0) {
            vol_fail(rv, "out of memory growing the WAL record index");
            break;
        }
    }
    /* Stopped (repld_stop): the links are freed or about to be. The engine may still write: a record admitted before
     * the depose, a NOW marker of the flusher; its bytes stay in the WAL for the next epoch. */
    if (G.late_wal && rv->stop && !atomic_exchange(&G.said_late, 1)) {
        int at = 0;
        for (int i = 0; i < (int)rv->rec.nrep; i++)
            at += i != rv->self && rv->peer[i].sent + 1 == first;
        say("test: volume %" PRIu32 " writes WAL records %" PRIu64 "..%" PRIu64 " after its driver stopped (%d peers"
            " were at them)", rv->number, first, last, at);
    }
    if (!rv->stop && !rv->failed && rv->core && may_append_locked(rv) && parsed && wb.nrec && wb.recs[0].pos == first &&
        G.mutant != RM_NOFASTPATH) {
        size_t cap = rw_msg_size(wb.nrec, len);
        if (cap > PL_FRAME_MAX) {
            for (int i = 0; i < (int)rv->rec.nrep; i++)
                if (i != rv->self && rv->peer[i].sent + 1 == first) {
                    if (wb.nrec == 1) /* never sent, so never committed: a backstop for jr_rec_max_rows */
                        vol_fail(rv, "a WAL record larger than a peer frame");
                    break;
                }
        } else {
            for (int i = 0; i < (int)rv->rec.nrep && nt < REPL_MAX_NODES; i++) {
                struct rpeer *p = &rv->peer[i];
                if (i != rv->self && p->sent + 1 == first && (peer_in_isr_locked(rv, i) || !p->full)) {
                    targets[nt++] = (struct send_target){
                        .idx = i, .node = rv->rec.rep[i].node,
                        .also_bulk = G.bulk_frame && ++p->bulk_n % 16 == 0};
                }
            }
            if (nt > 0) {
                uint64_t now = now_ms();
                snap_self = rv->self;
                snap_epoch = repl_epoch(rv->core);
                snap_commit = repl_commit(rv->core);
                snap_setv = repl_get_set_version(rv->core);
                snap_rec_setv = rv->rec.set_version;
                snap_prev_epoch = epoch_at(rv, first - 1);
                for (uint32_t k = 0; k < wb.nrec; k++)
                    wb.recs[k].epoch = epoch_at(rv, wb.recs[k].pos);
                /* Advance p->sent before unlocking rv->mu so catch_up() on vol_main does not race to re-read and
                 * duplicate-send [first..last] from disk while plink_sendv() is running. Because db->wal_writing
                 * serializes op_bytes() and no record > last exists in the WAL yet, no later send can overtake us;
                 * on the rare send failure (PL_E_FULL/PL_E_DOWN), p->sent is rolled back below. Two benign races are
                 * possible while unlocked: (1) a heartbeat on vol_main may see p->sent == last and advertise
                 * prev_pos = last before [first..last] arrives (or when send fails), triggering at most a harmless
                 * ACK(resync=1); (2) if rset_apply() bumps set_version during a failed send, the set_version guard
                 * skips rollback of the remapped peer's p->sent, which self-heals via resync ACK after RESEND_MS. */
                for (int t = 0; t < nt; t++) {
                    struct rpeer *p = &rv->peer[targets[t].idx];
                    p->sent = last;
                    p->sent_ms = now;
                    ahead_mark(p, now);
                }
            }
        }
    }
    pthread_mutex_unlock(&rv->mu);
    int nsent = 0;
    if (nt > 0) {
        nsent = send_append_unlocked(vol, snap_self, snap_epoch, first - 1, snap_prev_epoch, snap_commit, snap_setv,
                                         seq, off, wb.recs, wb.lens, wb.nrec, buf, len, targets, nt);
        if (nsent < nt) {
            uint64_t now = now_ms();
            pthread_mutex_lock(&rv->mu);
            int rolled = 0;
            if (!rv->stop && rv->core && rv->rec.set_version == snap_rec_setv &&
                repl_epoch(rv->core) == snap_epoch && rv->self == snap_self) {
                for (int t = 0; t < nt; t++) {
                    if (targets[t].sent_ok || targets[t].idx >= (int)rv->rec.nrep)
                        continue;
                    struct rpeer *p = &rv->peer[targets[t].idx];
                    if (p->sent == last) {
                        p->sent = first - 1;
                        ahead_mark(p, now);
                        rolled = 1;
                    }
                }
            }
            if (rolled)
                pthread_cond_signal(&rv->cv);
            pthread_mutex_unlock(&rv->mu);
        }
    }
    if (G.late_append && atomic_load(&G.late_append_at) == 1) {
        if (nsent > 0)
            say("test: volume %" PRIu32 ": the bytes of %" PRIu64 "..%" PRIu64 " held meanwhile went out under epoch %"
                PRIu64, rv->number, first, last, snap_epoch);
        else
            say("test: volume %" PRIu32 ": the bytes of %" PRIu64 "..%" PRIu64 " held meanwhile were not sent", rv->number,
                first, last);
        atomic_store(&G.late_append_at, 2);
    }
    wal_batch_free(&wb);
}

/* TSDB_REPLD_TEST=admithold: once <dir>/admithold holds a marker type (src/marker.h), the next admit of a marker of
 * that type on a writer removes the file, says so and waits (with buf_lock held, without rv->mu) until a transfer of
 * the volume drains, 20 s at most: a transfer with that marker in flight (test_cluster transfermarkers) */
static void admit_held(struct rvol *rv)
{
    char f[sizeof G.dir + 16], b[16] = {0};
    snprintf(f, sizeof f, "%s/admithold", G.dir);
    FILE *fp = fopen(f, "r");
    if (!fp)
        return;
    size_t n = fread(b, 1, sizeof b - 1, fp);
    fclose(fp);
    b[n] = 0;
    if (!eng_admit_marker || atoi(b) != eng_admit_marker || unlink(f) != 0)
        return;
    say("volume %" PRIu32 ": the admit of a marker of type %u held until a transfer drains", rv->number,
        (unsigned)eng_admit_marker);
    for (int i = 0; i < 2000; i++) {
        pthread_mutex_lock(&rv->mu);
        int d = rv->mode == M_WRITER && rtr_draining(rv);
        pthread_mutex_unlock(&rv->mu);
        if (d)
            break;
        usleep(10000);
    }
    say("volume %" PRIu32 ": the held admit of a marker of type %u goes on", rv->number, (unsigned)eng_admit_marker);
}

/* jr_ops.admit, under buf_lock: the core's positions must be the engine's */
static int op_admit(void *ctx, struct eng *db, uint64_t fno, uint32_t span)
{
    struct rvol *rv = ctx;
    if (G.admit_hold)
        admit_held(rv);
    pthread_mutex_lock(&rv->mu);
    uint64_t pos = 0;
    if (rv->failed && G.mutant != RM_PROMOTEFAILEDWRITER) {
        pthread_mutex_unlock(&rv->mu);
        if (G.mutant != RM_NODEPOSE)
            eng_leader_depose(db);
        return TSDB_ERR_UNAVAILABLE;
    }
    /* M_PROMOTING: the new writer engine is listed (tsdb_cvol_replace) before the driver's mode says so; a write in
     * that window is refused for a retry, never taken as a sign that this node no longer leads (that deposed the
     * fresh leader for good) */
    if (rv->mode == M_PROMOTING) {
        pthread_mutex_unlock(&rv->mu);
        return TSDB_ERR_UNAVAILABLE;
    }
    /* a planned transfer drains (rtransfer.c, D14): refused for a retry, definite (never admitted) */
    if (rv->mode == M_WRITER && !rtr_admit_ok(rv)) {
        pthread_mutex_unlock(&rv->mu);
        return TSDB_ERR_UNAVAILABLE;
    }
    /* no read lease (§7.1): a write that raced the check in tsdbd is refused the same way, never taken as a deposal.
     * Any lease will do for a write, whatever heartbeat earned it (cvol_why_write). */
    if (rv->mode == M_WRITER && !cluster_lease_valid() && !(G.late_wal && rv->stop)) {
        pthread_mutex_unlock(&rv->mu);
        return TSDB_ERR_UNAVAILABLE;
    }
    /* E30 (D17): refuse client data writes (small rows and COMMIT markers) before the WAL append while this server
     * or any current ISR member is FULL; settles (MK_COLD), GC, digests, drops and NOW continue so young data drains. */
    if (rv->mode == M_WRITER && (eng_admit_marker == 0 || eng_admit_marker == MK_COMMIT) && vol_full_locked(rv) &&
        G.mutant != RM_FULLAFTERADMIT) {
        atomic_fetch_add_explicit(&rv->full_refusals, 1, memory_order_relaxed);
        atomic_fetch_add_explicit(&G.full_refusals_total, 1, memory_order_relaxed);
        pthread_mutex_unlock(&rv->mu);
        return TSDB_ERR_UNAVAILABLE;
    }
    int rc = rv->mode == M_WRITER && rv->core ? repl_write(rv->core, span, &pos) : REPL_E_NOTLEADER;
    if (rc == REPL_OK && G.skip_pos == 1) { /* the fault: the core's positions run one ahead of the log numbers */
        char f[sizeof G.dir + 16];
        snprintf(f, sizeof f, "%s/skippos", G.dir);
        if (access(f, F_OK) == 0) {
            G.skip_pos = 2;
            rc = repl_write(rv->core, 1, &pos);
        }
    }
    if (rc == REPL_OK && pos != fno && G.mutant != RM_ADMITNOCHECK) {
        eng_fail(db, "replication: the core's position is not the log number", TSDB_ERR_CORRUPT);
        rc = REPL_E_FAILED;
    }
    pthread_cond_signal(&rv->cv);
    pthread_mutex_unlock(&rv->mu);
    if (rc == REPL_E_NOTLEADER)
        eng_leader_depose(db);
    return rc == REPL_OK ? 0 : TSDB_ERR_UNAVAILABLE;
}

/* jr_ops.admit_probe: what op_admit would answer for a marker now (MK_COLD: FULL does not refuse it), nothing handed
 * out, no deposal (the admit itself does that). A settle asks before its chunk puts: below min_isr its objects would
 * only become orphans that no MK_GC can collect until the ISR is back. */
static int op_admit_probe(void *ctx, struct eng *db)
{
    (void)db;
    struct rvol *rv = ctx;
    pthread_mutex_lock(&rv->mu);
    int rc = REPL_E_NOTLEADER;
    if ((!rv->failed || G.mutant == RM_PROMOTEFAILEDWRITER) && rv->mode == M_WRITER && rtr_admit_would(rv) &&
        (cluster_lease_valid() || (G.late_wal && rv->stop)) && rv->core)
        rc = repl_can_write(rv->core);
    pthread_mutex_unlock(&rv->mu);
    return rc == REPL_OK ? 0 : TSDB_ERR_UNAVAILABLE;
}

static int leading_locked(struct rvol *rv, uint64_t *epoch);

/* When the first heartbeat was built that says this server leads rv in the epoch it leads now; 0: none, or it does not
 * lead (rv->mu held) */
static uint64_t led_beat_locked(struct rvol *rv)
{
    uint64_t e = 0;
    return leading_locked(rv, &e) == 1 && rv->led_beat_epoch == e ? rv->led_beat_ns : 0;
}

/* jr_ops.read_probe: what cvol_why says of a read */
static int op_read_probe(void *ctx, struct eng *db)
{
    (void)db;
    struct rvol *rv = ctx;
    pthread_mutex_lock(&rv->mu);
    uint64_t beat = led_beat_locked(rv);
    pthread_mutex_unlock(&rv->mu);
    return cluster_lease_covers(beat) ? 0 : TSDB_ERR_UNAVAILABLE;
}

/* The writer's durable end to the core (rv->mu held); db NULL for synclate's held report */
static void synced_locked(struct rvol *rv, struct eng *db, uint64_t last)
{
    if (rv->core && last > rv->synced_rep) {
        rv->synced_rep = last;
        repl_synced(rv->core, last);
        if (G.mutant == RM_COMMITBYLEADER && db)
            eng_leader_commit(db, last);
        pthread_cond_signal(&rv->cv);
    }
}

/* jr_ops.synced: the writer's own durable end */
static void op_synced(void *ctx, struct eng *db, uint64_t last)
{
    struct rvol *rv = ctx;
    pthread_mutex_lock(&rv->mu);
    if (G.sync_late && (rv->sync_n++ & 1) == 0 && last > rv->synced_rep) {
        if (last > rv->sync_late)
            rv->sync_late = last;
    } else {
        synced_locked(rv, db, last);
    }
    pthread_mutex_unlock(&rv->mu);
}

/* ------------------------------------------------------------------ bulk files */

/* The jobs of one file to its peers. `detached`: nobody waits; the last `done` closes fd and frees it. `pend[i]`: the
 * jobs not done to the replica at record position i. */
struct shipwait {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int pending, failed, detached, fd;
    int pend[META_REPLICAS_MAX];
};

/* a job's `arg`: its file and the peer it goes to (freed by ship_done) */
struct shipjob {
    struct shipwait *w;
    int peer;
};

static struct shipwait *ship_new(int fd)
{
    struct shipwait *w = calloc(1, sizeof *w);
    if (!w)
        return NULL;
    pthread_mutex_init(&w->mu, NULL);
    tsdb_cond_init_mono(&w->cv);
    w->fd = fd;
    return w;
}

static void ship_free(struct shipwait *w)
{
    close(w->fd);
    pthread_mutex_destroy(&w->mu);
    pthread_cond_destroy(&w->cv);
    free(w);
}

/* Lets go of w: freed now if no job holds it, else by the last done. */
static void ship_detach(struct shipwait *w)
{
    pthread_mutex_lock(&w->mu);
    int left = w->pending;
    w->detached = 1;
    pthread_mutex_unlock(&w->mu);
    if (!left)
        ship_free(w);
}

static void ship_done(void *arg, uint64_t file, int status, uint64_t sent)
{
    (void)file, (void)sent;
    struct shipjob *j = arg;
    struct shipwait *w = j->w;
    pthread_mutex_lock(&w->mu);
    int last = --w->pending == 0 && w->detached;
    w->pend[j->peer]--;
    if (status != PL_OK)
        w->failed++;
    pthread_cond_broadcast(&w->cv);
    pthread_mutex_unlock(&w->mu);
    free(j);
    if (last)
        ship_free(w);
}

/* Sends the file (fd, size) under marker name `mname` to `to` (a node index), or to every other replica (-1); w
 * counts the jobs (a peer that did not stage it fetches it later, replica_missing). */
static void bulk_out(struct rvol *rv, int fd, uint64_t size, const char *mname, int to, struct shipwait *w)
{
    uint8_t meta[PL_META_MAX];
    size_t ml = rw_encode_bulk_meta(meta, sizeof meta, rv->number, size, mname);
    if (!ml)
        return;
    for (int i = 0; i < (int)rv->rec.nrep && i < META_REPLICAS_MAX; i++) {
        if (i == rv->self || (to >= 0 && i != to))
            continue;
        struct plink *l = link_of(rv->rec.rep[i].node, 1);
        if (to < 0 && !peer_in_isr_locked(rv, i) && (rv->peer[i].full || (l && !plink_up(l) && G.mutant != RM_SHIPDEAD)))
            continue; /* E30 (D17): do not ship part files to a FULL non-ISR replica; it FETCHes once FULL clears.
                       * Nor to one whose link is down: each queued job holds the file open until the peer is back
                       * or its link is pruned, and the replica fetches what it missed at its apply anyway. */
        struct shipjob *sj = l ? malloc(sizeof *sj) : NULL;
        if (!sj)
            continue;
        *sj = (struct shipjob){w, i};
        pthread_mutex_lock(&G.mu);
        uint64_t file = ++G.fileno;
        pthread_mutex_unlock(&G.mu);
        struct pl_job j = {.file = file, .fd = fd, .base = 0, .length = size, .meta = meta, .meta_len = ml,
                           .max_attempts = 3, .flags = PL_JOB_NO_RESUME, .done = ship_done, .arg = sj};
        pthread_mutex_lock(&w->mu);
        w->pending++;
        w->pend[i]++;
        pthread_mutex_unlock(&w->mu);
        if (plink_bulk_send(l, &j) != PL_OK) {
            pthread_mutex_lock(&w->mu);
            w->pending--;
            w->pend[i]--;
            pthread_mutex_unlock(&w->mu);
            free(sj);
        }
    }
}

/* One COMMIT's files (M2 of the r3d review). op_ship queues a file to every replica and returns; op_ship_wait, after
 * the COMMIT's last file, waits for all of them under one deadline: SHIP_BASE_MS (or twice isr_lag_ms, if more) plus
 * the bytes at SHIP_MIN_BPS, from the first file's send. It also stops waiting for a replica the ISR no longer holds.
 * Past the deadline the marker goes out anyway: the transfers go on (the last done closes the file), a replica that
 * has not staged a file fetches it when it applies the marker (replica_missing), and one that cannot keep up lags
 * behind the marker and leaves the ISR by the core's rule (isr_lag). Waiting 30 s per file, as before, held jr_serial
 * and the large write's fence N x 30 s for a stopped replica. The batch is per thread: the engine calls ship and
 * ship_wait on the writer's thread, one COMMIT at a time. */
enum { SHIP_BASE_MS = 3000 };
#define SHIP_MIN_BPS (32ull << 20)

static __thread struct shipbatch {
    struct rvol *rv;
    struct shipwait **w;
    size_t n, cap;
    uint64_t bytes, t0;
} tl_ship;

/* holds rv->mu: whether the replica at record position i is in the ISR the record names */
static int in_isr_locked(const struct rvol *rv, int i)
{
    for (uint32_t k = 0; k < rv->rec.nisr && k < META_REPLICAS_MAX; k++)
        if (rv->rec.isr[k] == rv->rec.rep[i].node)
            return 1;
    return 0;
}

/* Waits for w's jobs to the replicas still in the ISR until `deadline` (now_ms); 1 when they are all done. */
static int ship_wait_one(struct rvol *rv, struct shipwait *w, uint64_t deadline)
{
    for (;;) {
        uint32_t isr = 0;
        pthread_mutex_lock(&rv->mu);
        for (int i = 0; i < (int)rv->rec.nrep && i < META_REPLICAS_MAX; i++)
            if (in_isr_locked(rv, i) || G.mutant == RM_SHIPNOISR)
                isr |= 1u << i;
        pthread_mutex_unlock(&rv->mu);
        pthread_mutex_lock(&w->mu);
        int left = 0;
        for (int i = 0; i < META_REPLICAS_MAX; i++)
            if (w->pend[i] > 0 && (isr & (1u << i)))
                left++;
        uint64_t now = now_ms();
        if (!left || now >= deadline) {
            pthread_mutex_unlock(&w->mu);
            return !left;
        }
        /* woken by a done; the ISR is looked at again every 100 ms */
        uint64_t slice = deadline - now < 100 ? deadline - now : 100;
        tsdb_cond_timedwait_ms(&w->cv, &w->mu, (int64_t)slice);
        pthread_mutex_unlock(&w->mu);
    }
}

static void ship_batch_end(int wait)
{
    struct shipbatch *b = &tl_ship;
    uint32_t lag = 0;
    /* the writer's thread, not the volume's: rv->rec is the manager's to rewrite (rec_set) under rv->mu. Read only for
     * a wait, which op_ship_wait asks with its own engine's ctx (alive while the engine is): a batch left behind
     * (wait 0) may name a driver that repld_close_end has freed since */
    if (wait && b->rv) {
        pthread_mutex_lock(&b->rv->mu);
        lag = b->rv->rec.isr_lag_ms;
        pthread_mutex_unlock(&b->rv->mu);
    }
    uint64_t span = 2ull * (lag ? lag : 1000);
    uint64_t deadline = b->t0 + (span > SHIP_BASE_MS ? span : SHIP_BASE_MS) + b->bytes * 1000 / SHIP_MIN_BPS;
    int late = 0;
    for (size_t i = 0; i < b->n; i++) {
        if (wait && !ship_wait_one(b->rv, b->w[i], deadline))
            late++;
        ship_detach(b->w[i]); /* a job still queued reads fd later: the last done closes it */
    }
    if (late)
        say("volume %" PRIu32 ": %d of %zu files of a COMMIT not staged by every ISR member in %" PRIu64
            " ms: the marker goes out, a replica without one fetches it", b->rv->number, late, b->n,
            deadline - b->t0);
    free(b->w);
    *b = (struct shipbatch){0};
}

/* jr_ops.ship: the pending part file of a COMMIT, queued to every replica (on the writer's thread) */
static int op_ship(void *ctx, struct eng *db, const char *file, const char *mname, uint64_t size)
{
    struct rvol *rv = ctx;
    struct shipbatch *b = &tl_ship;
    if (b->n && b->rv != rv)
        ship_batch_end(0); /* a batch left by an engine that never called ship_wait: not waited for */
    if (b->n == b->cap) {
        size_t cap = b->cap ? 2 * b->cap : 16;
        struct shipwait **nw = realloc(b->w, cap * sizeof *nw);
        if (!nw)
            return TSDB_ERR_NOMEM;
        b->w = nw, b->cap = cap;
    }
    int fd = openat(db->dirfd, file, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    struct shipwait *w = ship_new(fd);
    if (!w) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    if (!b->n)
        b->rv = rv, b->t0 = now_ms(), b->bytes = 0;
    b->w[b->n++] = w;
    b->bytes += size;
    pthread_mutex_lock(&rv->mu);
    if (!rv->stop) /* no links any more (op_bytes): no job, so the wait for this file ends at once */
        bulk_out(rv, fd, size, mname, -1, w);
    pthread_mutex_unlock(&rv->mu);
    if (G.mutant == RM_SHIPPERFILE) { /* planted: the code before the review's M2, 30 s for each file */
        pthread_mutex_lock(&w->mu);
        struct timespec dl;
        tsdb_cond_deadline_ms(&dl, 30000);
        while (w->pending > 0 && pthread_cond_timedwait(&w->cv, &w->mu, &dl) != ETIMEDOUT)
            ;
        pthread_mutex_unlock(&w->mu);
    }
    return 0;
}

/* jr_ops.ship_wait: after a COMMIT's last ship (and after a failed one): the one wait of the batch */
static int op_ship_wait(void *ctx, struct eng *db, int failed)
{
    (void)db;
    if (tl_ship.n && tl_ship.rv == ctx) {
        ship_batch_end(!failed);
        if (!failed) /* a large write's files are staged on the replicas (or their deadline passed), its COMMIT not
                      * written: once per COMMIT, after its one wait (the per-file wait it followed is gone) */
            crash_point(CP_PREPARED_BEFORE_COMMIT);
    } else if (tl_ship.n)
        ship_batch_end(0);
    return 0;
}

struct rin {
    struct rin *next;
    struct plink *l;
    uint64_t file, total;
    uint32_t volume;
    char name[RW_NAME_MAX + 1];
    uint8_t *buf; /* the file in memory, or NULL: it goes to the spill file `tmp` (fd) of the volume's directory */
    int fd;
    char tmp[48];
};

/* frees a receive and removes its spill file (a transfer that did not end in a stage) */
static void rin_free(struct rin *r)
{
    if (!r)
        return;
    if (r->fd >= 0)
        close(r->fd);
    if (r->tmp[0]) {
        struct eng *db = tsdb_cvol_ref(G.t, r->volume);
        if (db)
            replica_spill_drop(db, r->tmp);
        tsdb_cvol_unref(&db);
    }
    free(r->buf);
    free(r);
}

static struct rin *rin_find(struct plink *l, uint64_t file, int unlink_it)
{
    for (struct rin **pp = &G.ins; *pp; pp = &(*pp)->next)
        if ((*pp)->l == l && (*pp)->file == file) {
            struct rin *r = *pp;
            if (unlink_it)
                *pp = r->next;
            return r;
        }
    return NULL;
}

static int bin_open(void *arg, struct plink *l, uint64_t file, const void *meta, size_t meta_len, uint64_t total,
                    uint64_t *resume, int *prefix_fd)
{
    if (plink_kind(l) == PL_KIND_SNAP || rsnap_owns(l, file, meta, meta_len)) /* a snapshot's file: rsnap.c's (D7) */
        return rsnap_bin_open(arg, l, file, meta, meta_len, total, resume, prefix_fd);
    (void)arg;
    struct rin *r = calloc(1, sizeof *r);
    uint64_t size;
    if (!r)
        return -1;
    r->fd = -1;
    int brc = rw_decode_bulk_meta(meta, meta_len, &r->volume, &size, r->name, sizeof r->name);
    if (brc == RW_E_CHECK) {
        uint64_t n = atomic_fetch_add_explicit(&G.bulk_ck_drops, 1, memory_order_relaxed) + 1;
        if ((n - 1) % 1000 == 0)
            say("node %" PRIu32 ": a bulk file meta failed its driver check, dropped (%" PRIu64 " so far)",
                plink_peer(l), n);
        free(r);
        return -1;
    }
    if (brc != 0 || size != total || total > (1ull << 32) || !vol_listed(r->volume)) {
        free(r);
        return -1;
    }
    /* E30 (D17) / E53: refuse incoming bulk part files for a non-ISR replica while its disk (or server) is FULL so
     * large writes on the healthy ISR never fill a FULL disk via staging/spilling; the replica FETCHes once FULL clears. */
    if (vol_local_full(r->volume)) {
        struct rvol *rv = vol_find(r->volume);
        int reject_full = 0;
        if (rv) {
            pthread_mutex_lock(&rv->mu);
            if (rv->mode == M_REPLICA && !self_in_isr_locked(rv)) {
                reject_full = 1;
                if (!rv->full_pause_said) {
                    say("volume %" PRIu32 ": non-ISR replica is FULL (fill %" PRIu8 "%% >= %" PRIu32
                        "%%): pausing catch-up", rv->number, vol_local_fill_pct(rv->number), rv->rec.young_high_pct);
                    rv->full_pause_said = 1;
                }
            }
            pthread_mutex_unlock(&rv->mu);
            vol_put(rv);
        }
        if (reject_full) {
            free(r);
            return -1;
        }
    }
    if (total > G.spill_bytes) {
        /* a large file goes to disk as it arrives, never whole into memory (r3d review M3) */
        struct eng *db = tsdb_cvol_ref(G.t, r->volume);
        r->fd = db ? replica_spill_open(db, r->tmp, sizeof r->tmp) : -1;
        tsdb_cvol_unref(&db);
        if (r->fd < 0) {
            r->tmp[0] = 0;
            free(r);
            return -1;
        }
        if (!G.spill_said) {
            G.spill_said = 1;
            say("volume %" PRIu32 ": receives %s (%" PRIu64 " bytes) into %s, not into memory", r->volume, r->name,
                total, r->tmp);
        }
    } else if (!(r->buf = malloc(total ? total : 1))) {
        free(r);
        return -1;
    }
    r->l = l, r->file = file, r->total = total;
    *resume = 0;
    *prefix_fd = -1;
    pthread_mutex_lock(&G.mu);
    struct rin *old = rin_find(l, file, 1); /* the same file begun again (a reconnect): from 0 */
    r->next = G.ins;
    G.ins = r;
    pthread_mutex_unlock(&G.mu);
    rin_free(old);
    return 0;
}


/* Bounded async stage workers (server/stagepool.[ch]), one pool per disk: they keep PL_KIND_BULK link threads off
 * synchronous write/fdatasync/fsync(dir) I/O so bulk part transfers stream at wire rate across volumes while
 * replica_stage() runs in parallel on NVMe. A follower never ACKs a COMMIT marker until replica_stage() finishes and
 * calls stg_put(), so durability is unchanged. A disk that hangs fills only its own pool (a disk is a fault domain). */
static void stage_run(void *ctx, uint32_t volume, const char *name, const uint8_t *buf, size_t total)
{
    (void)ctx;
    struct eng *db = tsdb_cvol_ref(G.t, volume);
    if (db)
        (void)replica_stage(db, name, buf, total);
    tsdb_cvol_unref(&db);
}

static void stage_done(void *ctx)
{
    struct rvol *rv = ctx;
    post(rv, IN_WAKE, 0, NULL, 0);
    vol_put(rv);
}

static const struct stagepool_ops STAGE_OPS = {.run = stage_run, .done = stage_done};

static int bin_data(void *arg, struct plink *l, uint64_t file, uint64_t off, const void *p, size_t n)
{
    if (plink_kind(l) == PL_KIND_SNAP || rsnap_owns(l, file, NULL, 0))
        return rsnap_bin_data(arg, l, file, off, p, n);
    (void)arg;
    pthread_mutex_lock(&G.mu);
    struct rin *r = rin_find(l, file, 0);
    pthread_mutex_unlock(&G.mu);
    if (!r || off > r->total || n > r->total - off)
        return -1;
    if (r->buf)
        memcpy(r->buf + off, p, n);
    else
        for (size_t done = 0; done < n;) {
            ssize_t w = pwrite(r->fd, (const uint8_t *)p + done, n - done, (off_t)(off + done));
            if (w < 0 && errno == EINTR)
                continue;
            if (w <= 0)
                return -1; /* the sender stops; bin_end removes the file */
            done += (size_t)w;
        }
    if (off + n < r->total)
        return 0;
    /* the last bytes: stage asynchronously on the stage worker pool so PL_KIND_BULK never stalls on NVMe fsyncs */
    struct rvol *rv = vol_find(r->volume);
    if (!rv)
        return -1;
    pthread_mutex_lock(&G.mu);
    int drop = G.drop_bulk > 0 ? G.drop_bulk-- : 0;
    pthread_mutex_unlock(&G.mu);
    if (drop) {
        say("TEST: volume %" PRIu32 ": %s received and not staged (dropbulk)", r->volume, r->name);
        vol_put(rv);
        return 0;
    }
    if (r->buf) {
        int sp = stagepool_enqueue(&STAGE_OPS, rv->disk_root, rv, r->volume, r->name, r->buf, r->total);
        if (sp == STAGEPOOL_QUEUED) {
            r->buf = NULL; /* ownership transferred to the stage worker (frees buf and calls vol_put(rv)) */
            return 0;
        }
        if (sp == STAGEPOOL_FULL) {
            /* the disk's pool is full (its workers are stuck, or it is far behind): never staged inline here, on the
             * thread that receives the files of every disk. The file is refused; do_sync FETCHes it again. */
            static _Atomic uint64_t said_ms;
            uint64_t now = now_ms(), last = atomic_load(&said_ms);
            if (now - last >= 10000 && atomic_compare_exchange_strong(&said_ms, &last, now))
                say("volume %" PRIu32 ": the stage workers of %s are full: %s refused, fetched again later", r->volume,
                    rv->disk_root, r->name);
            vol_put(rv);
            return -1;
        }
    }
    struct eng *db = tsdb_cvol_ref(G.t, r->volume);
    int rc = TSDB_ERR_UNAVAILABLE;
    if (db && r->buf)
        rc = replica_stage(db, r->name, r->buf, r->total);
    else if (db) {
        rc = replica_stage_spilled(db, r->name, r->fd, r->tmp, r->total);
        r->tmp[0] = 0; /* renamed, or removed by the failed stage */
    }
    tsdb_cvol_unref(&db);
    if (rc == 0)
        post(rv, IN_WAKE, 0, NULL, 0); /* a COMMIT may be durable now: sync and ACK */
    vol_put(rv);
    return rc == 0 ? 0 : -1;
}

static void bin_end(void *arg, struct plink *l, uint64_t file, int status)
{
    if (plink_kind(l) == PL_KIND_SNAP || rsnap_owns(l, file, NULL, 0)) {
        rsnap_bin_end(arg, l, file, status);
        return;
    }
    (void)arg, (void)status;
    pthread_mutex_lock(&G.mu);
    struct rin *r = rin_find(l, file, 1);
    pthread_mutex_unlock(&G.mu);
    rin_free(r);
}

/* ------------------------------------------------------------------ the inbox */

static int peer_kind(int kind) { return kind == IN_MSG || kind == IN_FETCH || kind == IN_SNAP; }

/* the volume's thread took `it` off the inbox */
static void inbox_took(struct rvol *rv, const struct item *it)
{
    if (!peer_kind(it->kind))
        return;
    rv->in_bytes -= sizeof *it + it->n;
    if (rv->in_waiters)
        pthread_cond_broadcast(&rv->in_space);
    if (!rv->in_bytes && rv->in_full) {
        rv->in_full = 0;
        say("volume %" PRIu32 ": the inbox is empty again", rv->number);
    }
    if (G.stall_inbox) {
        char f[sizeof G.dir + 16], fv[sizeof G.dir + 32];
        snprintf(f, sizeof f, "%s/stallinbox", G.dir);
        snprintf(fv, sizeof fv, "%s/stallinbox.%" PRIu32, G.dir, rv->number);
        /* the stall ends at repld_stop too: a test that died with the file in place left a replica that logged
         * "shutting down" and then waited in repld_stop's join for ever, holding its io_uring ring under init, so
         * that every later io_uring run on the machine failed to start (2026-11-18) */
        for (struct timespec w = {0, 10000000}; !rv->stop && (access(f, F_OK) == 0 || access(fv, F_OK) == 0);) {
            pthread_mutex_unlock(&rv->mu);
            nanosleep(&w, NULL);
            pthread_mutex_lock(&rv->mu);
        }
    }
}

/* Room in the inbox for a peer frame of `need` bytes (rv->mu held), else 0: the link's thread waits a little (which
 * stops reading the link: TCP pushes back on the sender), then the frame is dropped and the core sends it again. The
 * inbox is never larger than the bound plus one frame (a frame alone always gets in), and local items are not counted
 * (they are small and must not be lost). A failed volume reads nothing: its frames are dropped at once.
 * The wait happens once per stall: while `in_full` is set (until the inbox empties) a frame is dropped at once. The
 * link and its thread are shared by every volume between the two nodes, so a volume whose disk is stuck (an NFS
 * server down for hours) must not hold up the others' frames: were each of its frames to wait, its leader's resends
 * alone would keep the thread asleep, and the replica would leave the ISR of every volume on that link (r3d-isr
 * review H1; test_cluster inboxshared). */
static int inbox_room(struct rvol *rv, size_t need)
{
    if (rv->in_bytes + need <= G.inbox_bytes || !rv->in_bytes)
        return 1;
    if (rv->in_full && G.mutant != RM_INBOXWAITALL)
        return 0;
    struct timespec dl;
    tsdb_cond_deadline_ms(&dl, INBOX_WAIT_MS);
    while (!rv->stop && !rv->failed && rv->in_bytes && rv->in_bytes + need > G.inbox_bytes) {
        rv->in_waiters++;
        int rc = pthread_cond_timedwait(&rv->in_space, &rv->mu, &dl);
        rv->in_waiters--;
        if (rc == ETIMEDOUT)
            break;
    }
    if (rv->in_bytes + need <= G.inbox_bytes || !rv->in_bytes)
        return 1;
    if (!rv->in_full) {
        rv->in_full = 1;
        say("volume %" PRIu32 ": the inbox holds %zu bytes of peer frames, its bound: frames are dropped (sent again)",
            rv->number, rv->in_bytes);
    }
    return 0;
}

void post(struct rvol *rv, int kind, uint32_t node, const void *p, size_t n)
{
    struct item *it = malloc(sizeof *it + n);
    if (!it)
        return; /* a lost message: the core sends again */
    it->next = NULL, it->kind = kind, it->node = node, it->n = n;
    if (n)
        memcpy(it->data, p, n);
    pthread_mutex_lock(&rv->mu);
    if (peer_kind(kind)) {
        if (!inbox_room(rv, sizeof *it + n)) {
            pthread_mutex_unlock(&rv->mu);
            free(it);
            return;
        }
        rv->in_bytes += sizeof *it + n;
    }
    if (rv->in_tail)
        rv->in_tail->next = it;
    else
        rv->in_head = it;
    rv->in_tail = it;
    pthread_cond_signal(&rv->cv);
    pthread_mutex_unlock(&rv->mu);
}

/* TSDB_REPLD_TEST=flipraw=ack|head|desc (tests only): one bit of a received message flipped in its wire bytes, before
 * the decode and its driver check (test_cluster drvcheck). ack, on a writer: every 2nd ACK whose written lies above its
 * durable gets one bit of durable flipped so that it lands inside (durable, written], which no structural bound can
 * see (review F3); head, on a replica: every 8th APPEND with records, bit 0 of its commit or bit 3 of its off, in turn;
 * desc: every 2nd APPEND with two records or more (starting at the first), bit 0 of the last descriptor's epoch or
 * span, in turn. 1 when it flipped (the first flip of each field is said). */
static int flip_raw(struct rvol *rv, uint8_t *p, size_t n, int from)
{
    if (n < RW_HEAD + RW_CHECK || p[0] != RW_VERSION)
        return 0;
    uint32_t nrec;
    memcpy(&nrec, p + RW_HEAD - 4, 4);
    const char *what = NULL;
    switch (G.flip_raw) {
    case FR_ACK: {
        uint64_t d, w;
        memcpy(&d, p + 52, 8); /* durable, then written (replwire.h: the 12 u64 from byte 20) */
        memcpy(&w, p + 60, 8);
        if (p[1] != REPL_M_ACK || rv->mode != M_WRITER || w <= d || ++rv->raw_n % 2)
            return 0;
        for (int b = 0; b < 63 && !what; b++) {
            uint64_t f = d ^ (1ull << b);
            if (f > d && f <= w) {
                memcpy(p + 52, &f, 8);
                rv->raw_true = d;
                what = "an ACK's durable";
            }
        }
        break;
    }
    case FR_HEAD:
        if (p[1] != REPL_M_APPEND || !nrec || ++rv->raw_n % 8)
            return 0;
        if ((rv->raw_n / 8) % 2)
            p[44] ^= 1, what = "an APPEND's commit"; /* bit 0 of commit */
        else
            p[RW_HEAD + 8] ^= 8, what = "an APPEND's off"; /* bit 3 of off */
        break;
    case FR_DESC: {
        if (p[1] != REPL_M_APPEND || nrec < 2 || !rw_msg_check_at(p, n))
            return 0;
        uint64_t prev_pos;
        memcpy(&prev_pos, p + 28, 8); /* prev_pos (replwire.c: f[1] from byte 20) */
        if (rv->core && prev_pos > repl_written(rv->core))
            return 0; /* gap APPEND behind a dropped one: never advance raw_m into a parity lock */
        unsigned k = rv->raw_m++;
        if (k % 2) /* every 2nd with several: never all of them, or the resends never get through */
            return 0;
        uint8_t *d = p + RW_HEAD + RW_APPEND_HEAD + (size_t)(nrec - 1) * RW_DESC;
        if ((k / 2) % 2 == 0)
            d[8] ^= 1, what = "a descriptor's epoch"; /* bit 0 of the last descriptor's epoch */
        else
            d[16] ^= 1, what = "a descriptor's span"; /* bit 0 of its n */
        break;
    }
    default:
        return 0;
    }
    /* the first flip of each field is said */
    static const char *const fields[] = {"an ACK's durable", "an APPEND's commit", "an APPEND's off",
                                         "a descriptor's epoch", "a descriptor's span"};
    unsigned bit = 0;
    for (unsigned i = 0; what && i < sizeof fields / sizeof *fields; i++)
        if (!strcmp(what, fields[i]))
            bit = 1u << i;
    if (what && !(rv->raw_said & bit)) {
        rv->raw_said |= bit;
        say("volume %" PRIu32 ": flipraw: flipped %s from node %" PRIu32 " on the wire", rv->number, what,
            rv->rec.rep[from].node);
    }
    return what != NULL;
}

/* TSDB_REPLD_TEST=flipin[=epoch|desc] (tests only): one field of a received APPEND changed as a flipped bit on the
 * wire would change it, before msg_refused. flipin: a byte of its first record; epoch, in turn: bit 40 of the
 * message's epoch, bit 1 of it, bit 40 of descriptor 0's epoch; desc, in turn: bit 20 of descriptor 0's position, bit
 * 4 of its span (the record itself intact). */
static void flip_received(struct rvol *rv)
{
    struct repl_rec *d = (struct repl_rec *)rv->cur.m.rec;
    unsigned k = (unsigned)(rv->flip_n / 8);
    switch (G.flip_in) {
    case FI_EPOCH:
        if (k % 3 == 0)
            rv->cur.m.epoch ^= 1ull << 40;
        else if (k % 3 == 1)
            rv->cur.m.epoch ^= 2;
        else
            d[0].epoch ^= 1ull << 40;
        break;
    case FI_DESC:
        if (k % 2 == 0)
            d[0].pos ^= 1ull << 20;
        else
            d[0].n ^= 1u << 4;
        break;
    default:
        ((uint8_t *)rv->cur.bytes)[rv->cur.lens[0] / 2] ^= 0x10;
    }
}

/* Why a decoded peer message must not reach the core, or NULL. The data links carry no frame check by default
 * (server/plcheck.h): what a flipped bit in a header or control field could make is bounded here, and such a message
 * is dropped and counted; the sender's resend repairs it. Metadata-only types come from the metadata group through
 * the driver (IN_META), never from a peer. No epoch a peer names may lie above the highest one this member knows,
 * the volume's record in the local metadata copy or its core's fence: the core takes a higher epoch as a new leader
 * and saves it as its fence durably (raise_fence), so one flipped high bit would fence the replica above every epoch
 * the group will ever hand out (review F1). A copy that lags drops a new leader's first messages until it catches up
 * (a member of the new epoch's ISR answered its fence through the copy, so its copy has it); the resend comes after.
 * The descriptors of an APPEND go up in epoch from prev_epoch and none passes the message's epoch (a leader's log is
 * in epoch order); each goes into the replica's history unchecked otherwise. An ACK names the replica's verified
 * prefix: durable <= written <= this log's end (the driver's keep bound and the core's commit point take it); a flip
 * of durable inside [the true durable, written] passes that bound and is the one field no structural check can catch
 * (design-rdma.md 6: `header` covers it). Every record of an APPEND must be the one its descriptor names (wal_record
 * checks its header and checksum): one that is not is never appended, and never stops the volume either, as it did
 * when only the apply checked it. */
static const char *msg_refused(struct rvol *rv, const struct rw_msg *c)
{
    const struct repl_msg *m = &c->m;
    switch (m->type) {
    case REPL_M_FENCE:
        return G.mutant == RM_NOMETAREFUSE ? NULL : "a metadata-only type from a peer";
    case REPL_M_FENCE_REPLY:
    case REPL_M_META:
    case REPL_M_ISR_REQ:
    case REPL_M_RESIGN:
        return G.mutant == RM_NOMETAREFUSE || G.mutant == RM_METAFENCEONLY ? NULL : "a metadata-only type from a peer";
    default:
        break;
    }
    uint64_t known = repl_epoch(rv->core);
    if (rv->rec.epoch > known)
        known = rv->rec.epoch;
    /* Allow REPL_M_REFUSE at known + 1: if a Raft leader fenced a follower to e + 1 and stopped before committing
     * VOLUME_LEADER while the epoch e leader missed the FENCE, the follower refuses APPEND(e) with REFUSE(e + 1);
     * dropping that REFUSE wedges the follower out of the ISR permanently, whereas accepting +1 deposes the leader
     * so leader_deposed() advances the volume cleanly to e + 1. High-bit and >= +2 flips remain rejected. */
    uint64_t max_ep = (m->type == REPL_M_REFUSE && known < UINT64_MAX) ? known + 1 : known;
    if (G.mutant != RM_NOEPOCHBOUND && (m->epoch > max_ep || m->last_epoch > known || m->prev_epoch > known))
        return "an epoch above the highest this member knows";
    switch (m->type) {
    case REPL_M_ACK:
        if (m->durable > m->written || m->written > repl_written(rv->core))
            return "an ACK beyond the log";
        return NULL;
    case REPL_M_APPEND:
        /* An epoch has one leader, and the record names it. The core takes the sender's word for an epoch above its own
         * (the message may come before the record's push has reached it), so what the record says is asked here. */
        if (m->epoch == rv->rec.epoch && rv->rec.rep[m->from].node != rv->rec.leader && G.mutant != RM_APPENDANYLEADER)
            return "an APPEND from a member that does not lead its epoch";
        for (uint32_t i = 0; i < m->nrec; i++) {
            uint64_t below = i ? m->rec[i - 1].epoch : m->prev_epoch;
            if (G.mutant != RM_NODESCEPOCH && (m->rec[i].epoch > m->epoch || m->rec[i].epoch < below))
                return "a descriptor's epoch out of order";
            wal_rec wr;
            if (wal_record(c->bytes + rv->coff[i], c->lens[i], c->seq, c->off + rv->coff[i], &wr) != c->lens[i] ||
                (G.mutant != RM_NODESCCMP && (wr.fno != m->rec[i].pos || wr.span != m->rec[i].n)))
                return "a record unlike its descriptor";
        }
        return NULL;
    default:
        return NULL;
    }
}

static void on_frame(void *arg, struct plink *l, uint8_t type, const uint8_t *p, size_t n)
{
    (void)arg;
    if (plink_kind(l) == PL_KIND_SNAP) { /* a snapshot's control frame: rsnap.c posts what it keeps (IN_SNAP) */
        rsnap_frame(l, type, p, n);
        return;
    }
    if (plink_kind(l) == PL_KIND_BULK && G.mutant != RM_BULKFRAMES) {
        /* nothing sends a driver frame on a bulk link: a frame type turned into a user type by a flipped bit (the links
         * carry no check by default, plcheck.h) ends the link, and the files on it begin again on the next one */
        say("node %" PRIu32 ": a frame of type %u on a bulk link: the link is closed", plink_peer(l), (unsigned)type);
        plink_reset(l);
        return;
    }
    uint32_t volume;
    if (type == RW_T_MSG && n >= 8)
        memcpy(&volume, p + 4, 4);
    else if (type == RW_T_FETCH && n >= 5)
        memcpy(&volume, p + 1, 4);
    else
        return;
    struct rvol *rv = vol_find(volume);
    if (rv)
        post(rv, type == RW_T_MSG ? IN_MSG : IN_FETCH, plink_peer(l), p, n);
    vol_put(rv);
}

static void on_link(void *arg, struct plink *l, int up)
{
    (void)arg;
    if (up && G.snap_dial && plink_kind(l) == PL_KIND_SNAP) /* TSDB_REPLD_TEST=snapdial: one frame on the new link */
        plink_send(l, 1, "snapdial", 8, 0);
    if (up && (plink_kind(l) == PL_KIND_LOG || plink_kind(l) == PL_KIND_BULK)) {
        /* A replica waiting to retry a missing-part fetch wakes immediately when its leader's link comes up. */
        uint32_t peer = plink_peer(l);
        struct rvol *wake_vols[CLUSTER_REPORT_VOLS];
        uint32_t nw = 0;
        pthread_mutex_lock(&G.mu);
        for (uint32_t i = 0; i < G.nvols && nw < CLUSTER_REPORT_VOLS; i++) {
            G.vols[i]->refs++;
            wake_vols[nw++] = G.vols[i];
        }
        pthread_mutex_unlock(&G.mu);
        for (uint32_t i = 0; i < nw; i++) {
            struct rvol *rv = wake_vols[i];
            pthread_mutex_lock(&rv->mu);
            int wake = 0;
            if (rv->mode == M_REPLICA && rv->rec.leader == peer) {
                rv->fetch_ms = 0;
                wake = rv->fetch_wait_until != 0;
            }
            pthread_mutex_unlock(&rv->mu);
            if (wake)
                post(rv, IN_WAKE, 0, NULL, 0);
            vol_put(rv);
        }
    }
}

/* ------------------------------------------------------------------ actions */

void vol_fail(struct rvol *rv, const char *why)
{
    if (rv->failed)
        return;
    rv->failed = 1;
    pthread_cond_signal(&rv->cv);
    say("volume %" PRIu32 ": stopped: %s", rv->number, why);
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    if (db && (rv->mode == M_WRITER || (eng_jr(db) && G.mutant != RM_PROMOTEFAILEDWRITER)) && G.mutant != RM_NODEPOSE)
        eng_leader_depose(db);
    tsdb_cvol_unref(&db);
}

/* Clears per-leadership-epoch peer tracking fields on promotion and demotion (rv->mu held). Preserves cross-epoch
 * liveness (heard_ms) and retention-state tracking (was_down, bulk_n, rderr). */
static void peer_epoch_reset(struct rvol *rv)
{
    for (int i = 0; i < REPL_MAX_NODES; i++) {
        struct rpeer *p = &rv->peer[i];
        p->sent = p->want = p->sent_ms = p->acked = p->acked_ms = p->gen = p->wrote = p->wrote_ms = p->ahead_ms = 0;
        p->heard = 0;
        p->full = 0;
        p->full_probe_ms = 0;
        p->damaged = 0;
    }
    full_sync_locked(rv);
}

/* TSDB_REPLD_TEST=plantdiverge: the volume's DIVERGED file as a settle's failed digest writes it. Under rv->mu, which
 * it lets go of for the write (the engine reference must not be held across a replace, nor rv->mu across I/O). */
static void plant_diverge(struct rvol *rv)
{
    char f[sizeof G.dir + 32];
    snprintf(f, sizeof f, "%s/diverge.%" PRIu32, G.dir, rv->number);
    if (access(f, F_OK) != 0)
        return;
    /* <dir>/plantfence: a FENCE for the next epoch comes first, of a promotion that is given up and that nobody else
     * hears of (test_cluster divergefence) */
    char ff[sizeof G.dir + 32];
    snprintf(ff, sizeof ff, "%s/plantfence", G.dir);
    if (rv->core && access(ff, F_OK) == 0) {
        unlink(ff);
        struct repl_msg m = {.type = REPL_M_FENCE, .from = REPL_META, .to = rv->self, .leader = -1};
        m.epoch = repl_epoch(rv->core) + 1;
        rset_stamp(rv, &m);
        rv->fence_from = 0;
        repl_recv(rv->core, &m);
        drain(rv);
        say("test: volume %" PRIu32 ": planted a fence at epoch %" PRIu64, rv->number, rv->st.fence);
    }
    pthread_mutex_unlock(&rv->mu);
    unlink(f);
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    int rc = db ? ec_diverge(db, 0, NULL, EC_DIV_TEST) : TSDB_ERR_UNAVAILABLE;
    tsdb_cvol_unref(&db);
    say("test: volume %" PRIu32 ": planted DIVERGED: %s", rv->number, rc ? tsdb_strerror(rc) : "ok");
    pthread_mutex_lock(&rv->mu);
}

static int promote_fn(void *ctx, struct eng **old, struct eng **neu)
{
    struct rvol *rv = ctx;
    if (G.promote_slow) /* a fault for tests: the volume has no engine in the table for as long as this */
        nanosleep(&(struct timespec){1, 0}, NULL);
#ifdef TSDB_TEST_HOOKS
    if (G.promote_swap_hold && test_file("promoteswaphold")) {
        say("test: volume %" PRIu32 ": promote_fn held inside engine swap (promoteswaphold)", rv->number);
        for (uint64_t h0 = now_ms(); test_file("promoteswaphold") && now_ms() - h0 < 30000;)
            nanosleep(&(struct timespec){0, 10 * 1000000L}, NULL);
    }
#endif
    int prc = chunkpeer_cluster_prepare(rv->number, rv->dir);
    if (prc != 0)
        say("volume %" PRIu32 ": promote EC prepare failed (%s)", rv->number, tsdb_strerror(prc));
    int rc = replica_promote(old, rv->epoch_pos, neu);
    if (rc == 0 && (rc = eng_leader_attach(*neu, &rv->ops)) != 0) {
        eng_close(*neu);
        *neu = NULL;
    }
    if (rc == 0)
        eng_feed_set_isr_free_pct(*neu, rv->isr_full ? 0 : 100);
    if (rc == 0 && rv->epoch_pos > 0)
        eng_leader_commit(*neu, rv->epoch_pos); /* epoch_pos is already committed (REPL_A_APPLY): snapshots never cut P=0 while below min_isr */
    return rc;
}

/* Saves REPL with the core's fence, led and floor, the driver's log start and epoch history. Under rv->mu, which it
 * lets go of for the write. */
int save_repl(struct rvol *rv, uint64_t fence, uint64_t led, uint64_t floor)
{
    rv->st.fence = fence;
    rv->st.led = led;
    rv->st.floor = floor;
    if (rv->log_start > rv->st.log_start && rv->log_start - 1 <= floor)
        rv->st.log_start = rv->log_start;
    struct repl_epoch *h = malloc((rv->nhist ? rv->nhist : 1) * sizeof *h);
    if (!h)
        return TSDB_ERR_NOMEM;
    if (rv->nhist) /* rv->hist is NULL until the first epoch */
        memcpy(h, rv->hist, rv->nhist * sizeof *h);
    free(rv->st.hist);
    rv->st.hist = h;
    rv->st.nhist = rv->nhist;
    pthread_mutex_unlock(&rv->mu);
    int rc = replfile_save(rv->rf, &rv->st);
    pthread_mutex_lock(&rv->mu);
    return rc;
}

/* The log's start moved (segments in parts went): the core and the index hear it. */
static void log_start_check(struct rvol *rv)
{
    uint64_t first = 0;
    pthread_mutex_unlock(&rv->mu);
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    int rc = db ? replica_log_start(db, &first) : -1;
    if (rc != 0) {
        uint32_t nh;
        rc = scan_segments(rv, NULL, &nh, &first);
    }
    uint64_t rstart = db ? replica_replay_start(db) : 0;
    tsdb_cvol_unref(&db);
    pthread_mutex_lock(&rv->mu);
    if (rc == 0 && first > rv->log_start) {
        rv->log_start = first;
        repl_log_start(rv->core, first);
        idx_trim(rv, first);
    }
    if (rstart && rv->core)
        repl_replay_start(rv->core, rstart);
}

static int isr_short_locked(const struct rvol *rv);
static int may_answer_locked(const struct rvol *rv, uint64_t pos);

/* TSDB_REPLD_TEST=keepall is lifted while <dir>/keepoff exists (test_cluster addswitch: a log start pinned at 1 also
 * pins the class switches' replay floor, so the scenario lifts it once its learner's own ack holds the log) */
static int keep_off(void)
{
    char f[sizeof G.dir + 16];
    snprintf(f, sizeof f, "%s/keepoff", G.dir);
    return access(f, F_OK) == 0;
}
/* Updates peer[].was_down from the current record (rv->mu held). */
static void retain_note_states(struct rvol *rv)
{
    for (uint32_t i = 0; i < rv->rec.nrep && i < REPL_MAX_NODES; i++) {
        uint8_t st = rv->rec.rep[i].state;
        if (st == META_DOWN) {
            rv->peer[i].was_down = 1;
        } else if (st == META_OUT || st == META_DESTROYED) {
            rv->peer[i].was_down = 0;
        } else if (st == META_UP) {
            for (uint32_t j = 0; j < rv->rec.nisr && j < META_REPLICAS_MAX; j++)
                if (rv->rec.isr[j] == rv->rec.rep[i].node) {
                    rv->peer[i].was_down = 0;
                    break;
                }
        }
    }
}

/* Computes effective retention caps (capb, capms) for volume rv (R9 E29, PLAN D16; rv->mu held, temporarily released
 * only around the lock-free in-memory engine excess query or when waking another evicted volume). */
static void compute_retain_caps(struct rvol *rv, struct eng *db, uint64_t *capb_out, uint64_t *capms_out)
{
    uint64_t wms = retain_wall_ms();
    retain_note_states(rv);
    uint64_t normal_b = (uint64_t)rv->rec.repl_retain_mb << 20;
    uint64_t normal_ms = (uint64_t)rv->rec.repl_retain_s * 1000ull;
    uint64_t budget = retain_budget_bytes(rv->rec.repl_retain_down_gb);
    int was_down[REPL_MAX_NODES], heard[REPL_MAX_NODES];
    uint64_t acked[REPL_MAX_NODES];
    for (uint32_t i = 0; i < rv->rec.nrep && i < REPL_MAX_NODES; i++) {
        was_down[i] = rv->peer[i].was_down;
        heard[i] = rv->peer[i].heard;
        acked[i] = rv->peer[i].acked;
    }
    uint32_t down_ids[META_REPLICAS_MAX], ndown = 0;
    int is_writer = rv->mode == M_WRITER;
    int want = retain_vol_wants(&rv->rec, rv->self, was_down, acked, heard, is_writer, rv->log_start, wms,
                                G.mutant == RM_KEEPAFTEROUT, down_ids, &ndown);
    if (want && db && (budget > 0 || G.mutant == RM_DOWNNOCAP) && (normal_b || normal_ms)) {
        pthread_mutex_unlock(&rv->mu);
        uint64_t ex = 0;
        int got = 1;
        if (is_writer)
            got = eng_leader_keep_excess(db, normal_b, normal_ms, &ex) == 0;
        else
            ex = replica_keep_excess(db, normal_b, normal_ms);
        pthread_mutex_lock(&rv->mu);
        if (got)
            rv->ret_excess = ex;
        /* Re-read state under rv->mu in case repld_update ran while unlocked. */
        wms = retain_wall_ms();
        retain_note_states(rv);
        normal_b = (uint64_t)rv->rec.repl_retain_mb << 20;
        normal_ms = (uint64_t)rv->rec.repl_retain_s * 1000ull;
        budget = retain_budget_bytes(rv->rec.repl_retain_down_gb);
        is_writer = rv->mode == M_WRITER;
        for (uint32_t i = 0; i < rv->rec.nrep && i < REPL_MAX_NODES; i++) {
            was_down[i] = rv->peer[i].was_down;
            heard[i] = rv->peer[i].heard;
            acked[i] = rv->peer[i].acked;
        }
        want = retain_vol_wants(&rv->rec, rv->self, was_down, acked, heard, is_writer, rv->log_start, wms,
                                G.mutant == RM_KEEPAFTEROUT, down_ids, &ndown);
    }
    if (want && rv->ret_evicted_n > 0) {
        /* If a newly-DOWN/held peer joined that was not part of the previously evicted set, give this volume a fresh
         * chance within the server budget. */
        int fresh = 0;
        for (uint32_t i = 0; i < ndown && !fresh; i++) {
            int seen = 0;
            for (uint32_t j = 0; j < rv->ret_evicted_n; j++)
                if (rv->ret_evicted_ids[j] == down_ids[i])
                    seen = 1;
            if (!seen)
                fresh = 1;
        }
        if (fresh) {
            rv->ret_evicted_n = 0;
            retain_clear_evicted(rv->number);
        }
    }
    int evicted = 0;
    uint64_t rem = 0;
    /* Wake up to 16 newly-evicted peer volumes immediately; any further ones notice on their next 500 ms refresh. */
    uint32_t ev_vols[16], nev = 0;
    retain_report(rv->number, want ? rv->ret_excess : 0, budget, want, G.mutant == RM_DOWNNOCAP, &evicted, &rem,
                  ev_vols, &nev, 16);
    if (want && !evicted) {
        if (!rv->ret_active) {
            say("volume %" PRIu32 ": retaining WAL segments past repl_retain_s for DOWN/held member(s) (server budget "
                "%" PRIu64 " bytes; replay floor waits as today)", rv->number, budget);
            rv->ret_active = 1;
        }
    } else {
        if (rv->ret_active) {
            say("volume %" PRIu32 ": DOWN/held retention ended (%s); normal caps restored", rv->number,
                evicted ? "server budget exceeded" : "member no longer DOWN/held");
            rv->ret_active = 0;
        }
        if (want && evicted) {
            rv->ret_evicted_n = ndown;
            for (uint32_t i = 0; i < ndown; i++)
                rv->ret_evicted_ids[i] = down_ids[i];
        } else {
            rv->ret_evicted_n = 0;
        }
    }
    if (is_writer && (G.mutant == RM_NOCAP || G.keep_all)) {
        *capb_out = 0;
        *capms_out = 0;
    } else if (!normal_b && !normal_ms) {
        /* Both normal caps disabled (0, 0): never tighten retention for a DOWN/held member. */
        *capb_out = 0;
        *capms_out = 0;
    } else if (want && !evicted) {
        *capms_out = 0;
        if (G.mutant == RM_DOWNNOCAP) {
            *capb_out = is_writer ? 0 : UINT64_MAX;
        } else if (!normal_b) {
            /* Time cap was the only normal cap; bound by remaining server budget (>= 1 so a replica never sees 0,0). */
            *capb_out = rem ? rem : 1;
        } else {
            *capb_out = normal_b <= UINT64_MAX - rem ? normal_b + rem : UINT64_MAX;
        }
    } else {
        *capb_out = normal_b;
        *capms_out = normal_ms;
    }
    if (nev > 0) {
        uint32_t self_vol = rv->number;
        pthread_mutex_unlock(&rv->mu);
        for (uint32_t i = 0; i < nev; i++) {
            if (ev_vols[i] == self_vol)
                continue;
            struct rvol *other = vol_find(ev_vols[i]);
            if (other) {
                pthread_mutex_lock(&other->mu);
                other->ret_dirty = 1;
                pthread_cond_signal(&other->cv);
                pthread_mutex_unlock(&other->mu);
                vol_put(other);
            }
        }
        pthread_mutex_lock(&rv->mu);
    }
}

/* Periodic or state-change retention refresh on the volume's thread (rv->mu held). */
static void retain_refresh(struct rvol *rv)
{
    if (rv->failed || rv->stop || !rv->core || (rv->mode != M_WRITER && rv->mode != M_REPLICA))
        return;
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    if (!db)
        return;
    uint64_t capb = 0, capms = 0;
    compute_retain_caps(rv, db, &capb, &capms);
    if (rv->failed || rv->stop || !rv->core) {
        pthread_mutex_unlock(&rv->mu);
        tsdb_cvol_unref(&db);
        pthread_mutex_lock(&rv->mu);
        return;
    }
    int changed = !rv->ret_caps_set || capb != rv->ret_last_capb || capms != rv->ret_last_capms;
    if (!changed || !rv->st.floor) {
        pthread_mutex_unlock(&rv->mu);
        tsdb_cvol_unref(&db);
        pthread_mutex_lock(&rv->mu);
        return;
    }
    rv->ret_last_capb = capb;
    rv->ret_last_capms = capms;
    rv->ret_caps_set = 1;
    uint64_t floor = floor_told(rv, rv->st.floor);
    int mode = rv->mode;
    uint64_t keep = floor;
    if (mode == M_WRITER) {
        for (int i = 0; i < (int)rv->rec.nrep; i++)
            if (i != rv->self && rv->peer[i].acked < keep && G.mutant != RM_KEEPIGNORESPEERS)
                keep = rv->peer[i].acked;
        if (G.keep_all && !keep_off())
            keep = 0;
    }
    pthread_mutex_unlock(&rv->mu);
    if (mode == M_WRITER) {
        eng_leader_keep_cap(db, capb, capms);
        eng_leader_keep_floor(db, keep, floor);
    } else {
        replica_keep_cap(db, capb, capms);
        if (G.mutant != RM_FLOORNOTTOLD)
            (void)replica_floor_saved(db, floor);
    }
    tsdb_cvol_unref(&db);
    pthread_mutex_lock(&rv->mu);
    if (!rv->failed && !rv->stop && G.mutant != RM_NOLOGSTARTCHECK)
        log_start_check(rv);
}

#ifdef TSDB_TEST_HOOKS
/* TSDB_REPLD_TEST=applyhold: <dir>/applyhold (every volume) or <dir>/applyhold.<N> (volume N) exists */
static int apply_held(const struct rvol *rv)
{
    if (!G.apply_hold)
        return 0;
    char f[sizeof G.dir + 24], fv[sizeof G.dir + 40];
    snprintf(f, sizeof f, "%s/applyhold", G.dir);
    snprintf(fv, sizeof fv, "%s/applyhold.%" PRIu32, G.dir, rv->number);
    return access(f, F_OK) == 0 || (G.apply_hold == 1 && access(fv, F_OK) == 0); /* 2: the mutant without the .N form */
}
#endif

static void exec(struct rvol *rv, struct repl_action *a)
{
    struct eng *db = NULL;
    int rc = 0;
    switch (a->type) {
    case REPL_A_WRITE:
        if (a->src == REPL_SRC_CLIENT)
            break; /* the writer's own record: the engine wrote it */
        db = tsdb_cvol_ref(G.t, rv->number);
        if (!db) {
            vol_fail(rv, "the engine went away under a write");
            break;
        }
        if (a->src == REPL_SRC_EPOCH) {
            char owner[32];
            uint64_t pos = 0;
            snprintf(owner, sizeof owner, "node %" PRIu32, G.self);
            pthread_mutex_unlock(&rv->mu);
            crash_point(CP_PROMOTE_BEFORE_EPOCH);
            rc = replica_epoch_begin(db, a->rec.epoch, owner, &pos);
            pthread_mutex_lock(&rv->mu);
            if (rc == 0 && pos != a->rec.pos)
                rc = TSDB_ERR_CORRUPT;
            if (rc == 0) {
                rv->mode = M_PROMOTING;
                rv->fetch_wait_until = 0;
                rv->epoch_pos = pos;
                if (G.mutant != RM_ACKSTALEPEER)
                    peer_epoch_reset(rv);
                rc = hist_note(rv, a->rec.epoch, pos);
                if (rc == 0)
                    rc = idx_push(rv, pos, pos);
            }
        } else {
            /* Valid REPL_SRC_MSG writes are batched by drain_msgs() -> exec_write_batch(); anything else is invalid. */
            rc = TSDB_ERR_INVALID;
        }
        if (rc != 0) {
            char why[96];
            snprintf(why, sizeof why, "a write of the log failed: %s", tsdb_strerror(rc));
            vol_fail(rv, why);
        }
        break;
    case REPL_A_SYNC:
        if (rv->mode == M_WRITER) {
            db = tsdb_cvol_ref(G.t, rv->number);
            /* syncbyhook (tests): the end op_synced handed over, never a fresh read of the engine, so that a SYNC
             * issued behind an op_synced that went past it is answered only by this comparison (writersync) */
            uint64_t d = G.sync_by_hook ? rv->synced_rep : db ? eng_wal_durable_fno(db) : 0;
            int fresh = d > rv->synced_rep;
            if (fresh)
                rv->synced_rep = d;
            /* Compared with the core's durable end, never with synced_rep: op_synced may have handed the core a
             * larger end while an earlier SYNC was in flight, which the core caps at that SYNC's end (and issues this
             * one); were the end compared with synced_rep here, this SYNC would never be answered, and with no
             * further write to sync the commit point would stay below a durable WAL for good (backpressure hung so) */
            uint64_t have = repl_durable_end(rv->core);
            if (G.no_clock && !fresh && d > have && !rv->sync_said) {
                say("test: volume %" PRIu32 ": a SYNC finds the WAL durable to %" PRIu64 ", past the core's %" PRIu64
                    " (an engine sync went past the SYNC in flight)", rv->number, d, have);
                rv->sync_said = 1;
            }
            if (G.mutant == RM_SYNCBYREP ? fresh : d > have)
                repl_synced(rv->core, d);
        } else {
            rv->sync_wanted = 1;
        }
        break;
    case REPL_A_TRUNCATE:
        db = tsdb_cvol_ref(G.t, rv->number);
        pthread_mutex_unlock(&rv->mu);
        rc = db ? replica_cut(db, a->pos) : TSDB_ERR_UNAVAILABLE;
        pthread_mutex_lock(&rv->mu);
        if (rc != 0) {
            vol_fail(rv, "a cut of the log failed");
            break;
        }
        if (a->pos < rv->idx_end)
            rtr_note_cut();
        rv->fetch_wait_until = 0;
        idx_cut(rv, a->pos);
        hist_cut(rv, a->pos);
        break;
    case REPL_A_SAVE: {
        db = tsdb_cvol_ref(G.t, rv->number);
        uint64_t save_floor = a->floor;
        if (db && ecunsettle_mut() != ECUNSETTLE_MUT_NOFLOORCLAMP) {
            uint64_t uhold = eng_unsettle_hold_pos(db);
            if (uhold > 0 && save_floor >= uhold) {
                /* R10 (r10-unsettle): clamp REPL.floor below an in-flight or INDETERMINATE leader MK_UNSETTLE until
                 * its local swap is durable on disk (or the engine closes/reopens on depose), regardless of rv->mode,
                 * so a crash, eng_fail or depose always replays MK_UNSETTLE on reopen. */
                save_floor = uhold - 1;
                if (save_floor < rv->st.floor)
                    save_floor = rv->st.floor;
                rv->floor_clamped = 1;
            } else {
                rv->floor_clamped = 0;
            }
        }
        rc = G.mutant == RM_FLOORNOTSAVED || (G.mutant == RM_FENCENOSYNC && a->fence > rv->st.fence)
                 ? 0
                 : save_repl(rv, a->fence, a->led, save_floor);
        if (rc != 0) {
            vol_fail(rv, "the REPL file could not be saved");
            break;
        }
        if (!db)
            break;
        if (rv->mode == M_WRITER) {
            uint64_t floor = floor_told(rv, save_floor), keep = floor;
            for (int i = 0; i < (int)rv->rec.nrep; i++)
                if (i != rv->self && rv->peer[i].acked < keep && G.mutant != RM_KEEPIGNORESPEERS)
                    keep = rv->peer[i].acked; /* a peer never heard from holds everything */
            if (G.keep_all && !keep_off()) /* until r4-xferinst: a learner added or reset later must find position 1 */
                keep = 0;
            /* the caps (design-cluster.md 8.3, R9 E29): past them a lagging peer's segments go, up to the floor, and
             * the core tells that peer to install a snapshot once the log start passed what it needs */
            uint64_t capb = 0, capms = 0;
            compute_retain_caps(rv, db, &capb, &capms);
            rv->ret_last_capb = capb;
            rv->ret_last_capms = capms;
            rv->ret_caps_set = 1;
            uint64_t idle_seal = G.mutant == RM_NOSEAL || G.no_clock ? 0 : rv->rec.idle_seal_ms;
            pthread_mutex_unlock(&rv->mu);
            eng_leader_keep_cap(db, capb, capms);
            eng_leader_clock(db, G.no_clock ? 0 : NOW_EVERY_MS, idle_seal);
            eng_leader_keep_floor(db, keep, floor);
            pthread_mutex_lock(&rv->mu);
        } else if (save_floor) {
            uint64_t capb = 0, capms = 0;
            compute_retain_caps(rv, db, &capb, &capms);
            rv->ret_last_capb = capb;
            rv->ret_last_capms = capms;
            rv->ret_caps_set = 1;
            uint64_t floor = floor_told(rv, save_floor);
            pthread_mutex_unlock(&rv->mu);
            replica_keep_cap(db, capb, capms); /* the settings may have changed since the open */
            rc = G.mutant == RM_FLOORNOTTOLD ? 0 : replica_floor_saved(db, floor);
            pthread_mutex_lock(&rv->mu);
        }
        if (G.mutant != RM_NOLOGSTARTCHECK) /* planted: the core never hears that the log start moved */
            log_start_check(rv);
        { /* the replay start (D17): the first position an open of this member may replay, past the kept segments; the
           * core sends it in its ACKs (a leader uses its own), and the leader's replay floor rises with it */
            pthread_mutex_unlock(&rv->mu);
            uint64_t rs = replica_replay_start(db);
            pthread_mutex_lock(&rv->mu); /* rv->core again: only this thread swaps it (demote, promote) */
            if (rs)
                repl_replay_start(rv->core, rs);
        }
        break;
    }
    case REPL_A_SEND:
        if (a->msg.type == REPL_M_APPEND && a->msg.to >= 0 && a->msg.to < (int)rv->rec.nrep) {
            struct rpeer *p = &rv->peer[a->msg.to];
            if (a->upto > p->want)
                p->want = a->upto;
            if (__atomic_load_n(&G.stale_sent, __ATOMIC_RELAXED) == 1 && rv->mode == M_WRITER && p->acked > 0 &&
                rv->log_start > 1) {
                /* the fault: the cursor of a peer that has acknowledged records goes back below the log's start (only
                 * once that start is above 1: before, a cursor of 0 is no fault). Only a peer whose ACK came after the
                 * file appeared: the `acked` of a replica that has just restarted is its previous run's, above the log
                 * its reopen kept, and the leader then rebuilds it by a snapshot, which brought it back to the ISR with
                 * no cursor moving up (nocursorup survived 1 in 8 runs side by side). G is shared by the threads of
                 * every replicated volume: the time is set once and the fault fires once, both by compare-and-swap */
                char f[sizeof G.dir + 16];
                snprintf(f, sizeof f, "%s/stalesent", G.dir);
                uint64_t seen = __atomic_load_n(&G.stale_seen_ms, __ATOMIC_RELAXED);
                if (!seen && access(f, F_OK) == 0) {
                    uint64_t now = now_ms();
                    seen = __atomic_compare_exchange_n(&G.stale_seen_ms, &seen, now, 0, __ATOMIC_RELAXED,
                                                       __ATOMIC_RELAXED)
                               ? now
                               : seen;
                }
                int one = 1;
                if (seen && p->acked_ms > seen &&
                    __atomic_compare_exchange_n(&G.stale_sent, &one, 2, 0, __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {
                    p->sent = 0;
                    say("volume %" PRIu32 ": test fault: the cursor of peer %d (node %" PRIu32 ") set back to 0 (it "
                        "acknowledged %" PRIu64 ", the log starts at %" PRIu64 ")",
                        rv->number, a->msg.to, rv->rec.rep[a->msg.to].node, p->acked, rv->log_start);
                }
            }
            /* The peer has what it acknowledged, and the core still counts on it (it has not asked to go back below
             * it): the cursor moves up to it. A resync that moved the cursor back while records were in flight (they
             * arrived after RESEND_MS) would otherwise leave it below what the peer holds for good, and once the
             * leader's log no longer starts there (the commit point let it drop those segments) the catch-up finds
             * nothing to read and the peer is never sent another record. */
            uint64_t now = now_ms();
            if (p->acked > p->sent && a->msg.prev_pos >= p->acked && G.mutant != RM_NOCURSORUP) {
                p->sent = p->acked;
                ahead_mark(p, now);
            }
            /* sent past what it has, its end standing still for LOST_MS: what went out since did not arrive, however
             * recently the fast path sent more (it refuses each for the gap). Far above a live peer's ack latency, so a
             * slow peer is not sent its backlog twice */
            int lost = p->ahead_ms && now - p->ahead_ms >= LOST_MS && now - p->wrote_ms >= LOST_MS &&
                       G.mutant != RM_FASTRIDE;
            int quiet = now - p->sent_ms >= RESEND_MS && !steady_send();
            if (a->msg.prev_pos < p->sent && (quiet || lost || !p->heard)) {
                p->sent = a->msg.prev_pos ? rec_start(rv, a->msg.prev_pos + 1) - 1 : 0;
                if (p->sent > a->msg.prev_pos)
                    p->sent = a->msg.prev_pos;
                ahead_mark(p, now);
            }
            if (a->upto <= a->msg.prev_pos) {
                /* a heartbeat: the commit point, after what the peer has been sent */
                struct repl_msg m = a->msg;
                if (m.prev_pos > p->sent && G.mutant != RM_HBNOCLAMP)
                    m.prev_pos = p->sent;
                m.prev_epoch = epoch_at(rv, m.prev_pos);
                send_msg(rv, &m);
            }
        } else if (a->msg.to == REPL_META) {
            meta_msg(rv, &a->msg);
        } else {
            if (a->msg.type == REPL_M_ACK) {
                if (G.slow_ack && rv->mode == M_REPLICA)
                    slow_ack(rv, &a->msg);
                a->msg.full = vol_local_full(rv->number);
                a->msg.damaged = damaged_want_leave_locked(rv);
            }
            send_msg(rv, &a->msg);
        }
        break;
    case REPL_A_APPLY:
        db = tsdb_cvol_ref(G.t, rv->number);
        if (!db)
            break;
        if (rv->mode == M_WRITER) {
            if (!may_answer_locked(rv, a->pos) && G.mutant != RM_ACKBELOWMINISR) {
                if (a->pos > rv->held_commit)
                    rv->held_commit = a->pos; /* handed over by isr_meta once an ISR of min_isr members has it */
                if (G.mutant != RM_SNAPNOHELD)
                    eng_leader_commit_held(db, a->pos); /* the engine and its snapshots go on; the answers wait */
                break;
            }
            crash_point(CP_ACKED_BEFORE_OK); /* the replicas acknowledged; no client has its answer yet */
            eng_leader_commit(db, a->pos);
            {
                uint64_t af = repl_applied_floor(rv->core);
                uint64_t uhold = eng_unsettle_hold_pos(db);
                if (uhold > 0 && af >= uhold)
                    af = uhold - 1;
                eng_leader_applied_floor(db, af);
            }
            break;
        }
#ifdef TSDB_TEST_HOOKS
        if (apply_held(rv)) { /* test hook: received and acknowledged, not applied: the position is kept and vol_main
                               * applies it once the file is gone (so the volume's inbox and ACKs go on meanwhile) */
            if (a->pos > rv->hold_pos)
                rv->hold_pos = a->pos;
            break;
        }
#endif
        pthread_mutex_unlock(&rv->mu);
        rc = replica_apply(db, a->pos);
        pthread_mutex_lock(&rv->mu);
        if (rc == TSDB_ERR_STOPPED && rv->stop)
            break; /* clean stop interrupted apply before a->pos: leave drain_msgs without vol_fail, SEND or promote */
        if (rc != 0) {
            vol_fail(rv, "an apply failed");
            break;
        }
        if (rv->mode == M_PROMOTING && a->pos >= rv->epoch_pos) {
            tsdb_cvol_unref(&db);
            pthread_mutex_unlock(&rv->mu);
            if (G.promote_slow) /* a fault for tests: a reopen of seconds (a large volume, a loaded host) */
                nanosleep(&(struct timespec){5, 0}, NULL);
            if (G.promote_hold && test_file("promotehold")) {
                say("test: volume %" PRIu32 ": the first record of epoch %" PRIu64 " is applied, the reopen as its writer "
                    "held (promotehold)", rv->number, rv->epoch);
                for (uint64_t h0 = now_ms(); test_file("promotehold") && now_ms() - h0 < 60000;)
                    nanosleep(&(struct timespec){0, 10 * 1000000L}, NULL);
            }
            if (G.mutant != RM_PROMOTEFAILEDWRITER) {
                pthread_mutex_lock(&rv->mu);
                int abort_swap = rv->failed || rv->stop;
                pthread_mutex_unlock(&rv->mu);
                if (abort_swap) {
                    pthread_mutex_lock(&rv->mu);
                    break;
                }
            }
            uint64_t t_promote = now_ms();
            rc = tsdb_cvol_replace(G.t, rv->number, promote_fn, rv, CVOL_WRITER);
            t_promote = now_ms() - t_promote; /* D6: the promotion is a reopen; its time is in the log line */
            if (G.promote_wait) /* a fault for tests: writes reach the new writer before its mode is M_WRITER */
                nanosleep(&(struct timespec){1, 0}, NULL);
            pthread_mutex_lock(&rv->mu);
            if (rc != 0) {
                vol_fail(rv, "the promotion to the writer failed");
                /* If repld_disk_down/repld_engine_failed ran while the slot was empty during tsdb_cvol_replace,
                 * its quiesce missed the re-listed old engine and vol_fail() returned early: quiesce again. */
                uint32_t vnum = rv->number;
                pthread_mutex_unlock(&rv->mu);
                if (G.mutant != RM_NOQUIESCE)
                    tsdb_volume_quiesce(G.t, vnum);
                pthread_mutex_lock(&rv->mu);
                break;
            }
            if ((rv->failed || rv->stop) && G.mutant != RM_PROMOTEFAILEDWRITER) {
                /* Failed or stopped while rv->mu was dropped for the engine swap (CR-D-25): depose and quiesce the
                 * newly installed writer so background settles/writes never hang on a dead commit point. */
                db = tsdb_cvol_ref(G.t, rv->number);
                if (db && G.mutant != RM_NODEPOSE)
                    eng_leader_depose(db);
                tsdb_cvol_unref(&db);
                if (rv->failed) {
                    uint32_t vnum = rv->number;
                    pthread_mutex_unlock(&rv->mu);
                    if (G.mutant != RM_NOQUIESCE)
                        tsdb_volume_quiesce(G.t, vnum);
                    pthread_mutex_lock(&rv->mu);
                    say("volume %" PRIu32 ": failed during promotion to epoch %" PRIu64 ": writer deposed", rv->number,
                        rv->epoch);
                }
                break;
            }
            rv->mode = M_WRITER;
            rv->ret_caps_set = 0; /* brand-new writer engine needs retain caps and saved floor (lead_saved) pushed */
            rv->led_beat_ns = 0; /* no heartbeat has said so yet: no read is answered before one was given a lease */
            cluster_beat_now();
            rv->synced_rep = a->pos;
            rv->held_commit = 0;
            say("volume %" PRIu32 ": leads epoch %" PRIu64 " from position %" PRIu64
                " (reopened as the writer in %" PRIu64 " ms)", rv->number, rv->epoch, rv->epoch_pos, t_promote);
            /* the clock from the start (design-cluster.md 5.4), not from the first SAVE as a writer, which waits for
             * applied records: an idle new leader sent no NOW markers at all. buf_lock is above rv->mu. */
            if (G.mutant != RM_LATECLOCK && (db = tsdb_cvol_ref(G.t, rv->number))) {
                uint64_t idle_seal = G.mutant == RM_NOSEAL || G.no_clock ? 0 : rv->rec.idle_seal_ms;
                pthread_mutex_unlock(&rv->mu);
                eng_leader_clock(db, G.no_clock ? 0 : NOW_EVERY_MS, idle_seal);
                pthread_mutex_lock(&rv->mu);
            }
        }
        break;
    case REPL_A_REPLY:
        if (a->status == REPL_MOVED && (db = tsdb_cvol_ref(G.t, rv->number)) && rv->mode == M_WRITER)
            eng_leader_depose(db);
        break;
    case REPL_A_FAIL:
        vol_fail(rv, a->reason ? a->reason : "the core failed");
        break;
    case REPL_A_SNAPSHOT: /* the core repeats the notice until the replica catches up */
        if (rv->mode == M_REPLICA && !self_in_isr_locked(rv) && vol_local_full(rv->number)) {
            if (!rv->full_pause_said) {
                say("volume %" PRIu32 ": non-ISR replica is FULL (fill %" PRIu8 "%% >= %" PRIu32
                    "%%): pausing catch-up", rv->number, vol_local_fill_pct(rv->number), rv->rec.young_high_pct);
                rv->full_pause_said = 1;
            }
            break;
        }
        rsnap_need(rv, (int)a->pos);
        break;
    }
    tsdb_cvol_unref(&db);
}

/* Appends a contiguous run of REPL_A_WRITE (REPL_SRC_MSG) records i0 .. i0 + cnt - 1 from rv->cur in one
 * replica_append() call. When cur_verified is set, msg_refused() already validated every record in rv->cur with
 * wal_record() against (seq, off) and compared its header with its descriptor, so redundant xxh64 passes are skipped. */
static void exec_write_batch(struct rvol *rv, uint32_t i0, const struct repl_rec *brecs, uint32_t cnt, int cur_verified)
{
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    if (!db) {
        vol_fail(rv, "the engine went away under a write");
        return;
    }
    if (cur_verified) {
        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t i = i0 + k;
            if (rv->cur.m.rec[i].pos != brecs[k].pos || rv->cur.m.rec[i].n != brecs[k].n) {
                vol_fail(rv, "a record's header does not match its descriptor");
                tsdb_cvol_unref(&db);
                return;
            }
        }
    } else {
        for (uint32_t k = 0; k < cnt; k++) {
            uint32_t i = i0 + k;
            wal_rec wr;
            /* the core's position is the descriptor's; the engine's is the record's own header: they must agree */
            if (wal_record(rv->cur.bytes + rv->coff[i], rv->cur.lens[i], rv->cur.seq, rv->cur.off + rv->coff[i],
                           &wr) != rv->cur.lens[i] ||
                wr.fno != brecs[k].pos || wr.span != brecs[k].n) {
                vol_fail(rv, "a record's header does not match its descriptor");
                tsdb_cvol_unref(&db);
                return;
            }
        }
    }
    uint64_t boff = rv->coff[i0];
    size_t blen = (size_t)(rv->coff[i0 + cnt - 1] + rv->cur.lens[i0 + cnt - 1] - boff);
    uint64_t seq = rv->cur.seq, seg_off = rv->cur.off + boff;
    const uint8_t *bytes = rv->cur.bytes + boff;
    pthread_mutex_unlock(&rv->mu);
    int rc = cur_verified ? replica_append_verified(db, seq, seg_off, bytes, blen)
                          : replica_append(db, seq, seg_off, bytes, blen);
    pthread_mutex_lock(&rv->mu);
    if (rc == 0) {
        rv->fetch_wait_until = 0;
        for (uint32_t k = 0; k < cnt && rc == 0; k++) {
            rc = hist_note(rv, brecs[k].epoch, brecs[k].pos);
            if (rc == 0)
                rc = idx_push(rv, brecs[k].pos, brecs[k].pos + brecs[k].n - 1);
        }
    }
    if (rc != 0) {
        char why[96];
        snprintf(why, sizeof why, "a write of the log failed: %s", tsdb_strerror(rc));
        vol_fail(rv, why);
    }
    tsdb_cvol_unref(&db);
}

static void drain_msgs(struct rvol *rv, int cur_verified)
{
    struct repl_action a, next;
    int have = 0;
    while (!rv->failed && !rv->stop && rv->core) {
        if (have) {
            a = next;
            have = 0;
        } else if (!repl_next_action(rv->core, &a)) {
            break;
        }
        if (a.type == REPL_A_WRITE && a.src == REPL_SRC_MSG && a.idx < rv->cur.m.nrec) {
            uint32_t i0 = a.idx, cnt = 1, cap = SEND_STACK_RECS;
            struct repl_rec sbrecs[SEND_STACK_RECS];
            struct repl_rec *brecs = sbrecs;
            brecs[0] = a.rec;
            while (repl_next_action(rv->core, &next)) {
                if (next.type == REPL_A_WRITE && next.src == REPL_SRC_MSG && next.idx == i0 + cnt &&
                    next.idx < rv->cur.m.nrec) {
                    if (cnt == cap) {
                        uint32_t nc = cap * 2;
                        struct repl_rec *nr =
                            brecs == sbrecs ? malloc(nc * sizeof *nr) : realloc(brecs, nc * sizeof *nr);
                        if (!nr) {
                            have = 1; /* flush what we collected so far, then process next */
                            break;
                        }
                        if (brecs == sbrecs)
                            memcpy(nr, sbrecs, cnt * sizeof *nr);
                        brecs = nr;
                        cap = nc;
                    }
                    brecs[cnt++] = next.rec;
                } else {
                    have = 1;
                    break;
                }
            }
            exec_write_batch(rv, i0, brecs, cnt, cur_verified);
            if (brecs != sbrecs)
                free(brecs);
            if (rv->core)
                rv->epoch = repl_epoch(rv->core);
            continue;
        }
        exec(rv, &a);
        if (rv->core)
            rv->epoch = repl_epoch(rv->core);
    }
}

void drain(struct rvol *rv)
{
    drain_msgs(rv, 0);
}

/* ------------------------------------------------------------------ events */

/* The ISR is below min_isr (rv->mu held): the record's view, which the core gets next (META), so a write the core
 * still admitted under the larger ISR is held, never acknowledged, while the record says too few */
static int isr_short_locked(const struct rvol *rv)
{
    return G.mutant != RM_NOMINISR && rv->rec.min_isr > 1 && rv->rec.nisr < rv->rec.min_isr;
}

/* Whether the writer may answer its clients up to position `pos`, which the core has committed (rv->mu held): with a
 * min_isr, only while the record says that this member leads, at the core's epoch, with enough members in the ISR, and
 * every one of them has `pos`.
 *
 * The record's leader and epoch: the ISR of a record that names another leader, or a later epoch, says who holds THAT
 * leader's log. A leader that was cut off and replaced (`volume force-leader`) found two members in it, took them for
 * its own ISR grown back, and answered OK a write that neither of them had (Specular's D-6). A replaced leader's
 * waiters are told INDETERMINATE when it is deposed; one that leads the later epoch itself answers after the META that
 * tells the core (isr_meta).
 *
 * What the members have: an ISR that this leader made grow has every committed position (the core adds a member only
 * at the commit point), but `volume force-leader` also adds one, in a record of the OLD epoch that still names the old
 * leader, just before the promotion. That member may lack what was committed by a smaller ISR, and it is the next
 * leader: the write answered on the strength of its name was thrown away by the promotion (Specular's D-33,
 * test_cluster forcedown). Every member, not min_isr of them: any one of the ISR may lead next. */
static int may_answer_locked(const struct rvol *rv, uint64_t pos)
{
    if (isr_short_locked(rv))
        return 0;
    if (rv->rec.min_isr <= 1 || G.mutant == RM_NOMINISR || G.mutant == RM_HELDANYLEADER)
        return 1; /* one copy is enough: whatever the core commits was promised no more */
    if (!rv->core || !repl_is_leader(rv->core) || rv->rec.epoch != repl_epoch(rv->core))
        return 0;
    for (uint32_t i = 0; pos && i < rv->rec.nisr && G.mutant != RM_HELDANYMEMBER; i++) {
        int k = node_index(rv, rv->rec.isr[i]); /* rv->rec is of the core's replica set: a newer one waits in rset.c */
        if (k < 0 || repl_peer_match(rv->core, k) < pos)
            return 0;
    }
    return 1;
}

/* rv->rec = *r (rv->mu held, or the volume not yet listed), with G.nshort kept: the write path's check of min_isr
 * (repld_isr_short, every write request) takes no lock while no volume is short (r3d-isr review M3) */
void rec_set(struct rvol *rv, const struct cluster_vol_rec *r)
{
    rv->rec = *r;
    int s = isr_short_locked(rv);
    if (s != rv->rec_short) {
        rv->rec_short = s;
        __atomic_add_fetch(&G.nshort, s ? 1 : -1, __ATOMIC_RELEASE);
    }
    full_sync_locked(rv);
}

/* The record's min_isr as the core takes it (rv->mu held) */
static int rec_min_isr(const struct rvol *rv)
{
    return rv->rec.min_isr && G.mutant != RM_NOMINISR ? (int)rv->rec.min_isr : 1; /* planted nominisr: never checked */
}

/* The core has been given the driver's record: its IN_META is not still in the inbox */
static int core_has_rec(const struct rvol *rv)
{
    return rv->core_epoch == rv->rec.epoch && rv->core_isr_version == rv->rec.isr_version && rv->core &&
           (repl_min_isr(rv->core) == rec_min_isr(rv) || G.mutant == RM_MINISRKEPT);
}

/* After a META on the writer, and in every round of vol_main while a commit point is held (rv->mu held): says when the
 * ISR fell below min_isr and when it is back, and hands the held commit point to the engine once every member of an ISR
 * of min_isr members has it, which lets the answers go. That is so at the META, for an ISR that this leader made grow;
 * a member that force-leader added has it only later, if this leader stays: then its ACK comes and no META. The rounds
 * wait for the META of a new record (core_has_rec): until then the core refuses writes, and a client that has just been
 * told OK would be refused its next one (test_cluster minisr, mutant heldearly). */
static void isr_meta(struct rvol *rv)
{
    if (rv->mode != M_WRITER || rv->failed)
        return;
    if (!isr_short_locked(rv) && !may_answer_locked(rv, rv->held_commit))
        return; /* another leader's ISR, or a member without the held writes: nothing is said, and they stay held */
    if (isr_short_locked(rv)) {
        if (!rv->short_said)
            say("volume %" PRIu32 ": an ISR of %" PRIu32 " members, below min_isr %" PRIu32
                ": writes are refused until it grows", rv->number, rv->rec.nisr, rv->rec.min_isr);
        rv->short_said = 1;
        return;
    }
    if (rv->short_said)
        say("volume %" PRIu32 ": the ISR is back at %" PRIu32 " members (min_isr %" PRIu32 "): writes are taken",
            rv->number, rv->rec.nisr, rv->rec.min_isr);
    rv->short_said = 0;
    if (rv->held_commit) {
        struct eng *db = tsdb_cvol_ref(G.t, rv->number);
        if (db) {
            crash_point(CP_ACKED_BEFORE_OK); /* as in APPLY (r3d-isr review L1): the held commit reaches the writer */
            eng_leader_commit(db, rv->held_commit);
        }
        tsdb_cvol_unref(&db);
        rv->held_commit = 0;
    }
}

static struct repl_vmeta vmeta_of(const struct rvol *rv)
{
    struct repl_vmeta m = {.epoch = rv->rec.epoch, .isr_version = rv->rec.isr_version, .leader = -1};
    m.leader = node_index(rv, rv->rec.leader);
    for (uint32_t i = 0; i < rv->rec.nisr; i++) {
        int k = node_index(rv, rv->rec.isr[i]);
        if (k >= 0) {
            m.isr |= 1u << k;
            m.rid[k] = rv->rec.rep[k].rid;
            /* without it the core's unanswered_ticks never fires and a dead old leader holds a new leader's commit
             * point (its EPOCH marker first) for isr_lag_ms (test_cluster failover with isr_lag_ms 10000) */
            if (rv->rec.rep[k].unanswered)
                m.unanswered |= 1u << k;
        }
    }
    return m;
}

static void handle(struct rvol *rv, struct item *it)
{
    if (it->kind == IN_WAKE) {
        rv->fetch_wait_until = 0;
        if (rv->mode == M_REPLICA)
            rv->sync_wanted = 1;
        return;
    }
    if (it->kind == IN_FENCE) { /* design-cluster.md 6.2 step 1: the core saves it (SAVE) before it replies */
        uint64_t fence;
        if (it->n != sizeof fence)
            return;
        memcpy(&fence, it->data, sizeof fence);
        struct repl_msg m = {.type = REPL_M_FENCE, .from = REPL_META, .to = rv->self, .epoch = fence, .leader = -1};
        rset_stamp(rv, &m);
        rv->fence_from = it->node;
        repl_recv(rv->core, &m);
        drain(rv);
        return;
    }
    if (it->kind == IN_META) {
        rv->fetch_wait_until = 0;
        int applied = rset_apply(rv); /* a set change first: the META below is in the core's set version (src/repl.h) */
        struct repl_msg m = {.type = REPL_M_META, .from = REPL_META, .to = rv->self, .leader = -1};
        m.meta = vmeta_of(rv);
        m.epoch = m.meta.epoch;
        rset_stamp(rv, &m);
        rv->core_epoch = m.meta.epoch;
        rv->core_isr_version = m.meta.isr_version;
        /* A conversion changes min_isr alone: no new ISR version, so the core would pass the record over. It kept the
         * min_isr the volume was opened with, and a volume converted from three copies to two (min_isr 3 to 2) refused
         * every write until its servers were restarted (Specular's D-29, test_cluster minisrconv). Higher before the
         * record, lower after it (src/repl.h). */
        int min = G.mutant == RM_MINISRKEPT ? repl_min_isr(rv->core) : rec_min_isr(rv);
        if (min > repl_min_isr(rv->core))
            repl_set_min_isr(rv->core, min);
        repl_recv(rv->core, &m);
        if (min < repl_min_isr(rv->core))
            repl_set_min_isr(rv->core, min);
        drain(rv);
        isr_meta(rv);
        /* the damaged mask follows the new ISR at once: one join below min_isr must not leave nojoin open to a
         * second damaged follower at the next tick's isr_check */
        damaged_leader_sync_locked(rv);
        drain(rv);
        if (applied == 2) {
            pthread_mutex_unlock(&rv->mu);
            repld_prune_links();
            pthread_mutex_lock(&rv->mu);
        }
        return;
    }
    if (it->kind == IN_SNAP) {
        rsnap_in(rv, it->node, it->data, it->n);
        return;
    }
    if (it->kind == IN_CMD) { /* a VOLCMD of the Raft leader (cluster.h struct cluster_volcmd) */
        struct cluster_volcmd c;
        if (it->n != sizeof c)
            return;
        memcpy(&c, it->data, sizeof c);
        if (c.kind == CL_VOLCMD_DROP_MEMBER)
            rset_cmd(rv, &c, it->node);
        else if (c.kind == CL_VOLCMD_TRANSFER || c.kind == CL_VOLCMD_CANCEL)
            rtr_cmd(rv, &c, it->node);
        else if (c.kind == CL_VOLCMD_CONV_WORK)
            /* No sender check needed: conv_req_still_valid verifies (volume, epoch, phase, target_sv) against the
             * local replicated metadata copy before any work executes. */
            chunkpeer_conv_cmd(&c);
        else if (c.kind == CL_VOLCMD_BACKUP) {
            /* P3 (E42, §14.3): non-blocking handoff to cvol's background backup worker (`rv->mu` is already held by
             * vol_main across handle()). */
            int mode = rv->mode, failed = rv->failed;
            const bool bk_fresh = (c.arg & CL_VOLCMD_BACKUP_FRESH) != 0;
            c.arg &= ~CL_VOLCMD_BACKUP_FRESH;
            if (bk_fresh) /* before any answer from the cache below: that answer is the stale one this bit is about */
                cvol_backup_forget_recent(rv->number, c.arg);
            uint64_t epoch = rv->epoch;
            if (mode == M_PROMOTING)
                return; /* Raft leader will retry once promotion completes */
            if (c.epoch != 0 && c.epoch != epoch) {
                (void)cvol_backup_check_replay(rv->number, c.arg);
                return; /* stale or future epoch whose IN_META has not arrived yet */
            }
            if (mode != M_WRITER || failed) {
                if (!cvol_backup_check_replay(rv->number, c.arg) && failed) {
                    struct cluster_vmsg vm;
                    memset(&vm, 0, sizeof vm);
                    vm.kind = CL_VMSG_BACKUP_RESULT;
                    vm.volume = rv->number;
                    vm.epoch = c.arg;
                    vm.start = (uint64_t)(int64_t)TSDB_ERR_IO;
                    vm.to = 0;
                    cluster_vol_msg(&vm);
                }
                return;
            }
            char vdir[sizeof rv->dir];
            uint8_t cluster_uuid[16];
            struct snap_epoch *hist = NULL;
            size_t nhist = 0;
            snprintf(vdir, sizeof vdir, "%s", rv->dir);
            memcpy(cluster_uuid, rv->rec.cluster, 16);
            if (rv->nhist > 0) {
                hist = calloc(rv->nhist, sizeof *hist);
                if (hist) {
                    for (uint32_t hi = 0; hi < rv->nhist; hi++) {
                        hist[hi].epoch = rv->hist[hi].epoch;
                        hist[hi].first = rv->hist[hi].start;
                    }
                    nhist = rv->nhist;
                }
            }
            cvol_backup_start(rv->number, c.arg, c.dir, vdir, cluster_uuid, epoch, hist, nhist);
        }
        return;
    }
    int from = node_index(rv, it->node);
    if (from < 0 || from == rv->self)
        return;
    if (it->kind == IN_FETCH) {
        char name[RW_NAME_MAX + 1];
        uint32_t vol;
        uint64_t mpos;
        int frc = rw_decode_fetch(it->data, it->n, &vol, &mpos, name, sizeof name);
        if (frc == RW_E_CHECK && rv->ck_drops++ % 1000 == 0)
            say("volume %" PRIu32 ": a FETCH from node %" PRIu32 " failed its driver check, dropped (%" PRIu64
                " so far)", rv->number, it->node, rv->ck_drops);
        if (frc != 0 || rv->mode != M_WRITER)
            return;
        struct eng *db = tsdb_cvol_ref(G.t, rv->number);
        int fd = db ? eng_leader_file_open(db, mpos, name) : TSDB_ERR_UNAVAILABLE;
        tsdb_cvol_unref(&db);
        struct stat sb;
        struct shipwait *w = fd >= 0 && fstat(fd, &sb) == 0 ? ship_new(fd) : NULL;
        if (w) {
            bulk_out(rv, fd, (uint64_t)sb.st_size, name, from, w);
            ship_detach(w);
        } else if (fd >= 0) {
            close(fd);
        } else if (fd == TSDB_ERR_NOTFOUND) {
            say("volume %" PRIu32 ": node %" PRIu32 " asks for %s of the marker at %" PRIu64
                ", which no kept segment names: it needs a snapshot", rv->number, it->node, name, mpos);
        }
        return;
    }
    /* IN_MSG */
    if (G.cut_links) { /* a data link cut both ways when each end has the other's file (the peer port stays) */
        char f[sizeof G.dir + 32];
        snprintf(f, sizeof f, "%s/cutfrom.%" PRIu32, G.dir, rv->rec.rep[from].node);
        if (access(f, F_OK) == 0)
            return;
    }
    size_t maxrec = it->n > RW_HEAD + RW_CHECK + RW_APPEND_HEAD ? (it->n - RW_HEAD - RW_CHECK - RW_APPEND_HEAD) / RW_DESC
                                                                 : 0;
    if (maxrec > rv->crec) {
        uint32_t c = (uint32_t)(maxrec < (1u << 24) ? maxrec : (1u << 24));
        struct repl_rec *r = realloc(rv->recs, c * sizeof *r);
        if (r)
            rv->recs = r;
        uint32_t *ln = realloc(rv->lens, c * sizeof *ln);
        if (ln)
            rv->lens = ln;
        uint64_t *co = realloc(rv->coff, c * sizeof *co);
        if (co)
            rv->coff = co;
        if (r && ln && co)
            rv->crec = c;
    }
    int flipped = G.flip_raw ? flip_raw(rv, it->data, it->n, from) : 0;
    int drc;
    if (G.mutant == RM_CHECKLATE) { /* planted: decoded unverified, the check looked at only after the core */
        rw_nocmp_local = 1;
        drc = rw_decode_msg(it->data, it->n, &rv->cur, rv->recs, rv->lens, rv->crec);
        rw_nocmp_local = 0;
    } else {
        drc = rw_decode_msg(it->data, it->n, &rv->cur, rv->recs, rv->lens, rv->crec);
    }
    if (drc == RW_E_CHECK) {
        /* a flipped bit in a field the driver acts on (replwire.h): dropped before any of it is read, counted; the
         * sender's resend repairs it */
        if (rv->ck_drops++ % 1000 == 0)
            say("volume %" PRIu32 ": a message from node %" PRIu32 " failed its driver check, dropped (%" PRIu64
                " so far)", rv->number, rv->rec.rep[from].node, rv->ck_drops);
        return;
    }
    if (flipped)
        say("volume %" PRIu32 ": flipraw: a flipped message of type %d from node %" PRIu32 " passed the driver check",
            rv->number, drc ? -1 : (int)rv->cur.m.type, rv->rec.rep[from].node);
    if (drc != 0 || rv->cur.volume != rv->number || rv->cur.m.from != from || rv->cur.m.to != rv->self)
        return; /* not a message of this volume from that peer: dropped */
    if (!rset_msg_ok(rv, &rv->cur.m)) {
        rv->cur.m.nrec = 0;
        return; /* another replica set version (rset.c) */
    }
    uint64_t o = 0;
    for (uint32_t i = 0; i < rv->cur.m.nrec; i++)
        rv->coff[i] = o, o += rv->cur.lens[i];
    if (G.flip_in && rv->cur.m.type == REPL_M_APPEND && rv->cur.m.nrec && ++rv->flip_n % 8 == 0)
        flip_received(rv); /* the receive side of a wire flip (test_cluster replflip, replepoch, repldesc) */
    if (G.meta_in && rv->cur.m.type == REPL_M_APPEND && rv->cur.m.nrec && ++rv->flip_n % 8 == 0) {
        /* a flipped type field (test_cluster replmeta): each metadata-only type in turn, a FENCE one above the
         * leader's epoch; the others keep the APPEND's epoch, so only the type's refusal stands between them and the
         * core */
        static const int types[] = {REPL_M_FENCE, REPL_M_FENCE_REPLY, REPL_M_META, REPL_M_ISR_REQ, REPL_M_RESIGN};
        rv->cur.m.type = types[(rv->flip_n / 8) % 5];
        if (rv->cur.m.type == REPL_M_FENCE)
            rv->cur.m.epoch++;
    }
    const char *why = G.mutant == RM_NOMSGCHECK ? NULL : msg_refused(rv, &rv->cur);
    if (why) {
        /* the first of each (type, reason), then one in 1000: one reason of a type must not hide another's
         * (test_cluster replepoch looks for both of an APPEND's) */
        int t = rv->cur.m.type, first = 1;
        for (int i = 0; i < rv->nbad_said && first; i++)
            first = !(rv->bad_said_t[i] == t && rv->bad_said[i] == why);
        if (first && rv->nbad_said < 16)
            rv->bad_said_t[rv->nbad_said] = t, rv->bad_said[rv->nbad_said++] = why;
        else if (first)
            first = 0;
        if (rv->bad_msgs++ % 1000 == 0 || first)
            say("volume %" PRIu32 ": a message of type %d from node %" PRIu32 " dropped (%" PRIu64 " so far): %s",
                rv->number, (int)rv->cur.m.type, rv->rec.rep[from].node, rv->bad_msgs, why);
        rv->cur.m.nrec = 0;
        return;
    }
    rv->peer[from].heard_ms = now_ms();
    if (G.steady_commit && rv->cur.m.type == REPL_M_ACK && repl_is_leader(rv->core) &&
        rv->cur.m.epoch == repl_epoch(rv->core))
        steady_commit(rv, from, &rv->cur.m);
    if (rv->mode == M_REPLICA && rv->cur.m.type == REPL_M_APPEND &&
        (rv->cur.m.nrec > 0 || (rv->core && rv->cur.m.commit > repl_written(rv->core))) &&
        !self_in_isr_locked(rv) && vol_local_full(rv->number)) {
        if (!rv->full_pause_said) {
            say("volume %" PRIu32 ": non-ISR replica is FULL (fill %" PRIu8 "%% >= %" PRIu32
                "%%): pausing catch-up", rv->number, vol_local_fill_pct(rv->number), rv->rec.young_high_pct);
            rv->full_pause_said = 1;
        }
        /* Strip data records so nothing is appended to the WAL while FULL; the empty APPEND still triggers epoch
         * checks, applies already-held committed rows, and sends an ACK carrying RW_ACK_FULL. The leader already
         * skips non-ISR FULL peers via p->full; checking our local rv->rec here is defense in depth (any brief lag
         * if this replica just re-entered the ISR self-heals on the next metadata push). */
        rv->cur.m.nrec = 0;
        rv->cur.m.rec = NULL;
        rv->cur.nbytes = 0;
    }
    int cur_verified = G.mutant != RM_NOMSGCHECK && G.mutant != RM_NODESCCMP;
    repl_recv(rv->core, &rv->cur.m);
    /* Only record peer ACK state after the core accepts the ACK (leading, matching epoch, valid bounds/rid/order;
     * CR-D-27), and before drain_msgs() so REPL_A_SEND sees the fresh acked/heard cursors. */
    if (rv->cur.m.type == REPL_M_ACK && (repl_last_ack_accepted(rv->core) || G.mutant == RM_ACKSTALEPEER)) {
        struct rpeer *p = &rv->peer[from];
        p->acked = G.mutant == RM_KEEPWRITTEN ? rv->cur.m.written : rv->cur.m.durable;
        p->heard = 1;
        p->acked_ms = now_ms();
        p->full = rv->cur.m.full != 0;
        p->damaged = rv->cur.m.damaged != 0;
        if (!p->full)
            p->full_probe_ms = 0;
        if (rv->cur.m.written != p->wrote || !p->wrote_ms) {
            p->wrote = rv->cur.m.written;
            p->wrote_ms = now_ms();
        }
        ahead_mark(p, now_ms());
        full_sync_locked(rv);
        damaged_leader_sync_locked(rv);
    }
    drain_msgs(rv, cur_verified);
    rv->cur.m.nrec = 0;
    if (flipped && rv->cur.m.type == REPL_M_ACK)
        say("volume %" PRIu32 ": flipraw: a flipped ACK reached the core: node %" PRIu32 "'s durable end %" PRIu64
            " taken for %" PRIu64 ", commit point %" PRIu64, rv->number, rv->rec.rep[from].node, rv->raw_true,
            rv->cur.m.durable, repl_commit(rv->core));
    if (G.mutant == RM_CHECKLATE && rw_msg_check_at(it->data, it->n) &&
        rw_decode_msg(it->data, it->n, &rv->cur, rv->recs, rv->lens, rv->crec) == RW_E_CHECK)
        rv->ck_drops++; /* too late: the core has it */
    if (rv->mode == M_WRITER && rv->cur.m.type == REPL_M_ACK) {
        uint64_t f = repl_replay_floor(rv->core);
        uint64_t af = repl_applied_floor(rv->core);
        struct eng *db = tsdb_cvol_ref(G.t, rv->number);
        if (db) {
            uint64_t uhold = eng_unsettle_hold_pos(db);
            if (uhold > 0 && af >= uhold)
                af = uhold - 1;
            eng_leader_replay_floor(db, f);
            eng_leader_applied_floor(db, af);
        }
        tsdb_cvol_unref(&db);
    }
}

static int sync_held(void)
{
    char f[sizeof G.dir + 16];
    snprintf(f, sizeof f, "%s/synchold", G.dir);
    return access(f, F_OK) == 0;
}

static int tick_stalled(void)
{
    char f[sizeof G.dir + 16];
    snprintf(f, sizeof f, "%s/tickstall", G.dir);
    return access(f, F_OK) == 0;
}

/* A replica's deferred SYNC (every WRITE handed in so far), and a fetch of a file a COMMIT marker still lacks. */
static void do_sync(struct rvol *rv)
{
    rv->sync_wanted = 0;
    rv->fetch_wait_until = 0;
    if (rv->mode == M_REPLICA &&
        ((G.sync_pause && now_ms() < rv->sync_pause_end) || (G.sync_hold && sync_held()))) {
        rv->sync_paused = 1; /* the tick hands it back once the pause/hold is over */
        return;
    }
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    if (!db)
        return;
    int ab = G.mutant == RM_ACKBEFORESYNC && rv->mode == M_REPLICA; /* a follower's ACK, not a promotion's sync */
    pthread_mutex_unlock(&rv->mu);
    int rc = ab ? 0 : replica_sync(db);
    uint64_t d = replica_durable_end(db), w = replica_log_end(db);
    char name[RW_NAME_MAX + 1] = "";
    uint64_t size = 0, mpos = 0;
    int missing = d < w && replica_missing(db, &mpos, name, sizeof name, &size) == 1;
    int still_missing = missing;
    if (ab && !missing)
        d = w; /* written, never synced, reported durable */
    tsdb_cvol_unref(&db);
    pthread_mutex_lock(&rv->mu);
    if (rc != 0) {
        vol_fail(rv, "a sync of the log failed");
        return;
    }
    repl_synced(rv->core, d);
    uint64_t now = now_ms();
    if (missing && G.fetch_late && strcmp(name, rv->fetch_late_name)) { /* a new name: its first FETCH waits */
        snprintf(rv->fetch_late_name, sizeof rv->fetch_late_name, "%s", name);
        rv->fetch_late_ms = now;
    }
    if (missing && G.fetch_late && now - rv->fetch_late_ms < FETCH_LATE_MS)
        missing = 0;
    if (missing && G.fetch_hold && test_file("fetchhold")) {
        if (strcmp(name, rv->fetch_late_name))
            say("test: volume %" PRIu32 ": withholds the FETCH of %s (the marker at %" PRIu64 ") for now", rv->number,
                name, mpos);
        snprintf(rv->fetch_late_name, sizeof rv->fetch_late_name, "%s", name);
        missing = 0; /* looked at again within a second (fetch_wait_until) */
    }
    if (missing && G.no_fetch) {
        if (strcmp(name, rv->fetch_name))
            say("test: volume %" PRIu32 ": withholds the FETCH of %s (the marker at %" PRIu64 ")", rv->number, name,
                mpos);
        snprintf(rv->fetch_name, sizeof rv->fetch_name, "%s", name);
        missing = 0;
    }
    int local_staging = missing && stagepool_inflight(rv->number, name);
    if (local_staging)
        missing = 0; /* already received and staging asynchronously; IN_WAKE will trigger do_sync on completion */
    bool fetch_tried = false, fetch_sent = false;
    if (missing && rv->mode == M_REPLICA &&
        (strcmp(name, rv->fetch_name) != 0 || rv->fetch_ms == 0 || now - rv->fetch_ms >= 1000)) {
        fetch_tried = true;
        int ld = node_index(rv, rv->rec.leader);
        struct plink *l = ld >= 0 && ld != rv->self ? link_of(rv->rec.rep[ld].node, 0) : NULL;
        uint8_t b[RW_NAME_MAX + 24 + RW_CHECK];
        size_t n = rw_encode_fetch(b, sizeof b, rv->number, mpos, name);
        if (l && n && plink_send(l, RW_T_FETCH, b, n, 0) == PL_OK) {
            if (strcmp(name, rv->fetch_name) != 0)
                say("volume %" PRIu32 ": fetches %s (the marker at %" PRIu64 ") from node %" PRIu32, rv->number, name,
                    mpos, rv->rec.leader);
            snprintf(rv->fetch_name, sizeof rv->fetch_name, "%s", name);
            rv->fetch_ms = now;
            fetch_sent = true;
        }
    }
    if (still_missing && (rv->mode == M_REPLICA || rv->mode == M_PROMOTING)) {
        /* Avoid busy-looping do_sync + flooding duplicate ACKs while waiting for a fetched file: IN_WAKE (on stage or
         * leader link reconnect), new WAL appends/cuts, leader changes (IN_META), or the retry timer wake it. */
        if (local_staging) {
            rv->fetch_wait_until = now + 50;
        } else if (G.fetch_late && now < rv->fetch_late_ms + FETCH_LATE_MS) {
            rv->fetch_wait_until = rv->fetch_late_ms + FETCH_LATE_MS;
        } else if (fetch_tried && !fetch_sent) {
            rv->fetch_wait_until = now + 100;
        } else {
            uint64_t next = rv->fetch_ms + 1000;
            rv->fetch_wait_until = next > now ? next : now + 1000;
        }
    }
}

/* The writer's commit point, stuck with writes above it for COMMIT_STALL_MS (rv->mu held): says once what holds it (the
 * core's view and the engine's durable end), and once that it moves again. Nothing else: a stall is either a peer that
 * the ISR check drops after isr_lag, or a bug, and this line is what tells them apart afterwards. */
static void commit_watch(struct rvol *rv, uint64_t now)
{
    if (rv->mode != M_WRITER || !rv->core)
        return;
    uint64_t c = repl_commit(rv->core), w = repl_written(rv->core);
    if (c != rv->cstall_at || w <= c) {
        if (rv->cstall_said)
            say("volume %" PRIu32 ": the commit point moves again (%" PRIu64 ")", rv->number, c);
        rv->cstall_at = c, rv->cstall_ms = now, rv->cstall_said = 0;
        return;
    }
    if (rv->cstall_said || now - rv->cstall_ms < COMMIT_STALL_MS)
        return;
    rv->cstall_said = 1;
    char d[1024];
    repl_describe(rv->core, d, sizeof d);
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    uint64_t wd = db ? eng_wal_durable_fno(db) : 0;
    tsdb_cvol_unref(&db);
    say("volume %" PRIu32 ": the commit point has stayed at %" PRIu64 " for %d ms with writes above it: %s; the WAL is "
        "durable to %" PRIu64 ", handed to the core %" PRIu64, rv->number, c, COMMIT_STALL_MS, d, wd, rv->synced_rep);
}

/* ------------------------------------------------------------------ deposed */

static int core_build(struct rvol *rv, bool unsure, uint64_t *log_end_out, struct repl **core_out);

/* The caps of the replica the next open on this thread makes (replica_keep_next): its open flushes the segments it
 * replays, and a deposed writer's or a restarted replica's must stay for the members that lag it (design-cluster.md
 * 8.3), not go by the floor before the first save sets the caps */
static void replica_caps_next(struct rvol *rv)
{
    pthread_mutex_lock(&rv->mu);
    uint64_t capb = (uint64_t)rv->rec.repl_retain_mb << 20;
    uint64_t capms = (uint64_t)rv->rec.repl_retain_s * 1000ull;
    uint64_t budget = retain_budget_bytes(rv->rec.repl_retain_down_gb);
    uint32_t nd = 0;
    if ((capb || capms) && (budget > 0 || G.mutant == RM_DOWNNOCAP) &&
        retain_vol_wants(&rv->rec, rv->self, NULL, NULL, NULL, 0, 0, retain_wall_ms(),
                         G.mutant == RM_KEEPAFTEROUT, NULL, &nd)) {
        capms = 0;
        if (G.mutant == RM_DOWNNOCAP)
            capb = UINT64_MAX;
        else if (!capb)
            capb = budget;
        else
            capb = capb <= UINT64_MAX - budget ? capb + budget : UINT64_MAX;
    }
    pthread_mutex_unlock(&rv->mu);
    replica_keep_next(capb, capms);
}

static void demote_between(void) { crash_point(CP_DEPOSE_BEFORE_REOPEN); }

struct demote_ctx {
    uint64_t floor;
    uint32_t number;
    const char *dir;
};

static int demote_fn(void *ctx, struct eng **old, struct eng **neu)
{
    const struct demote_ctx *dc = ctx;
    int prc = chunkpeer_cluster_prepare(dc->number, dc->dir);
    if (prc != 0)
        say("volume %" PRIu32 ": demote EC prepare failed (%s)", dc->number, tsdb_strerror(prc));
    return replica_demote(old, dc->floor, demote_between, neu);
}

/* A failed step-down has no core, so no log end to compare with: its log, a former leader's, is replaced whole once the
 * record has the replica out of the ISR, and by nothing before (unknown). A DIVERGED replica keeps its core, which
 * nothing moves any more: the end and the epoch of the log it stopped with, at or above all that it acknowledged. */
void log_end_of(const struct rvol *rv, struct repld_end *e)
{
    *e = (struct repld_end){.pos = REPLD_END_UNKNOWN};
    if (!rv->core) {
        if (rv->failed && rv->demote_failed && !rset_in_isr(rv))
            *e = (struct repld_end){.whole = true};
        return;
    }
    e->pos = repl_durable_end(rv->core);
    e->whole = rv->failed && rv->div_rebuild && G.mutant != RM_SNAPDIVLOGEND;
    for (size_t i = 0; i < rv->nhist && rv->hist[i].start <= e->pos; i++)
        e->epoch = rv->hist[i].epoch;
    if (e->whole && G.mutant == RM_SNAPDIVOLD)
        e->pos = e->epoch = 0;
}

int repld_end_refuses(const struct repld_end *e, uint64_t p, uint64_t p_epoch)
{
    if (e->pos == REPLD_END_UNKNOWN)
        return 1;
    return e->whole ? !repl_log_as_new(p_epoch, p, e->epoch, e->pos) : p <= e->pos;
}

/* The core stepped down (a FENCE or REFUSE with a higher epoch, a REPLY REPL_MOVED; design-cluster.md 6.3) while this
 * node was the writer or promoting: the writer is deposed (its waiting writers end indeterminate, D12: tsdbd closes
 * their connections; new writes are refused), its engine closed without a flush and the directory opened as a replica,
 * whose open cuts the tail the commit point never passed; a new core from REPL (led stays the epoch it led: it never
 * resumes it) then follows the new leader, whose QUERY/ANSWER cuts what its history does not hold. rv->mu held; let go
 * of across the swap and the core's build (both read the engine: buf_lock is above rv->mu). While it runs rv->core is
 * NULL: op_admit refuses, op_synced and the heartbeat's ISR requests skip it, and the engine is a replica's from the
 * swap on, which calls no jr hook. */
static void demote(struct rvol *rv)
{
    struct repl *old = rv->core;
    uint64_t floor = floor_told(rv, rv->st.floor), epoch = rv->epoch;
    int was = rv->mode;
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    if (db && was == M_WRITER)
        eng_leader_depose(db);
    tsdb_cvol_unref(&db);
    rv->core = NULL;
    rv->mode = M_REPLICA;
    rv->hold_pos = 0; /* TSDB_REPLD_TEST=applyhold: what was held belongs to the core that is gone */
    rv->floor_clamped = 0;
    rv->fetch_wait_until = 0;
    rv->isr_want = 0;
    rv->synced_rep = rv->held_commit = rv->epoch_pos = 0;
    rv->cstall_at = rv->cstall_ms = 0;
    rv->cstall_said = rv->short_said = rv->snap_said = rv->dmg_below_said = 0;
    peer_epoch_reset(rv);
    rv->nidx = 0;
    rv->idx_end = 0;
    rv->nhist = 0;
    pthread_mutex_unlock(&rv->mu);
    repl_free(old);
    if (G.demote_hold && test_file("demotehold")) {
        say("test: volume %" PRIu32 ": deposed, the demote held (demotehold)", rv->number);
        for (uint64_t h0 = now_ms(); test_file("demotehold") && now_ms() - h0 < 60000;)
            nanosleep(&(struct timespec){0, 10 * 1000000L}, NULL);
    }
    uint64_t t0 = now_ms();
    replica_caps_next(rv);
    struct demote_ctx dctx = {.floor = floor, .number = rv->number, .dir = rv->dir};
    int rc = tsdb_cvol_replace(G.t, rv->number, demote_fn, &dctx, CVOL_REPLICA);
    struct repl *core = NULL;
    uint64_t log_end = 0;
#ifdef TSDB_TEST_HOOKS
    if (rc == 0 && G.fail_demote) {
        char fp[sizeof G.dir + 32];
        snprintf(fp, sizeof fp, "%s/faildemote", G.dir);
        if (unlink(fp) == 0) {
            say("TEST: volume %" PRIu32 ": forcing demote failure (faildemote)", rv->number);
            rc = TSDB_ERR_IO;
        }
    }
#endif
    if (rc == 0)
        rc = core_build(rv, false, &log_end, &core);
    pthread_mutex_lock(&rv->mu);
    if (rc != 0) {
        /* the engine is closed or a replica that no core drives: reported failed (D13), the group acts;
         * demote_failed lets vol_main rebuild by snapshot once this replica leaves the ISR */
        say("volume %" PRIu32 ": deposed at epoch %" PRIu64 ", the reopen as a replica failed: %s", rv->number, epoch,
            tsdb_strerror(rc));
        rv->demote_failed = 1;
        rv->failed = 1;
        return;
    }
    rv->core = core;
    rv->demote_failed = 0;
    rv->epoch = repl_epoch(core);
    say("volume %" PRIu32 ": deposed at epoch %" PRIu64 "%s: a replica again (log ..%" PRIu64 ", fence %" PRIu64
        ", reopened in %" PRIu64 " ms)", rv->number, epoch, was == M_PROMOTING ? " while promoting" : "", log_end,
        rv->st.fence, now_ms() - t0);
    pthread_mutex_unlock(&rv->mu); /* post takes it */
    post(rv, IN_META, 0, NULL, 0);
    pthread_mutex_lock(&rv->mu);
}

/* One step of the volume thread that took STALL_MS or more (a promotion's or a depose's reopen: seconds on a large
 * volume or a loaded host, 7.7 s in jepsen; a slow fdatasync; or a SIGSTOP/VM freeze caught here or at the top of
 * vol_main) is the thread's own silence, as a stop during vol_main's wait is: its peers' messages queued meanwhile.
 * Caught up in ticks it would count every peer silent for TICK_BACKLOG_MS, so a new leader asked for an ISR of one
 * right after its slow promotion, which the group took for a leader cut from its replicas and moved away (review F3,
 * test_cluster promoteslow/jointpause; mutant stallcatchup). Updating loop_ms alongside resumed_ms under rv->mu
 * prevents the top-of-loop detector from double-counting the same stall. */
static void long_step(struct rvol *rv, uint64_t t0, uint64_t *next_tick)
{
    uint64_t t1 = now_ms();
    if (t1 > t0 + STALL_MS && G.mutant != RM_STALLCATCHUP) {
        *next_tick = t1;
        rv->resumed_ms = t1;
        rv->loop_ms = t1;
    }
}

/* Max idle sleep of vol_main (ms): strictly below STALL_MS (250 ms) so repld_unreachable() never mistakes a sleeping
 * idle follower for a stalled thread, and above IDLE_HEARTBEAT_MS (100 ms) so an idle leader wakes on its real
 * heartbeat deadline and idle followers wake on incoming heartbeats rather than polling every TICK_MS (5 ms). */
#define IDLE_MAX_MS 150

static uint32_t vol_clamp_tick_deadline(uint32_t dt, uint64_t next_tick, uint64_t deadline)
{
    if (deadline <= next_tick)
        return 1;
    uint64_t ticks = (deadline - next_tick) / TICK_MS + 1;
    return ticks < dt ? (uint32_t)ticks : dt;
}

/* Computes how many ticks (>= 1) vol_main may sleep past next_tick before the next real core or driver deadline, and
 * the wall-clock wakeup target *wait_until_out (monotonic ms). rv->mu held. */
static uint32_t vol_idle_deadline(struct rvol *rv, uint64_t now, uint64_t next_tick, uint64_t *wait_until_out)
{
    (void)now;
    uint32_t max_dt = IDLE_MAX_MS / TICK_MS;
    if (max_dt < 1)
        max_dt = 1;
    if (!rv->core || rv->mode == M_PROMOTING || rv->snap || rtr_draining(rv) || rset_pending(rv) || rv->sync_late ||
        rv->ret_dirty || rv->hold_pos || (rv->sync_paused && G.sync_hold) || G.plant_diverge || G.snap_ask || G.late_tick ||
        G.slow_tick || G.mutant == RM_TICKSTRETCH || G.mutant == RM_STALLCATCHUP) {
        *wait_until_out = next_tick;
        return 1;
    }
    if (rv->mode == M_WRITER) {
        for (uint32_t i = 0; i < rv->rec.nrep && i < REPL_MAX_NODES; i++)
            if ((int)i != rv->self && rv->peer[i].sent < rv->peer[i].want) {
                *wait_until_out = next_tick;
                return 1;
            }
    }
    uint32_t dt = repl_next_tick(rv->core);
    if (dt < 1)
        dt = 1;
    if (dt > max_dt)
        dt = max_dt;
    if (rv->sync_paused && G.sync_pause)
        dt = vol_clamp_tick_deadline(dt, next_tick, rv->sync_pause_end);
    if (rv->mode == M_WRITER && !rv->cstall_said && repl_written(rv->core) > repl_commit(rv->core))
        dt = vol_clamp_tick_deadline(dt, next_tick, rv->cstall_ms + COMMIT_STALL_MS);
    if (G.trace)
        dt = vol_clamp_tick_deadline(dt, next_tick, rv->trace_ms + 2000);
    uint64_t wait_until = next_tick + (uint64_t)(dt - 1) * TICK_MS;
    if (rv->sync_wanted && rv->fetch_wait_until && rv->fetch_wait_until < wait_until)
        wait_until = rv->fetch_wait_until;
    *wait_until_out = wait_until;
    return dt;
}

#ifdef TSDB_TEST_HOOKS
static char utrig_path[512];
static void utrig_poll_leader(uint32_t vol);
#endif

static void *vol_main(void *arg)
{
    struct rvol *rv = arg;
    uint64_t next_tick = now_ms() + TICK_MS, slice = 0, last_tick_ms = now_ms();
    int slice_n = 0;
    pthread_mutex_lock(&rv->mu);
    while (!rv->stop) {
        drain(rv);
        if (rv->held_commit && G.mutant != RM_HELDNORECHECK && (core_has_rec(rv) || G.mutant == RM_HELDEARLY)) {
            isr_meta(rv);
            if (G.mutant == RM_HELDEARLY && !rv->held_commit) {
                pthread_mutex_unlock(&rv->mu);
                nanosleep(&(struct timespec){0, 300000000}, NULL);
                pthread_mutex_lock(&rv->mu);
            }
        }
        if (rv->failed) {
            if (!rv->div_rebuild && !rv->demote_failed) {
                pthread_cond_wait(&rv->cv, &rv->mu);
                continue;
            }
            rsnap_rebuild(rv); /* D8 / R4 follow-up: DIVERGED or failed-demote replica asks for a snapshot */
            tsdb_cond_timedwait_ms(&rv->cv, &rv->mu, 1000);
            continue;
        }
        if ((rv->mode == M_WRITER || rv->mode == M_PROMOTING) && !repl_is_leader(rv->core)) {
            if (G.late_append && atomic_load(&G.late_append_at) == 1 && repl_epoch(rv->core) > G.late_append_epoch) {
                /* until op_bytes is through (a core deposed by a FENCE alone keeps its epoch: nothing to see there) */
                tsdb_cond_timedwait_ms(&rv->cv, &rv->mu, 5);
                continue;
            }
            demote(rv);
            continue;
        }
        if (rv->ret_dirty) {
            rv->ret_dirty = 0;
            rv->ret_check_ms = now_ms();
            retain_refresh(rv);
            continue;
        }
        /* a tick that is due goes before the inbox (r3d review L2): under a steady stream of ACKs the inbox is never
         * empty, and the ticks (catch-up of a lagging peer, resends, the ISR check) would wait for it. But after each
         * tick the inbox gets a tick's time (`slice`) even when the next one is due: a tick whose catch-up read takes
         * longer than a tick (a peer far behind: 4 MiB a read) made the next one due at once, and the ACKs of the
         * other peers waited in the inbox while the core's clock went on, until it dropped a healthy member from the
         * ISR for silence (a replica's rejoin, 2026-11-17: ISR 3 -> 2 -> 1; test_cluster rejoinslow) */
        uint64_t now = now_ms();
        /* A process stop (SIGSTOP, VM freeze) or stalled housekeeping step anywhere outside tsdb_cond_timedwait_ms
         * (e.g. drain, demote, retain_refresh, or the non-catch-up part of the tick branch) leaves rv->loop_ms
         * > STALL_MS behind: drop fake catch-up ticks and advance resumed_ms under rv->mu (repld_unreachable reads
         * both) before updating loop_ms (jointpause). Busy catch-up steps advance loop_ms explicitly below so their
         * wall time is still caught up via behind/cu_next (tickwall, r3d-isr M1). */
        if (rv->loop_ms && now > rv->loop_ms + STALL_MS && G.mutant != RM_STALLCATCHUP) {
            next_tick = now;
            rv->resumed_ms = now;
        }
        rv->loop_ms = now;
        int mine = now < next_tick || (now < slice && G.mutant != RM_INBOXSTARVE);
        int mine_in = mine || (slice_n > 0 && G.mutant != RM_INBOXSTARVE);
        if (rv->in_head && mine_in) {
            if (slice_n > 0 && now >= next_tick)
                slice_n--;
            struct item *it = rv->in_head;
            rv->in_head = it->next;
            if (!rv->in_head)
                rv->in_tail = NULL;
            inbox_took(rv, it);
            uint64_t h0 = now_ms();
            handle(rv, it);
            free(it);
            long_step(rv, h0, &next_tick);
            continue;
        }
        if (rv->sync_wanted && (!rv->fetch_wait_until || now >= rv->fetch_wait_until) && mine) {
            uint64_t h0 = now_ms();
            do_sync(rv);
            long_step(rv, h0, &next_tick);
            continue;
        }
        if (now >= next_tick) {
            /* The core counts isr_lag and the join hold in ticks, which must follow the wall clock: a tick that comes
             * a tick or more late (the catch-up step of the one before took that long) is the clock catching up, and
             * runs without a catch-up step of its own, after the inbox had its slice; the step runs again once the
             * clock is current. Each tick ran one step before and a late tick was dropped, so with catch-up reads of
             * X ms a core tick took X + 5 ms of wall time: with 20 ms reads a stopped member stalled the writes for
             * 5 s, not isr_lag (r3d-isr review M1; test_cluster tickwall, mutant tickstretch). A thread that never
             * gets current again (a full inbox under TSan) still runs a step once as long after the last one as that
             * one took: the steps get at least half its time while it is late, and a lagging peer is never starved
             * (the first version ran steps only on current ticks: rejoinsteady under TSan never joined in 30 s;
             * test_cluster rejoinlate, mutant stepcurrentonly) */
            const int stretch = G.mutant == RM_TICKSTRETCH;
            int behind = !stretch && now >= next_tick + TICK_MS;
            if (rv->sync_paused && (!G.sync_pause || now >= rv->sync_pause_end) && (!G.sync_hold || !sync_held())) {
                rv->sync_paused = 0;
                rv->sync_wanted = 1;
            }
            if (rv->sync_late) {
                uint64_t l = rv->sync_late;
                rv->sync_late = 0;
                synced_locked(rv, NULL, l);
            }
            /* D8, D13: a DIVERGED volume (its DIVERGED file: a settled copy failed its digest) must not stay in the
             * ISR, where a failover could promote it with the rows it lost, nor lead: it stops like a failed one
             * (deposed, quiesced, LOCAL_FAULT in the heartbeat) and the process serves the others. The open sets the
             * flag from the file, so a restart stops it again at its first tick. */
            if (G.plant_diverge)
                plant_diverge(rv);
            if (!rv->failed && G.mutant != RM_DIVERGEISR && tsdb_volume_diverged(G.t, rv->number) == 1) {
                vol_fail(rv, "the volume is DIVERGED (tsdb DIR volume diverged lists why)");
                rv->div_rebuild = rv->mode == M_REPLICA; /* a replica asks for a snapshot (rsnap_rebuild) */
                pthread_mutex_unlock(&rv->mu);
                if (G.mutant != RM_NOQUIESCE)
                    tsdb_volume_quiesce(G.t, rv->number); /* clients get UNAVAILABLE (DIVERGED) or MOVED on */
                pthread_mutex_lock(&rv->mu);
                continue;
            }
            if (G.snap_ask)
                rsnap_rebuild(rv); /* TSDB_REPLD_TEST=snapask */
            last_tick_ms = now;
            damaged_leader_sync_locked(rv); /* before the tick: its isr_check reads the nojoin mask */
            repl_tick(rv->core);
            commit_watch(rv, now);
            next_tick += TICK_MS;
            if (G.trace && now - rv->trace_ms >= 2000) {
                char tb[1536];
                size_t k = repl_debug(rv->core, tb, sizeof tb);
                for (int i = 0; i < (int)rv->rec.nrep && k < sizeof tb; i++) {
                    struct rpeer *p = &rv->peer[i];
                    int kk = snprintf(tb + k, sizeof tb - k, " | d%d sent %llu want %llu acked %llu heard %d sent_age %lld "
                                      "heard_age %lld link %d", i, (unsigned long long)p->sent,
                                      (unsigned long long)p->want, (unsigned long long)p->acked, p->heard,
                                      (long long)(now - p->sent_ms), (long long)(now - p->heard_ms),
                                      i != rv->self && link_of(rv->rec.rep[i].node, 0) != NULL);
                    k = kk > 0 ? k + (size_t)kk : sizeof tb;
                }
                fprintf(stderr, "tsdbd: replication: volume %" PRIu32 ": trace mode %d log_start %llu idx_end %llu nidx %zu: %s\n", rv->number, rv->mode,
                    (unsigned long long)rv->log_start, (unsigned long long)rv->idx_end, (size_t)rv->nidx, tb);
                rv->trace_ms = now;
            }
            if (stretch ? next_tick < now : next_tick + TICK_BACKLOG_MS < now)
                next_tick = stretch ? now + TICK_MS : now - TICK_BACKLOG_MS; /* a longer stall: that much is caught up */
            drain(rv);
            rsnap_tick(rv);
            rtr_tick(rv);
            if (!rv->ret_check_ms || now - rv->ret_check_ms >= 500) {
                rv->ret_check_ms = now;
                retain_refresh(rv);
            }
            if (rv->mode == M_WRITER) {
                full_sync_locked(rv);
                if (rv->floor_clamped) {
                    struct eng *udb = tsdb_cvol_ref(G.t, rv->number);
                    if (udb && eng_unsettle_hold_pos(udb) == 0) {
                        uint64_t app = repl_applied(rv->core);
                        if (app > rv->st.floor) {
                            if (save_repl(rv, rv->st.fence, rv->st.led, app) == 0)
                                rv->floor_clamped = 0;
                        } else {
                            rv->floor_clamped = 0;
                        }
                        eng_leader_applied_floor(udb, repl_applied_floor(rv->core));
                    }
                    tsdb_cvol_unref(&udb);
                }
#ifdef TSDB_TEST_HOOKS
                if (utrig_path[0]) {
                    uint32_t vno = rv->number;
                    pthread_mutex_unlock(&rv->mu);
                    utrig_poll_leader(vno);
                    pthread_mutex_lock(&rv->mu);
                }
#endif
            } else if (rv->mode == M_REPLICA) {
                (void)damaged_want_leave_locked(rv);
            }
            if (rv->full_pause_said && (rv->mode != M_REPLICA || self_in_isr_locked(rv) || !vol_local_full(rv->number))) {
                say("volume %" PRIu32 ": FULL cleared; resuming catch-up", rv->number);
                rv->full_pause_said = 0;
            }
            if (rset_apply(rv) == 2) { /* a set change kept back at its META was applied now: the core gets the record */
                struct item mi = {.kind = IN_META};
                handle(rv, &mi);
                pthread_mutex_unlock(&rv->mu);
                repld_prune_links();
                pthread_mutex_lock(&rv->mu);
            }
            if (G.late_tick && rv->mode == M_WRITER) {
                pthread_mutex_unlock(&rv->mu);
                struct timespec lt = {0, LATE_TICK_MS * 1000000L};
                nanosleep(&lt, NULL);
                pthread_mutex_lock(&rv->mu);
            }
            if (G.tick_stall && tick_stalled()) {
                while (tick_stalled() && !rv->stop) {
                    pthread_mutex_unlock(&rv->mu);
                    struct timespec ts = {0, 10 * 1000000L};
                    nanosleep(&ts, NULL);
                    pthread_mutex_lock(&rv->mu);
                }
            }
            /* Catch any process stop or stalled housekeeping inside the tick branch before catch_up; slow catch-up
             * reads below are busy work whose wall time stays caught up via behind/cu_next (tickwall, r3d-isr M1). */
            long_step(rv, now, &next_tick);
            uint64_t cu0 = now_ms();
            int step = !behind || (cu0 >= rv->cu_next && G.mutant != RM_STEPCURRENTONLY);
            if (G.late_append && atomic_load(&G.late_append_at) < 2 && late_append_asked())
                step = 0; /* the bytes held count as not written yet: a catch-up read would find and send them */
            if (step && (rv->mode == M_WRITER || rv->mode == M_PROMOTING)) {
                struct eng *db = tsdb_cvol_ref(G.t, rv->number);
                int did_cu = db ? catch_up(rv, db) : 0;
                tsdb_cvol_unref(&db);
                if (G.slow_tick && rv->mode == M_WRITER) {
                    pthread_mutex_unlock(&rv->mu);
                    struct timespec st = {0, SLOW_TICK_MS * 1000000L};
                    nanosleep(&st, NULL);
                    pthread_mutex_lock(&rv->mu);
                }
                uint64_t cu1 = now_ms();
                rv->cu_next = cu1 + (cu1 - cu0);
                /* Busy catch-up steps (replica_read / slowtick) must be caught up by behind/cu_next rather than
                 * treated as a process stop on the next iteration's loop_ms gap check. */
                if (did_cu || G.slow_tick)
                    rv->loop_ms = cu1;
            }
            slice = now_ms() + TICK_MS;
            slice_n = 4;
            continue;
        }
#ifdef TSDB_TEST_HOOKS
        if (rv->hold_pos && !apply_held(rv)) { /* the applyhold file is gone: apply what was held */
            struct repl_action ha;
            memset(&ha, 0, sizeof ha);
            uint64_t held = rv->hold_pos;
            ha.type = REPL_A_APPLY, ha.pos = held;
            rv->hold_pos = 0;
            exec(rv, &ha);
            if (rv->mode == M_REPLICA && !rv->failed) { /* the core's REPL_A_SAVE for these positions came while they were held
                                                         * and was refused (floor beyond the applied): save it now */
                /* what REPL holds on disk, never the apply position: an unsettle clamp or a floor not yet saved
                 * keeps it lower, and the WAL below it only is free to go */
                uint64_t fl = floor_told(rv, rv->st.floor < held ? rv->st.floor : held);
                pthread_mutex_unlock(&rv->mu);
                struct eng *hdb = tsdb_cvol_ref(G.t, rv->number);
                if (hdb) {
                    if (fl > 0)
                        (void)replica_floor_saved(hdb, fl);
                    uint64_t rs = replica_replay_start(hdb);
                    tsdb_cvol_unref(&hdb);
                    pthread_mutex_lock(&rv->mu);
                    log_start_check(rv);
                    if (rs && rv->core)
                        repl_replay_start(rv->core, rs);
                } else {
                    pthread_mutex_lock(&rv->mu);
                }
            }
            continue;
        }
#endif
        uint64_t wait_until = next_tick;
        uint32_t dt = vol_idle_deadline(rv, now, next_tick, &wait_until);
        uint64_t snap_written = rv->core ? repl_written(rv->core) : 0;
        int64_t sleep_ms = wait_until > now ? (int64_t)(wait_until - now) : 0;
        if (sleep_ms > 0)
            tsdb_cond_timedwait_ms(&rv->cv, &rv->mu, sleep_ms);
        /* A wait that returns STALL_MS past its deadline was a stop of the whole process (jointpause; mutant
         * stallcatchup): drop fake catch-up ticks and advance resumed_ms so repld_unreachable counts peers as heard
         * at resume. Stops landing outside this wait are caught by long_step() and the top-of-loop check; busy
         * catch-up reads (tickwall) advance loop_ms explicitly so they remain caught up via behind/cu_next. */
        uint64_t woke = now_ms();
        if (woke > wait_until + STALL_MS && G.mutant != RM_STALLCATCHUP) {
            next_tick = woke;
            rv->resumed_ms = woke;
        } else if (rv->core && dt > 1 && woke >= next_tick) {
            uint64_t due = (woke - next_tick) / TICK_MS + 1;
            uint64_t skip = due < (uint64_t)(dt - 1) ? due : (uint64_t)(dt - 1);
            /* Ensure periodic housekeeping in the tick branch (e.g. DIVERGED polling) still runs at least every
             * 200 ms on an idle follower woken continuously by 100 ms leader heartbeats, with zero extra wakeups.
             * Also if op_admit()/op_synced() updated the core mid-sleep, leave the current tick unskipped so
             * repl_tick() runs immediately at `woke` without violating repl_advance_idle()'s contract. */
            if ((woke >= last_tick_ms + 200 || repl_written(rv->core) != snap_written ||
                 repl_next_tick(rv->core) == 1) && skip == due && skip > 0)
                skip--;
            if (skip > 0) {
                repl_advance_idle(rv->core, (uint32_t)skip, snap_written);
                next_tick += skip * TICK_MS;
            }
        }
        /* Always advance loop_ms after wait so intentional IDLE_MAX_MS sleeps are not charged at the top of loop. */
        rv->loop_ms = woke;
    }
    pthread_mutex_unlock(&rv->mu);
    return NULL;
}

/* ------------------------------------------------------------------ setup */

static int links_up(const struct cluster_vol_rec *r)
{
    pthread_mutex_lock(&G.mu);
    int changed = 0;
    if (!G.pl) {
        struct cluster_self cs;
        if (cluster_self(&cs) != 0 || !cs.have_node) {
            pthread_mutex_unlock(&G.mu);
            return -1;
        }
        struct pl_cfg c = {.secret = cs.secret, .secret_len = cs.secret_len, .on_link = on_link,
                           .on_frame = on_frame, .bulk = {.open = bin_open, .data = bin_data, .end = bin_end}};
        c.self.id = cs.id;
        memcpy(c.self.uuid, cs.uuid, 16);
        memcpy(c.self.ident, cs.ident, 16);
        snprintf(c.advertise, sizeof c.advertise, "%s", cs.advertise);
        G.pl = peerlink_new(&c);
        G.self = cs.id;
        if (!G.pl) {
            pthread_mutex_unlock(&G.mu);
            return -1;
        }
        /* Foreground COMMIT part shipping on PL_KIND_BULK must not be capped at the 50 MB/s background bulk default;
         * background snapshots use PL_KIND_SNAP (paced via pace_peerlink_send, or RM_SNAPSAMELINK overrides BULK). */
        peerlink_set_kind_rate(G.pl, PL_KIND_BULK, PL_RATE_UNLIMITED);
        cluster_set_peerlink(G.pl);
        changed = 1;
    }
    for (uint32_t k = 0; k < r->nrep; k++) {
        if (r->rep[k].node == G.self || !r->rep[k].peer[0])
            continue;
        uint32_t i = 0;
        while (i < G.nn && G.nodes[i].node != r->rep[k].node)
            i++;
        if (i < G.nn) { /* dialed already: a node that came back on another peer port is dialed there */
            if (strcmp(G.nodes[i].addr, r->rep[k].peer) != 0) {
                snprintf(G.nodes[i].addr, sizeof G.nodes[i].addr, "%s", r->rep[k].peer);
                if (G.nodes[i].log)
                    plink_set_addr(G.nodes[i].log, r->rep[k].peer);
                if (G.nodes[i].bulk)
                    plink_set_addr(G.nodes[i].bulk, r->rep[k].peer);
                if (G.nodes[i].snap)
                    plink_set_addr(G.nodes[i].snap, r->rep[k].peer);
                changed = 1;
            }
            continue;
        }
        if (G.nn == G.nodes_cap) {
            uint32_t ncap = G.nodes_cap ? G.nodes_cap * 2 : 16;
            struct repld_node *nn = realloc(G.nodes, (size_t)ncap * sizeof *nn);
            if (!nn) {
                say("out of memory growing peer link table past %" PRIu32, G.nodes_cap);
                continue;
            }
            G.nodes = nn;
            G.nodes_cap = ncap;
        }
        memset(&G.nodes[i], 0, sizeof G.nodes[i]);
        G.nodes[i].node = r->rep[k].node;
        snprintf(G.nodes[i].addr, sizeof G.nodes[i].addr, "%s", r->rep[k].peer);
        G.nodes[i].log = peerlink_dial(G.pl, r->rep[k].node, r->rep[k].peer, PL_KIND_LOG);
        G.nodes[i].bulk = peerlink_dial(G.pl, r->rep[k].node, r->rep[k].peer, PL_KIND_BULK);
        if (G.snap_dial) /* kind 5 is dialed when a snapshot needs it (rsnap.c); the test dials it at once */
            G.nodes[i].snap = peerlink_dial(G.pl, r->rep[k].node, r->rep[k].peer, PL_KIND_SNAP);
        G.nn++;
        changed = 1;
    }
    if (changed)
        G.link_gen++;
    pthread_mutex_unlock(&G.mu);
    return 0;
}

int repld_ensure_links(const struct cluster_vol_rec *r) { return links_up(r); }
#ifdef TSDB_TEST_HOOKS
/* a leader's settle (src/eccold.c): its MK_COLD marker appended and synced, its commit point not yet come */
static void cold_marker_crash(struct eng *db, uint64_t pos)
{
    (void)db;
    (void)pos;
    crash_point(CP_COLD_AFTER_MARKER);
}


/* a replica's apply of MK_COLD (src/ecapply.c) */
static void cold_apply_crash(struct eng *db, int which)
{
    (void)db;
    crash_point(which == ECAPPLY_CRASH_BEFORE_APPLY ? CP_COLD_BEFORE_APPLY
                : which == ECAPPLY_CRASH_MID_REENCODE ? CP_COLD_MID_REENCODE
                                                      : CP_COLD_MID_INTENT);
}

/* a replica's apply of MK_UNSETTLE (src/ecunsettle.c) */
static void unsettle_apply_crash(struct eng *db)
{
    (void)db;
    crash_point(CP_UNSETTLE_MID_APPLY);
}

/* a leader's MK_UNSETTLE committed, before its own swap (src/ecunsettle.c) */
static int utrig_after_marker_ms;
static void unsettle_leader_crash(struct eng *db)
{
    (void)db;
    if (utrig_after_marker_ms > 0) {
        struct timespec ts = {utrig_after_marker_ms / 1000, (long)(utrig_after_marker_ms % 1000) * 1000000L};
        nanosleep(&ts, NULL);
    }
    crash_point(CP_UNSETTLE_AFTER_MARKER);
}

/* a leader's MK_DROP_OBJ committed, before its own salvage swap (src/ecsalvage.c) */
static void salvage_leader_crash(struct eng *db)
{
    (void)db;
    crash_point(CP_SALVAGE_AFTER_MARKER);
}

/* Test hook (TSDB_ECUNSETTLE_TEST=trigger=<path>): when <path> exists containing "<vol>", spawns a worker thread
 * on the leader of volume <vol> to unsettle all listed .ec keys via eng_ec_keys + eng_unsettle_key, writes the
 * outcome to <path>.out, and removes <path>. Runs off the volume thread so jr_markers_wait never deadlocks repld. */
static pthread_mutex_t utrig_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_t utrig_th;
static int utrig_active, utrig_joinable;
static uint32_t utrig_vol;

static void *utrig_main(void *arg)
{
    (void)arg;
    uint32_t v = utrig_vol;
    struct eng *db = tsdb_cvol_ref(G.t, v);
    int rc = db ? 0 : TSDB_ERR_NOTFOUND;
    int64_t *keys = NULL;
    size_t nkeys = 0, done = 0;
    uint64_t tot_objs = 0, tot_bytes = 0;
    if (rc == 0)
        rc = eng_ec_keys(db, &keys, &nkeys);
    for (size_t i = 0; rc == 0 && i < nkeys; i++) {
        uint64_t objs = 0, bytes = 0;
        rc = eng_unsettle_key(db, keys[i], &objs, &bytes);
        if (rc == 0) {
            done++;
            tot_objs += objs;
            tot_bytes += bytes;
        }
    }
    free(keys);
    tsdb_cvol_unref(&db);
    char out[544], tmp[560];
    snprintf(out, sizeof out, "%s.out", utrig_path);
    snprintf(tmp, sizeof tmp, "%s.out.tmp", utrig_path);
    FILE *o = fopen(tmp, "w");
    if (o) {
        if (rc == 0)
            fprintf(o, "ok %zu %" PRIu64 " %" PRIu64 "\n", done, tot_objs, tot_bytes);
        else
            fprintf(o, "err %d %s\n", rc, tsdb_strerror(rc));
        fflush(o);
        fsync(fileno(o));
        fclose(o);
        (void)rename(tmp, out);
    }
    unlink(utrig_path);
    say("volume %" PRIu32 ": unsettle trigger done (rc=%d keys=%zu objs=%" PRIu64 " bytes=%" PRIu64 ")", v, rc, done,
        tot_objs, tot_bytes);
    pthread_mutex_lock(&utrig_mu);
    utrig_active = 0;
    pthread_mutex_unlock(&utrig_mu);
    return NULL;
}

static void utrig_poll_leader(uint32_t vol)
{
    if (!utrig_path[0] || access(utrig_path, F_OK) != 0)
        return;
    FILE *f = fopen(utrig_path, "r");
    if (!f)
        return;
    unsigned want = 0;
    int got = fscanf(f, "%u", &want);
    fclose(f);
    if (got != 1 || want != vol)
        return;
    pthread_mutex_lock(&utrig_mu);
    if (!utrig_active) {
        if (utrig_joinable) {
            pthread_t old = utrig_th;
            utrig_joinable = 0;
            pthread_mutex_unlock(&utrig_mu);
            pthread_join(old, NULL);
            pthread_mutex_lock(&utrig_mu);
        }
        if (!utrig_active) {
            utrig_vol = vol;
            utrig_active = 1;
            if (pthread_create(&utrig_th, NULL, utrig_main, NULL) == 0)
                utrig_joinable = 1;
            else
                utrig_active = 0;
        }
    }
    pthread_mutex_unlock(&utrig_mu);
}

static void utrig_join(void)
{
    pthread_mutex_lock(&utrig_mu);
    int j = utrig_joinable;
    pthread_t th = utrig_th;
    utrig_joinable = 0;
    pthread_mutex_unlock(&utrig_mu);
    if (j)
        pthread_join(th, NULL);
}
#endif

void repld_init(tsdb *t, const char *dir)
{
    atomic_store_explicit(&pl_stopping, 0, memory_order_relaxed);
    retain_init();
    G.trace = getenv("TSDB_REPLD_TRACE") != NULL;
    G.inbox_bytes = INBOX_BYTES;
    G.spill_bytes = SPILL_BYTES;
#ifdef TSDB_TEST_HOOKS
    const char *mu = getenv("TSDB_REPLD_MUTANT");
    if (mu && !strcmp(mu, "replicadropsfloor")) /* the engine's mutant (src/replica.c), planted in tsdbd */
        tsdb_test_replica_drops_floor();
    if (mu && !strcmp(mu, "replaystartlog")) /* the engine's (D17): the replay start is the log start again */
        tsdb_test_replay_start_log();
    if (mu && !strcmp(mu, "replicadropsfiles"))
        tsdb_test_replica_drops_files();
    if (mu && !strcmp(mu, "snapdroppart")) /* the snapshot's make (src/snapshot.c), planted in tsdbd: jepsen-cluster-selftest */
        snap_mutant = SNAP_MUT_DROPPART;
    G.mutant = !mu                              ? RM_NONE
               : !strcmp(mu, "commitbyleader") ? RM_COMMITBYLEADER
               : !strcmp(mu, "ackbeforesync")  ? RM_ACKBEFORESYNC
               : !strcmp(mu, "floornotsaved")  ? RM_FLOORNOTSAVED
               : !strcmp(mu, "nodepose")       ? RM_NODEPOSE
               : !strcmp(mu, "noquiesce")      ? RM_NOQUIESCE
               : !strcmp(mu, "nofastpath")     ? RM_NOFASTPATH
               : !strcmp(mu, "floornottold")   ? RM_FLOORNOTTOLD
               : !strcmp(mu, "hbnoclamp")      ? RM_HBNOCLAMP
               : !strcmp(mu, "unsureignored")  ? RM_UNSUREIGNORED
               : !strcmp(mu, "admitnocheck")   ? RM_ADMITNOCHECK
               : !strcmp(mu, "nocursorup")     ? RM_NOCURSORUP
               : !strcmp(mu, "commitpastremoved") ? RM_COMMITPASTREMOVED
               : !strcmp(mu, "nominisr")       ? RM_NOMINISR
               : !strcmp(mu, "ackbelowminisr") ? RM_ACKBELOWMINISR
               : !strcmp(mu, "shipperfile")    ? RM_SHIPPERFILE
               : !strcmp(mu, "nocap")          ? RM_NOCAP
               : !strcmp(mu, "noseal")         ? RM_NOSEAL
               : !strcmp(mu, "nospill")        ? RM_NOSPILL
               : !strcmp(mu, "noinboxbound")   ? RM_NOINBOXBOUND
               : !strcmp(mu, "keepignorespeers") ? RM_KEEPIGNORESPEERS
               : !strcmp(mu, "keepwritten")    ? RM_KEEPWRITTEN
               : !strcmp(mu, "nologstartcheck") ? RM_NOLOGSTARTCHECK
               : !strcmp(mu, "histdrop") ? RM_HISTDROP
               : !strcmp(mu, "stopnodepose")   ? RM_STOPNODEPOSE
               : !strcmp(mu, "lateclock")      ? RM_LATECLOCK
               : !strcmp(mu, "syncbyrep")      ? RM_SYNCBYREP
               : !strcmp(mu, "inboxwaitall")   ? RM_INBOXWAITALL
               : !strcmp(mu, "shipnoisr")      ? RM_SHIPNOISR
               : !strcmp(mu, "fastride")       ? RM_FASTRIDE
               : !strcmp(mu, "nojoinhold")     ? RM_NOJOINHOLD
               : !strcmp(mu, "keepunanswered") ? RM_KEEPUNANSWERED
               : !strcmp(mu, "fencenosync")    ? RM_FENCENOSYNC
               : !strcmp(mu, "inboxstarve")    ? RM_INBOXSTARVE
               : !strcmp(mu, "opennohold")     ? RM_OPENNOHOLD
               : !strcmp(mu, "promotenone")    ? RM_PROMOTENONE
               : !strcmp(mu, "tickstretch")    ? RM_TICKSTRETCH
               : !strcmp(mu, "stallcatchup")   ? RM_STALLCATCHUP
               : !strcmp(mu, "stepcurrentonly") ? RM_STEPCURRENTONLY
               : !strcmp(mu, "demotestaleidx") ? RM_DEMOTESTALEIDX
               : !strcmp(mu, "divergeisr")     ? RM_DIVERGEISR
               : !strcmp(mu, "setkeepold")     ? RM_SETKEEPOLD
               : !strcmp(mu, "setnoversion")   ? RM_SETNOVERSION
               : !strcmp(mu, "setdrvnoremap")  ? RM_SETDRVNOREMAP
               : !strcmp(mu, "setnextstale")   ? RM_SETNEXTSTALE
               : !strcmp(mu, "setoldofnode")   ? RM_SETOLDOFNODE
               : !strcmp(mu, "snapnoverify")   ? RM_SNAPNOVERIFY
               : !strcmp(mu, "snapsamelink")   ? RM_SNAPSAMELINK
               : !strcmp(mu, "snapnospacecheck") ? RM_SNAPNOSPACECHECK
               : !strcmp(mu, "snapsrcpromoting") ? RM_SNAPSRCPROMOTING
               : !strcmp(mu, "snapnodonebits") ? RM_SNAPNODONEBITS
               : !strcmp(mu, "snapsharedmax")  ? RM_SNAPSHAREDMAX
               : !strcmp(mu, "snapmakedown")   ? RM_SNAPMAKEDOWN
               : !strcmp(mu, "nomsgcheck")     ? RM_NOMSGCHECK
               : !strcmp(mu, "bulkframes")     ? RM_BULKFRAMES
               : !strcmp(mu, "nometarefuse")   ? RM_NOMETAREFUSE
               : !strcmp(mu, "metafenceonly")  ? RM_METAFENCEONLY
               : !strcmp(mu, "noepochbound")   ? RM_NOEPOCHBOUND
               : !strcmp(mu, "nodescepoch")    ? RM_NODESCEPOCH
               : !strcmp(mu, "nodesccmp")      ? RM_NODESCCMP
               : !strcmp(mu, "snapnowaitdone") ? RM_SNAPNOWAITDONE
               : !strcmp(mu, "snapnostale")    ? RM_SNAPNOSTALE
               : !strcmp(mu, "snapnostall")    ? RM_SNAPNOSTALL
               : !strcmp(mu, "snapnosrcdown")  ? RM_SNAPNOSRCDOWN
               : !strcmp(mu, "snapnosrcmax")   ? RM_SNAPNOSRCMAX
               : !strcmp(mu, "snapinstallstale") ? RM_SNAPINSTALLSTALE
               : !strcmp(mu, "snapsetnodefer") ? RM_SNAPSETNODEFER
               : !strcmp(mu, "snapclosekeep")  ? RM_SNAPCLOSEKEEP
               : !strcmp(mu, "setkeepleave")   ? RM_SETKEEPLEAVE
               : !strcmp(mu, "snapdropafter")  ? RM_SNAPDROPAFTER
               : !strcmp(mu, "snapnoendafter") ? RM_SNAPNOENDAFTER
               : !strcmp(mu, "snapnofence")    ? RM_SNAPNOFENCE
               : !strcmp(mu, "snapdivlogend")  ? RM_SNAPDIVLOGEND
               : !strcmp(mu, "snapdivold")     ? RM_SNAPDIVOLD
               : !strcmp(mu, "snapdeadepoch")  ? RM_SNAPDEADEPOCH
               : !strcmp(mu, "snapnoheld")     ? RM_SNAPNOHELD
               : !strcmp(mu, "snapstopnostall") ? RM_SNAPSTOPNOSTALL
               : !strcmp(mu, "snapsetfrozen")  ? RM_SNAPSETFROZEN
               : !strcmp(mu, "stopfencemute")  ? RM_STOPFENCEMUTE
               : !strcmp(mu, "refusedfencemute") ? RM_REFUSEDFENCEMUTE
               : !strcmp(mu, "minisrkept")     ? RM_MINISRKEPT
               : !strcmp(mu, "stampdeposed")   ? RM_STAMPDEPOSED
               : !strcmp(mu, "appendanyleader") ? RM_APPENDANYLEADER
               : !strcmp(mu, "heldanyleader")  ? RM_HELDANYLEADER
               : !strcmp(mu, "heldanymember")  ? RM_HELDANYMEMBER
               : !strcmp(mu, "heldnorecheck")  ? RM_HELDNORECHECK
               : !strcmp(mu, "heldearly")      ? RM_HELDEARLY
               : !strcmp(mu, "setnodepose")    ? RM_SETNODEPOSE
               : !strcmp(mu, "snapnoleftovers") ? RM_SNAPNOLEFTOVERS
               : !strcmp(mu, "snapstalekeep")  ? RM_SNAPSTALEKEEP
               : !strcmp(mu, "snapkeepdiverged") ? RM_SNAPKEEPDIVERGED
               : !strcmp(mu, "checklate")      ? RM_CHECKLATE
               : !strcmp(mu, "downnocap")      ? RM_DOWNNOCAP
               : !strcmp(mu, "keepafterout")   ? RM_KEEPAFTEROUT
               : !strcmp(mu, "fullafteradmit") ? RM_FULLAFTERADMIT
               : !strcmp(mu, "youngleavebelow") ? RM_YOUNGLB
               : !strcmp(mu, "shipdead")       ? RM_SHIPDEAD
               : !strcmp(mu, "promotekeepunstaged") ? RM_PROMOTEKEEPUNSTAGED
               : !strcmp(mu, "idxoomignore")   ? RM_IDXOOMIGNORE
               : !strcmp(mu, "promotefailedwriter") ? RM_PROMOTEFAILEDWRITER
               : !strcmp(mu, "ackstalepeer")   ? RM_ACKSTALEPEER
               : !strcmp(mu, "idxreadignore")  ? RM_IDXREADIGNORE
               : !strcmp(mu, "snaprefusedold") ? RM_SNAPREFUSEDOLD
                                               : RM_NONE;
    if (G.mutant == RM_PROMOTEKEEPUNSTAGED) {
        repl_test_promote_keep_tail(1);
        tsdb_test_replica_epoch_unstaged();
    }
    rw_mutant = !mu                         ? RW_MUT_NONE
                : !strcmp(mu, "checknocmp") ? RW_MUT_NOCMP
                : !strcmp(mu, "checkshort") ? RW_MUT_SHORT
                                            : RW_MUT_NONE;
    if (G.mutant || rw_mutant)
        say("MUTANT %s (tests only)", mu);
    const char *te = getenv("TSDB_REPLD_TEST");
    G.drop_bulk = te && strstr(te, "dropbulk");
    G.promote_wait = te && strstr(te, "promotewait");
    G.promote_slow = te && strstr(te, "promoteslow");
    G.promote_swap_hold = te && strstr(te, "promoteswaphold");
    G.idx_oom = te && strstr(te, "idxoom");
    G.idx_read_fail = te && strstr(te, "idxreadfail");
    G.fail_demote = te && strstr(te, "faildemote");
    G.open_slow = te && strstr(te, "openslow");
    G.skip_pos = te && strstr(te, "skippos");
    G.admit_hold = te && strstr(te, "admithold");
    G.stale_sent = te && strstr(te, "stalesent");
    G.set_stale = te && strstr(te, "setstale");
    G.keep_all = te && strstr(te, "keepall");
    G.set_drain_wait = te && strstr(te, "setdrainwait");
    G.late_wal = te && strstr(te, "latewal");
    G.late_bytes = te && strstr(te, "latebytes");
    G.late_append = te && strstr(te, "lateappend");
    G.old_sender = te && strstr(te, "oldsender");
    G.no_clock = te && strstr(te, "noclock");
    G.sync_by_hook = te && strstr(te, "syncbyhook");
    G.sync_late = te && strstr(te, "synclate");
    G.fetch_late = te && strstr(te, "fetchlate");
    G.no_fetch = te && strstr(te, "nofetch");
    G.fetch_hold = te && strstr(te, "fetchhold");
    G.demote_hold = te && strstr(te, "demotehold");
    G.promote_hold = te && strstr(te, "promotehold");
    G.sync_pause = te && strstr(te, "syncpause");
    G.sync_hold = te && strstr(te, "synchold");
    G.tick_stall = te && strstr(te, "tickstall");
    G.snap_dial = te && strstr(te, "snapdial");
    const char *fi = te ? strstr(te, "flipin") : NULL;
    G.flip_in = !fi                                ? 0
                : !strncmp(fi, "flipin=epoch", 12) ? FI_EPOCH
                : !strncmp(fi, "flipin=desc", 11)  ? FI_DESC
                                                   : FI_REC;
    const char *fr = te ? strstr(te, "flipraw=") : NULL;
    G.flip_raw = !fr                                  ? 0
                 : !strncmp(fr, "flipraw=ack", 11)  ? FR_ACK
                 : !strncmp(fr, "flipraw=head", 12) ? FR_HEAD
                 : !strncmp(fr, "flipraw=desc", 12) ? FR_DESC
                                                    : 0;
    G.meta_in = te && strstr(te, "metain");
    G.bulk_frame = te && strstr(te, "bulkframe");
    atomic_store(&eccold_marker_hook, cold_marker_crash); /* r8l's midcommit: cold-after-marker */
    atomic_store(&ecapply_crash_hook, cold_apply_crash);  /* cold-before-apply, cold-mid-intent, cold-mid-reencode */
    atomic_store(&ecunsettle_crash_hook, unsettle_apply_crash); /* r10-unsettle: unsettle-mid-apply */
    atomic_store(&ecunsettle_leader_crash_hook, unsettle_leader_crash); /* r10-unsettle: unsettle-after-marker */
    atomic_store(&ecsalvage_leader_crash_hook, salvage_leader_crash);   /* r14-salvage: salvage-after-marker */
    ecunsettle_env_init();
    const char *ut = getenv("TSDB_ECUNSETTLE_TEST");
    if (ut) {
        const char *tp = strstr(ut, "trigger=");
        if (tp) {
            tp += 8;
            const char *comma = strchr(tp, ',');
            size_t len = comma ? (size_t)(comma - tp) : strlen(tp);
            if (len >= sizeof utrig_path)
                len = sizeof utrig_path - 1;
            memcpy(utrig_path, tp, len);
            utrig_path[len] = '\0';
        }
        const char *am = strstr(ut, "after_marker_ms=");
        if (am)
            utrig_after_marker_ms = atoi(am + 16);
    }
    if (!leader_test_marker_hook) /* jr_cold's hook right after the append: eccold_after_append passes the COLD on */
        leader_test_marker_hook = eccold_after_append;
    if (te && strstr(te, "smallinbox"))
        G.inbox_bytes = 256u << 10;
    if (G.mutant == RM_NOINBOXBOUND)
        G.inbox_bytes = SIZE_MAX;
    G.stall_inbox = te && strstr(te, "stallinbox");
    G.apply_hold = !(te && strstr(te, "applyhold")) || (mu && !strcmp(mu, "applyholdnever")) ? 0 /* the mutant: no hold at all */
                   : (mu && !strcmp(mu, "applyholdnopervol")) ? 2 : 1;
    G.cut_links = te && strstr(te, "cutlinks");
    G.no_fence_reply = te && strstr(te, "nofencereply");
    G.plant_diverge = te && strstr(te, "plantdiverge");
    G.snap_ask = te && strstr(te, "snapask");
    G.slow_read = te && strstr(te, "slowread");
    G.slow_tick = te && strstr(te, "slowtick");
    G.late_tick = te && strstr(te, "latetick");
    G.slow_ack = te && strstr(te, "slowack");
    G.steady_send = te && strstr(te, "steadysend");
    G.steady_commit = te && strstr(te, "steadycommit");
    G.drain_hold = te && strstr(te, "drainhold");
    if (te && strstr(te, "fullafteradmit") && !G.mutant)
        G.mutant = RM_FULLAFTERADMIT;
    const char *hc = te ? strstr(te, "histcap=") : NULL; /* how many epochs REPL stores: 247 are many failovers */
    int hcap = hc ? atoi(hc + 8) : 0;
    if (hcap >= 3 && hcap <= REPLFILE_MAX_HIST) /* with fewer the log can stop at an epoch longer than one position */
        replfile_test_max_hist = (uint32_t)hcap;
    if (te && strstr(te, "spill"))
        G.spill_bytes = 64u << 10;
    if (G.mutant == RM_NOSPILL)
        G.spill_bytes = UINT64_MAX;
#endif
    G.t = t;
    snprintf(G.dir, sizeof G.dir, "%s", dir);
    (void)creport_metric_collector("tsdb_repl_peerlink_bytes_total", CREPORT_COUNTER,
                                   "Bytes sent/received/bulk on this server's replication peerlink.",
                                   repld_collect_peerlink_bytes, NULL);
}

/* The index, the history and a new core from what the volume's directory and REPL hold: at the open, and after a
 * deposed leader's engine was reopened as a replica (demote). Both are emptied and made here; rv->rec is set. Without
 * rv->mu (it reads the engine, whose buf_lock is above it): the caller lists the core under it. */
static int core_build(struct rvol *rv, bool unsure, uint64_t *log_end_out, struct repl **core_out)
{
    struct repl_epoch *segs = NULL, *hist = NULL;
    uint32_t nsegs = 0, nhist = 0;
    uint64_t first = 0;
    struct eng *db = tsdb_cvol_ref(G.t, rv->number);
    uint64_t log_end = db ? replica_log_end(db) : 0;
    int hrc = log_epochs(rv, db, &segs, &nsegs, &first);
    if (hrc == 0)
        hrc = replfile_history(&rv->st, segs, nsegs, log_end, &hist, &nhist);
    free(segs);
    if (hrc != 0) {
        say("volume %" PRIu32 ": the epoch history of %s could not be read: %s", rv->number, rv->dir, tsdb_strerror(hrc));
        tsdb_cvol_unref(&db);
        return hrc;
    }
    *log_end_out = log_end;
    /* the durable end the core starts from: below a COMMIT marker whose files are not staged (replica.c's hold), not
     * the log end. A replica killed between such a marker and its file's FETCH otherwise acknowledged its whole log at
     * the restart (once its log was verified, before its first sync): the leader took it as holding the file, its keep
     * bound passed the marker, the segment and the link the file is served from went, and the replica asked for the
     * file for the rest of the run ("it needs a snapshot"; jepsen-cluster kill, kv and classes, 2026-11-18). Its match
     * claimed positions it could not apply too. test_cluster reopenhold; mutant opennohold */
    uint64_t dur = db ? replica_durable_end(db) : 0;
    uint64_t hold = dur < log_end && G.mutant != RM_OPENNOHOLD ? dur + 1 : 0;
    /* The index is the log's alone, rebuilt whole. A deposed writer's engine writes the records it admitted before
     * the depose until demote's swap closes it, and an entry pushed after demote cleared the index, kept here below
     * the entries read from the log, left it unsorted with its first start above positions the log holds: idx_find
     * took them for trimmed, and the cut of the uncommitted tail at the new leader's ANSWER stopped the volume for good
     * ("the log does not retain a position above its applied end"; jepsen-cluster pause, 2026-11-22; test_cluster
     * deposetail, mutant demotestaleidx). The old engine is closed here (the swap waited for its writers), so nothing
     * pushes from here on: the entries read below are the only ones, in log order. */
    pthread_mutex_lock(&rv->mu);
    if (G.mutant == RM_HISTDROP && nhist > replfile_test_max_hist) { /* planted: as hist_note does */
        memmove(hist, hist + nhist - replfile_test_max_hist, replfile_test_max_hist * sizeof *hist);
        nhist = replfile_test_max_hist;
    }
    free(rv->hist); /* under rv->mu: a snapshot's or a backup's thread copies it there */
    rv->hist = hist;
    rv->nhist = rv->chist = nhist;
    if (G.mutant != RM_DEMOTESTALEIDX)
        rv->nidx = 0;
    rv->log_start = first ? first : log_end + 1;
    if (rv->log_start < 1)
        rv->log_start = 1;
    rv->idx_end = rv->log_start - 1;
    pthread_mutex_unlock(&rv->mu);
    int irc = db ? index_log(rv, db, rv->log_start, log_end) : 0;
    tsdb_cvol_unref(&db);
    if (irc != 0) {
        say("volume %" PRIu32 ": the log index of %s could not be built: %s", rv->number, rv->dir, tsdb_strerror(irc));
        return irc;
    }
    if (unsure) {
        /* The surviving slot's floor may be older than the segments this replica removed: one goes only once a floor
         * at or past its end is saved (replica_floor_saved), so the log's start proves that floor. Left below it, the
         * core refuses the log ("the log starts above the commit floor") at this open and every later one. This save
         * makes the file trusted again (replfile_save clears the flag only with led = fence); kept set, every later
         * open would take the group's epoch over its own fence again and say unsure forever. Only the start of a
         * segment proves it: with none left the start is the log's end + 1, taken from fno_next, which FNO can hold
         * above every record this replica kept (a cut lowers fno_next in memory only), so the floor is left as the
         * slot has it (the core refuses an open it cannot prove, never takes positions as committed). */
        if (first && first - 1 > rv->st.floor)
            rv->st.floor = first - 1;
        rv->st.unsure = false;
        int rc = replfile_save(rv->rf, &rv->st);
        if (rc != 0) {
            say("volume %" PRIu32 ": REPL of %s is unsure and could not be saved: %s", rv->number, rv->dir,
                tsdb_strerror(rc));
            return rc;
        }
    }
    struct repl_durable d = {.rid = rv->st.rid, .fence = rv->st.fence, .led = rv->st.led, .floor = rv->st.floor,
                             .log_start = rv->log_start, .log_end = log_end, .hold = hold, .hist = rv->hist,
                             .nhist = rv->nhist};
    /* the record's settings under rv->mu: a demote builds the core with the lock let go of, while the manager thread's
     * repld_update rewrites rv->rec whole (rec_set; a TSan race in test_cluster manystuck) */
    pthread_mutex_lock(&rv->mu);
    uint32_t lag = rv->rec.isr_lag_ms ? rv->rec.isr_lag_ms : 1000;
    uint32_t unans = rv->rec.unanswered_ms;
    int min_isr = rec_min_isr(rv); /* a later change comes with IN_META */
    uint64_t setv = rv->rec.set_version; /* the core's indexes are rv->rec's (rset.c changes both in one step) */
    pthread_mutex_unlock(&rv->mu);
    struct repl_config cfg = {.self = rv->self, .nnodes = rv->nnodes, .min_isr = min_isr,
                              .isr_lag_ticks = lag / TICK_MS, .resend_ticks = 200 / TICK_MS, .heartbeat_ticks = 1,
                              .idle_heartbeat_ticks = IDLE_HEARTBEAT_MS / TICK_MS,
                              .floor_ticks = 1000 / TICK_MS, .max_batch = 1u << 30, .window = 1u << 30,
                              .join_hold_ticks = G.mutant == RM_NOJOINHOLD ? 0 : lag / TICK_MS,
                              /* a member a promotion kept unanswered (§6.2) goes after unanswered_ms, not isr_lag */
                              .unanswered_ticks =
                                  G.mutant == RM_KEEPUNANSWERED ? 0 : (unans + TICK_MS - 1) / TICK_MS,
                              .rec_find = idx_find, .ctx = rv};
    *core_out = repl_open(&cfg, &d);
    if (*core_out)
        repl_set_version(*core_out, setv);
    rv->sync_pause_end = now_ms() + SYNC_PAUSE_MS;
    if (!*core_out) {
        say("volume %" PRIu32 ": the replication core refused the state of %s", rv->number, rv->dir);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

int repld_open(const struct cluster_vol_rec *r, const char *disk_root)
{
    if (r->nrep == 0 || r->nrep > REPL_MAX_NODES)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&G.mu);
    G.opening++;
    pthread_mutex_unlock(&G.mu);
    int opening = 1;
    if (links_up(r) != 0) {
        opening_done();
        return TSDB_ERR_INVALID;
    }
    struct rvol *rv = calloc(1, sizeof *rv);
    if (!rv) {
        opening_done();
        return TSDB_ERR_NOMEM;
    }
    rv->number = r->number;
    rv->rec_push = r->push;
    rec_set(rv, r);
    const char *root = (disk_root && *disk_root) ? disk_root : G.dir;
    snprintf(rv->disk_root, sizeof rv->disk_root, "%s", root);
    snprintf(rv->dir, sizeof rv->dir, "%s/v%" PRIu32, rv->disk_root, r->number);
    rv->self = node_index(rv, G.self);
    rv->nnodes = (int)r->nrep;
    pthread_mutex_init(&rv->mu, NULL);
    tsdb_cond_init_mono(&rv->cv);
    tsdb_cond_init_mono(&rv->in_space);
    rv->ops = (struct jr_ops){.ctx = rv, .ship = op_ship, .ship_wait = op_ship_wait, .admit = op_admit,
                              .admit_probe = op_admit_probe, .read_probe = op_read_probe, .bytes = op_bytes,
                              .synced = op_synced};
    int dfd = open(rv->dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    bool torn = false;
    int rc = dfd < 0 ? TSDB_ERR_IO : replfile_load(dfd, &rv->rf, &rv->st, &torn);
    if (dfd >= 0)
        close(dfd);
    if (rc != 0 || rv->self < 0) {
        say("volume %" PRIu32 ": REPL of %s: %s", r->number, rv->dir, rc ? tsdb_strerror(rc) : "not a replica here");
        goto fail;
    }
    bool unsure = rv->st.unsure && G.mutant != RM_UNSUREIGNORED;
    if (unsure) {
        /* fence, led, floor and log start are not trusted (replfile.h): the group's epoch stands in for fence and
         * led (this replica never leads the epoch it may have led, and refuses everything older), the floor is
         * the engine's to find again from the leader's commit point, the log start from the segments. Saved below,
         * once the segments have said where the log starts. */
        uint64_t e = rv->st.fence > r->epoch ? rv->st.fence : r->epoch;
        rv->st.fence = rv->st.led = e;
    }
    pthread_mutex_lock(&G.mu);
    int room = G.nvols < CLUSTER_REPORT_VOLS;
    pthread_mutex_unlock(&G.mu);
    if (!room) { /* before the open: an engine without a driver would stay open, and every retry be refused */
        say("volume %" PRIu32 ": not opened: this node drives %d volumes already", r->number, CLUSTER_REPORT_VOLS);
        rc = TSDB_ERR_NOMEM;
        goto fail;
    }
    replica_caps_next(rv);
    rc = tsdb_cvol_open(G.t, r->number, rv->dir, true, floor_told(rv, rv->st.floor));
    if (rc != 0) {
        say("volume %" PRIu32 ": the open of %s failed: %s", r->number, rv->dir, tsdb_strerror(rc));
        goto fail;
    }
    if (G.open_slow) { /* a fault for tests: the engine is routable, the manager does not call the volume open yet */
        say("volume %" PRIu32 ": engine open, 3 s before the volume counts as open (openslow)", r->number);
        sleep(3);
    }
    uint64_t log_end = 0;
    rc = core_build(rv, unsure, &log_end, &rv->core); /* the thread is not started: nothing else reads rv->core */
    if (rc != 0) {
        cvol_close(r->number);
        goto fail;
    }
    rv->epoch = repl_epoch(rv->core);
    /* what the line below logs, read before the thread starts: from then on rv->st and log_start are its (under mu) */
    uint64_t said_start = rv->log_start, said_floor = rv->st.floor, said_fence = rv->st.fence;
    rv->open_ms = now_ms(); /* before it is listed: repld_unreachable reads it from the list */
    pthread_mutex_lock(&G.mu);
    room = G.nvols < CLUSTER_REPORT_VOLS; /* checked before the open; repld_open runs on the manager thread only */
    if (room) {
        G.vols[G.nvols++] = rv;
        rv->refs = 1; /* the listing's: given back by repld_close_end */
    }
    pthread_mutex_unlock(&G.mu);
    if (opening) {
        opening = 0;
        opening_done();
    }
    if (!room || pthread_create(&rv->th, NULL, vol_main, rv) != 0) {
        say("volume %" PRIu32 ": no driver thread", r->number);
        if (room) {
            pthread_mutex_lock(&rv->mu);
            vol_fail(rv, "no driver thread"); /* listed but not started: reported failed, closed at stop */
            pthread_mutex_unlock(&rv->mu);
            tsdb_volume_quiesce(G.t, r->number);
        } else {
            cvol_close(r->number);
            goto fail;
        }
        return TSDB_ERR_NOMEM;
    }
    rv->started = 1;
    post(rv, IN_META, 0, NULL, 0);
    say("volume %" PRIu32 ": replica %d of %d, log %" PRIu64 "..%" PRIu64 ", floor %" PRIu64 ", fence %" PRIu64,
        r->number, rv->self, rv->nnodes, said_start, log_end, said_floor, said_fence);
    return 0;
fail:
    if (opening) {
        opening = 0;
        opening_done();
    }
    if (rv->rec_short) /* counted by rec_set above; a listed driver gives it back in repld_close_end */
        __atomic_add_fetch(&G.nshort, -1, __ATOMIC_RELEASE);
    if (rv->isr_full)
        __atomic_add_fetch(&G.nfull_isr, -1, __ATOMIC_RELEASE);
    vol_free(rv); /* never listed, no thread: nothing else holds it (the core and index of a failed core_build too) */
    return rc ? rc : TSDB_ERR_INVALID;
}

void repld_update(const struct cluster_vol_rec *r)
{
    struct rvol *rv = vol_find(r->number);
    if (!rv)
        return;
    pthread_mutex_lock(&G.mu);
    G.opening++;
    pthread_mutex_unlock(&G.mu);
    links_up(r);
    pthread_mutex_lock(&rv->mu);
    if (r->push < rv->rec_push) { /* an engine opened with a newer one while this was on its way */
        pthread_mutex_unlock(&rv->mu);
        opening_done();
        vol_put(rv);
        return;
    }
    rv->rec_push = r->push;
    int changed = r->epoch != rv->rec.epoch || r->isr_version != rv->rec.isr_version || r->leader != rv->rec.leader ||
                  r->min_isr != rv->rec.min_isr; /* a conversion changes this one alone */
    int ret_changed = r->repl_retain_down_gb != rv->rec.repl_retain_down_gb ||
                      r->repl_retain_s != rv->rec.repl_retain_s || r->repl_retain_mb != rv->rec.repl_retain_mb ||
                      r->nrep != rv->rec.nrep || r->nisr != rv->rec.nisr;
    for (uint32_t i = 0; !ret_changed && i < r->nrep && i < META_REPLICAS_MAX; i++)
        if (r->rep[i].node != rv->rec.rep[i].node || r->rep[i].state != rv->rec.rep[i].state ||
            r->rep[i].hold_until_ms != rv->rec.rep[i].hold_until_ms)
            ret_changed = 1;
    if (rset_change(rv, r)) /* another set version: kept for the volume's thread (rset.c) */
        changed = 1;
    if (G.tick_stall && changed && tick_stalled())
        say("test: volume %" PRIu32 ": the record of epoch %" PRIu64 " came while the ticks are held", rv->number,
            r->epoch);
    if (ret_changed) {
        rv->ret_dirty = 1;
        pthread_cond_signal(&rv->cv);
    }
    pthread_mutex_unlock(&rv->mu);
    opening_done();
    if (changed)
        post(rv, IN_META, 0, NULL, 0);
    vol_put(rv);
}

void repld_fence(void *arg, uint32_t v, uint64_t fence, uint32_t from)
{
    (void)arg;
    struct rvol *rv = vol_find(v);
    if (rv && fence)
        post(rv, IN_FENCE, from, &fence, sizeof fence);
    vol_put(rv);
}

void repld_volcmd(void *arg, const struct cluster_volcmd *c, uint32_t from)
{
    (void)arg;
    struct rvol *rv = vol_find(c->volume);
    if (rv)
        post(rv, IN_CMD, from, c, sizeof *c);
    vol_put(rv);
}

int repld_isr_short(uint32_t v)
{
    if (!__atomic_load_n(&G.nshort, __ATOMIC_ACQUIRE))
        return 0; /* no volume is short: the common case, with no lock on the path of every write */
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    pthread_mutex_lock(&rv->mu);
    int s = rv->mode == M_WRITER && !rv->failed && isr_short_locked(rv);
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    return s;
}

int repld_full(uint32_t v)
{
    if (!disks_any_full() && !cluster_self_full() && !__atomic_load_n(&G.nfull_isr, __ATOMIC_ACQUIRE))
        return 0; /* neither any local disk, this server, nor any ISR peer is FULL: zero-lock fast path */
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    pthread_mutex_lock(&rv->mu);
    int f = rv->mode == M_WRITER && !rv->failed && vol_full_locked(rv);
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    return f;
}

int repld_vol_full(uint32_t v)
{
    if (repld_full(v))
        return 1;
    return vol_local_full(v);
}

void repld_note_full_refusal(uint32_t v)
{
    atomic_fetch_add_explicit(&G.full_refusals_total, 1, memory_order_relaxed);
    struct rvol *rv = vol_find(v);
    if (rv) {
        atomic_fetch_add_explicit(&rv->full_refusals, 1, memory_order_relaxed);
        vol_put(rv);
    }
}

uint64_t repld_full_refusals(uint32_t v)
{
    if (v == UINT32_MAX || v == TSDB_VOL_ANY)
        return atomic_load_explicit(&G.full_refusals_total, memory_order_relaxed);
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    uint64_t n = atomic_load_explicit(&rv->full_refusals, memory_order_relaxed);
    vol_put(rv);
    return n;
}

int repld_full_after_admit(void)
{
#ifdef TSDB_TEST_HOOKS
    return G.mutant == RM_FULLAFTERADMIT;
#else
    return 0;
#endif
}

unsigned repld_isr_requests(struct cluster_isr_req *out, unsigned max)
{
    struct rvol *vs[CLUSTER_REPORT_VOLS];
    pthread_mutex_lock(&G.mu);
    uint32_t nv = G.nvols;
    memcpy(vs, G.vols, nv * sizeof *vs);
    for (uint32_t i = 0; i < nv; i++)
        vs[i]->refs++; /* a driver repld_close_end unlists meanwhile is freed only by the vol_put below */
    pthread_mutex_unlock(&G.mu);
    unsigned n = 0;
    /* from where the last report stopped: with more requests than one heartbeat carries (CLUSTER_REPORT_ISR) every
     * volume gets its turn, not the same first ones until they apply (r3d-isr review L4) */
    uint32_t rot = nv ? __atomic_load_n(&G.isr_rot, __ATOMIC_RELAXED) % nv : 0, i;
    for (i = 0; i < nv && n < max; i++) {
        struct rvol *rv = vs[(rot + i) % nv];
        pthread_mutex_lock(&rv->mu);
        const struct repl_vmeta *q = &rv->isr_req;
        if (rv->isr_want && (q->epoch != rv->rec.epoch || q->isr_version != rv->rec.isr_version))
            rv->isr_want = 0; /* the record moved: the core asks again if it still wants a change */
        if (rv->isr_want && !rv->failed && rv->core) {
            struct cluster_isr_req *o = &out[n];
            memset(o, 0, sizeof *o);
            o->volume = rv->number;
            o->epoch = q->epoch;
            o->isr_version = q->isr_version;
            o->commit = repl_commit(rv->core);
            o->commit_epoch = repl_commit_epoch(rv->core);
            for (uint32_t k = 0; k < rv->rec.nrep && k < META_REPLICAS_MAX; k++)
                if (q->isr & (1u << k)) {
                    o->node[o->nisr] = rv->rec.rep[k].node;
                    o->rid[o->nisr++] = q->rid[k];
                }
            n++;
        }
        pthread_mutex_unlock(&rv->mu);
    }
    for (uint32_t k = 0; k < nv; k++)
        vol_put(vs[k]);
    if (n == max)
        __atomic_store_n(&G.isr_rot, (rot + i) % nv, __ATOMIC_RELAXED);
    return n;
}

unsigned repld_unreachable(struct cluster_unreach *out, unsigned max, uint32_t after_ms)
{
    struct rvol *vs[CLUSTER_REPORT_VOLS];
    pthread_mutex_lock(&G.mu);
    uint32_t nv = G.nvols;
    memcpy(vs, G.vols, nv * sizeof *vs);
    for (uint32_t i = 0; i < nv; i++)
        vs[i]->refs++; /* a driver repld_close_end unlists meanwhile is freed only by the vol_put below */
    pthread_mutex_unlock(&G.mu);
    uint64_t now = now_ms();
    struct unreach_seen {
        uint32_t node;
        uint64_t last; /* the latest message from it on any volume */
    } seen_stk[64];
    struct unreach_seen *seen = seen_stk;
    unsigned ns = 0, seen_cap = 64;
    for (uint32_t i = 0; i < nv; i++) {
        struct rvol *rv = vs[i];
        pthread_mutex_lock(&rv->mu);
        /* a thread that has not looped for STALL_MS is stopped with its process or not yet back from it: its peers'
         * silence is its own (vol_main) */
        int stalled = G.mutant != RM_STALLCATCHUP && now > rv->loop_ms + STALL_MS;
        for (uint32_t k = 0; !rv->failed && !stalled && k < rv->rec.nrep && k < REPL_MAX_NODES; k++) {
            if ((int)k == rv->self || rv->rec.rep[k].learner)
                continue;
            uint64_t last = rv->peer[k].heard_ms ? rv->peer[k].heard_ms : rv->open_ms;
            if (G.mutant != RM_STALLCATCHUP && rv->resumed_ms > last)
                last = rv->resumed_ms;
            unsigned j = 0;
            while (j < ns && seen[j].node != rv->rec.rep[k].node)
                j++;
            if (j == ns) {
                if (ns == seen_cap) {
                    unsigned ncap = seen_cap * 2;
                    struct unreach_seen *ns_arr =
                        seen == seen_stk ? malloc((size_t)ncap * sizeof *ns_arr)
                                         : realloc(seen, (size_t)ncap * sizeof *ns_arr);
                    if (ns_arr) {
                        if (seen == seen_stk)
                            memcpy(ns_arr, seen_stk, (size_t)ns * sizeof *ns_arr);
                        seen = ns_arr;
                        seen_cap = ncap;
                    }
                }
                if (ns < seen_cap)
                    seen[ns++] = (struct unreach_seen){rv->rec.rep[k].node, last};
            } else if (last > seen[j].last) {
                seen[j].last = last;
            }
        }
        pthread_mutex_unlock(&rv->mu);
    }
    for (uint32_t i = 0; i < nv; i++)
        vol_put(vs[i]);
    unsigned n = 0;
    for (unsigned j = 0; j < ns && n < max; j++) {
        uint64_t age = now > seen[j].last ? now - seen[j].last : 0;
        if (age >= after_ms)
            out[n++] = (struct cluster_unreach){seen[j].node, (uint32_t)(age > UINT32_MAX ? UINT32_MAX : age)};
    }
    if (seen != seen_stk)
        free(seen);
    return n;
}

int repld_failed(uint32_t v)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    pthread_mutex_lock(&rv->mu);
    int f = rv->failed;
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    return f;
}

static int leading_locked(struct rvol *rv, uint64_t *epoch)
{
    int l = rv->mode == M_WRITER && !rv->failed && rv->core && repl_is_leader(rv->core);
    if (!l && rv->mode == M_PROMOTING && !rv->failed && rv->core && G.mutant != RM_PROMOTENONE)
        l = 2; /* named the leader, not the writer yet: the group must not take it for deposed (review F3) */
    if (l && epoch)
        *epoch = rv->mode == M_PROMOTING ? rv->epoch : repl_epoch(rv->core);
    return l;
}

int repld_led(uint32_t v, uint64_t *epoch, uint64_t *beat)
{
    struct rvol *rv = vol_find(v);
    if (beat)
        *beat = 0;
    if (!rv)
        return -1;
    uint64_t e = 0;
    pthread_mutex_lock(&rv->mu);
    int l = leading_locked(rv, &e);
    if (beat)
        *beat = led_beat_locked(rv);
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    if (l && epoch)
        *epoch = e;
    return l;
}

int repld_leading(uint32_t v, uint64_t *epoch) { return repld_led(v, epoch, NULL); }

int repld_led_report(uint32_t v, uint64_t *epoch, uint64_t beat_ns, int failed)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return -1;
    uint64_t e = 0;
    pthread_mutex_lock(&rv->mu);
    int l = leading_locked(rv, &e);
    if (beat_ns && (l != 1 || failed)) {
        rv->led_beat_ns = 0;
    } else if (beat_ns && (!rv->led_beat_ns || rv->led_beat_epoch != e)) {
        rv->led_beat_ns = beat_ns;
        rv->led_beat_epoch = e;
    }
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    if (l && epoch)
        *epoch = e;
    return l;
}

int repld_log_bounds(uint32_t v, uint64_t *log_start, uint64_t *log_end)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return -1;
    pthread_mutex_lock(&rv->mu);
    int rc = -1;
    if (!rv->failed && rv->core) {
        if (log_start)
            *log_start = rv->log_start ? rv->log_start : 1;
        if (log_end)
            *log_end = repl_durable_end(rv->core);
        rc = 0;
    }
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    return rc;
}

int repld_engine_failed(uint32_t v, const char *msg)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    pthread_mutex_lock(&rv->mu);
    int first = !rv->failed;
    vol_fail(rv, msg && msg[0] ? msg : "the engine failed"); /* deposes a writer before the quiesce hides its engine */
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    if (first && G.mutant != RM_NOQUIESCE)
        tsdb_volume_quiesce(G.t, v); /* clients get UNAVAILABLE and go to the volume's next leader */
    return 1;
}

int repld_disk_down(uint32_t v, const char *why)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return 0;
    pthread_mutex_lock(&rv->mu);
    int first = !rv->failed;
    vol_fail(rv, why && why[0] ? why : "disk probe DOWN"); /* deposes any writer without blocking on stuck I/O */
    pthread_mutex_unlock(&rv->mu);
    vol_put(rv);
    if (first) {
        if (G.mutant != RM_NOQUIESCE)
            tsdb_volume_quiesce(G.t, v); /* new requests get UNAVAILABLE / MOVED immediately */
        cluster_beat_soon(); /* report CL_HEALTH_LOCAL_FAULT and CL_ROLE_NONE at once for failover */
    }
    return 1;
}

static int close_fn(void *ctx, struct eng **old, struct eng **neu)
{
    (void)ctx;
    eng_close(*old); /* its error is the failure the driver stopped the volume on (or an open it never finished) */
    *old = NULL;
    *neu = NULL;
    return 0;
}

/* Closes volume v's engine and leaves its slot free for a later tsdb_cvol_open. */
static void cvol_close(uint32_t v)
{
    (void)tsdb_cvol_replace(G.t, v, close_fn, NULL, CVOL_NONE); /* TSDB_ERR_IO by contract: closed, nothing new */
}

int repld_close(uint32_t v)
{
    int rc = repld_close_end(v, NULL);
    if (G.mutant != RM_SNAPCLOSEKEEP)
        rsnap_closed(v); /* nothing ticks its snapshot jobs any more */
    repld_prune_links();
    return rc;
}

int repld_close_end(uint32_t v, struct repld_end *end)
{
    if (end)
        *end = (struct repld_end){.pos = REPLD_END_UNKNOWN};
    pthread_mutex_lock(&G.mu);
    struct rvol *rv = NULL;
    for (uint32_t i = 0; i < G.nvols && !rv; i++)
        if (G.vols[i]->number == v) {
            rv = G.vols[i];
            memmove(&G.vols[i], &G.vols[i + 1], (G.nvols - i - 1) * sizeof G.vols[0]);
            G.nvols--;
        }
    pthread_mutex_unlock(&G.mu);
    if (rv) {
        pthread_mutex_lock(&rv->mu);
        rv->stop = 1;
        pthread_cond_signal(&rv->cv);
        pthread_cond_broadcast(&rv->in_space);
        pthread_mutex_unlock(&rv->mu);
        struct eng *sdb = tsdb_cvol_ref(G.t, v);
        if (sdb)
            eng_replica_stop(sdb);
        tsdb_cvol_unref(&sdb);
        if (rv->started)
            pthread_join(rv->th, NULL);
        rv->started = 0;
        struct eng *db = tsdb_cvol_ref(G.t, v);
        if (db && rv->mode == M_WRITER)
            eng_leader_depose(db);
        tsdb_cvol_unref(&db);
        pthread_mutex_lock(&rv->mu);
        if (rv->rec_short)
            __atomic_add_fetch(&G.nshort, -1, __ATOMIC_RELEASE);
        rv->rec_short = 0;
        if (rv->isr_full)
            __atomic_add_fetch(&G.nfull_isr, -1, __ATOMIC_RELEASE);
        rv->isr_full = 0;
        /* the driver is joined: nothing appends from here on, so this end is the one the install compares with
         * (repld_end_refuses; snap_install also enforces P >= keep.floor from REPL on disk) */
        if (end)
            log_end_of(rv, end);
        pthread_mutex_unlock(&rv->mu);
        say("volume %" PRIu32 ": driver stopped (the replica is closed)", v);
    }
    stagepool_drain_vol(v);
    cvol_close(v);
    retain_forget(v);
    /* The listing's reference (repld_open) is given back here, and rv is freed with what it owns by the last vol_put.
     * Who else may hold it: its own thread (joined above), the engine's jr_ops hooks (ctx = rv: cvol_close has closed
     * the engine, so no write, ship or admit runs on it any more), and every vol_find holder (link threads posting
     * frames and bulk files, the cluster thread's fence, volcmd and update, workers asking repld_leading or
     * repld_isr_short, the heartbeat's report copies, the snapshot worker's src_req and install, which calls this
     * through cvol_install): each keeps its own reference until it is done, so whichever of them comes last frees rv.
     * Unlisted, it is never found again; a new open of the volume makes a new rvol. Before this an unlisted driver was
     * never freed: every snapshot install and every closed replica (repld_close) leaked its core, index and REPL. */
    vol_put(rv);
    return 0;
}

/* repld_close_failed and repld_stop read G.vols without references: safe only because they run after cvol_stop, when
 * the manager is joined and no repld_close_end can unlist and free a driver under them (b3c7024e frees drivers) */
void repld_close_failed(void)
{
    pthread_mutex_lock(&G.mu);
    uint32_t n = G.nvols;
    pthread_mutex_unlock(&G.mu);
    for (uint32_t i = 0; i < n; i++)
        if (repld_failed(G.vols[i]->number) && !G.vols[i]->started)
            cvol_close(G.vols[i]->number);
}

void repld_wake_vol(uint32_t v)
{
    struct rvol *rv = vol_find(v);
    if (!rv)
        return;
    post(rv, IN_WAKE, 0, NULL, 0);
    vol_put(rv);
}

void repld_end_waits(void)
{
    for (uint32_t i = 0;; i++) { /* the manager may still unlist a volume: one passed over is found by the next call */
        pthread_mutex_lock(&G.mu);
        const bool more = i < G.nvols;
        const uint32_t vol = more ? G.vols[i]->number : 0;
        pthread_mutex_unlock(&G.mu);
        if (!more)
            break;
        struct eng *db = tsdb_cvol_ref(G.t, vol);
        if (db && eng_jr(db)) /* a leader's */
            eng_leader_depose(db);
        tsdb_cvol_unref(&db);
    }
}

void repld_stop(void)
{
    creport_metric_collector_del("tsdb_repl_peerlink_bytes_total");
    pthread_mutex_lock(&G.mu);
    uint32_t n = G.nvols;
    pthread_mutex_unlock(&G.mu);
    for (uint32_t i = 0; i < n; i++) {
        struct rvol *rv = G.vols[i];
        pthread_mutex_lock(&rv->mu);
        rv->stop = 1;
        pthread_cond_signal(&rv->cv);
        pthread_cond_broadcast(&rv->in_space);
        pthread_mutex_unlock(&rv->mu);
        struct eng *sdb = tsdb_cvol_ref(G.t, rv->number);
        if (sdb)
            eng_replica_stop(sdb);
        tsdb_cvol_unref(&sdb);
        if (rv->started)
            pthread_join(rv->th, NULL);
        rv->started = 0;
        struct eng *db = tsdb_cvol_ref(G.t, rv->number);
        if (db && rv->mode == M_WRITER && G.mutant != RM_STOPNODEPOSE && !G.late_wal)
            eng_leader_depose(db); /* nothing waits for a commit point that no longer moves */
        tsdb_cvol_unref(&db);
    }
#ifdef TSDB_TEST_HOOKS
    utrig_join();
#endif
    rsnap_quiesce(); /* the snapshot worker sends on the links: stopped before they go */
    retain_reset();
    /* Wait for any unlocked plink_send/plink_sendv (e.g. op_bytes on a writer thread) before freeing the links. */
    atomic_store_explicit(&pl_stopping, 1, memory_order_seq_cst);
    while (atomic_load_explicit(&pl_inflight, memory_order_seq_cst) != 0)
        sched_yield();
    /* the cluster thread is stopped (tsdbd stops it first): nothing hands a socket to the peerlink any more */
    if (G.pl) {
        cluster_set_peerlink(NULL);
        peerlink_free(G.pl);
        G.pl = NULL;
    }
    pthread_mutex_lock(&G.mu);
    free(G.nodes);
    G.nodes = NULL;
    G.nn = 0;
    G.nodes_cap = 0;
    pthread_mutex_unlock(&G.mu);
    stagepool_stop();
    /* after the links: their threads call rsnap_frame and rsnap_bin_* until peerlink_free has joined them */
    for (uint32_t i = 0; i < n; i++)
        rsnap_stop(G.vols[i]);
    /* `stop`, set under each volume's mu above, keeps the engine's hooks (op_bytes, op_ship) off the freed links */
    if (G.late_wal)
        nanosleep(&(struct timespec){2, 500000000}, NULL);
}
