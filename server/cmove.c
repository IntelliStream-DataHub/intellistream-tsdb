/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Replica moves, the Raft leader's side (R4 plan D10, D11; design-cluster.md 3.2; cluster_int.h). Runs on the cluster
 * thread only, like the rest of cluster.c's state.
 *
 * `tsdb cluster volume move PEER V --log --from A --to B` (cmove_admin): A a member of V, B UP, heard, allowed volumes
 * and not a member, no move of V running. It proposes REPLICA_ADD(V, epoch, B, a fresh rid, replaces = A) and answers
 * at once: the move runs in the background. The record is the move's state: B's `replaces` says which member it moves
 * in for, so a new Raft leader resumes every move it finds there (cmove_duty), and the REMOVE of A that ends it puts B
 * into A's slot of rep[] (meta.c), so moving rep[0] keeps the preferred leader's slot and no balance transfer follows.
 *
 * The steps (cmove_duty, every round, each retried every second while its condition holds; a step whose basis moved,
 * a new epoch or ISR, is recomputed from the record at the next round):
 *   1. catch-up: B fills as a learner (the driver's, a snapshot when the leader's early segments are gone) until the
 *      volume leader asks for it in the ISR. Meanwhile the duty notes the ISR's size (`min_isr`): the size before B
 *      joined. A Raft leader that resumes a move after B joined never saw it and takes the replication factor (the
 *      members but B).
 *   2. transfer: when A leads the volume, a planned transfer first (D15; ctransfer.c) to a good ISR member: rep[0] when
 *      that is neither side of the move, else B (which takes rep[0]'s slot at the end, so no balance transfer follows),
 *      else any other good ISR member, preferring UP over DRAINING; if none is in the ISR, wait and take back any
 *      earlier leave order (wait_with_out).
 *   3. shrink: VOLCMD DROP_MEMBER{V, epoch, A, arg = term << 8 | min_isr} to the volume leader, whose driver calls
 *      repl_leave (rset.c; D11): the core asks for the ISR without A through its own ISR requests (only the leader
 *      changes the ISR, C11), and only while that keeps min_isr members, and never asks for A again. So the move never
 *      lowers the number of in-sync copies below what the volume had before B joined. A third copy that is lost for good
 *      meanwhile is not waited for (shrink_min; Specular's D-18, test_cluster movethirddead, movethirdfault): only
 *      another move can replace it, and a volume has one at a time. A damaged one is made anew by cheal.c while the move
 *      waits (movethirddamaged).
 *   4. remove: once A is out of the ISR, REPLICA_REMOVE(V, epoch, A); A's server removes its directory (r4-setchg).
 * `--cancel` before A left the ISR (or a repeat `--cancel` / `--cancel --force` while a cancel is already running, even
 * if A temporarily left the ISR on an in-flight shrink) runs the same steps with B in A's place (B shrunk out first when
 * it joined, then REPLICA_REMOVE of B) and sends DROP_MEMBER with node 0 (repl_leave(-1)), so A is not left `leaving`. A cancel lives
 * in this Raft leader's memory: a new one resumes the move forwards (the operator cancels again). The volume's leader
 * does remember whom it was told to drop, B for a cancel, and never asks a leaving member back into the ISR. So a Raft
 * leader that resumes a move whose B is not in the ISR says every second that nobody leaves, or the move would wait for
 * B for ever (Specular's D-36, test_cluster moveforget).
 * A cancel gives way when it can not end: B is in the ISR and A is not, and A's copy is lost (copy_lost: its server is
 * out of the cluster, or the copy has failed). A does not come back, so the ISR without B never has its old size again,
 * and B is the copy to keep. The move then goes on and removes A (Specular's D-38, test_cluster movecanceldead,
 * movecancelfault).
 * B's copy can be reset while it fills (a damaged one is, by cheal.c): the move goes on with the new copy.
 * No step of a move or of its cancel takes a good copy out of the volume, or gives the lead from a good copy to a
 * damaged one, before enough good copies are in the ISR without it (keep_out): that many members in sync says nothing
 * when the copy that stays is the damaged one. Asked at every step up to the REMOVE, from the reports of that moment.
 * A copy that left the ISR already is let back in. What ends the wait: the damaged copy leaves the ISR (wait_with_out)
 * and is reset (cheal.c, with the good copy in place), and the move goes on with the new one; or, where too few good
 * copies are there to reset it, the operator (Specular's D-43, test_cluster movelastgood, movelastmin; mutant
 * movelastgood). A copy is good or not by one rule for this file, the transfer and the healing (cl_copy_good): most
 * moves come from a drain, and a copy on the drained server that counted here only made the move wait for a transfer
 * and a reset that never came (test_cluster movelastdrain, movedrainmin; mutants transferuponly, healuponly).
 * The last good copy on a server that is OUT but still runs (`node out` of a live server) stays too, but does not lead
 * again: clients are sent to no such server, and a volume with one bad granule would be away for the whole time of a
 * rebuild. The move waits, STATUS says that a start of the server brings it back, and a cancel, which could only
 * leave the volume there, is dropped (test_cluster movelastout; mutant moveoutlost).
 * A cancel waits as well while the ISR without a good b would be below min_isr (shrink_min; test_cluster movecancelmin,
 * mutant movecancelsmall). `--cancel --force` is the operator's word that it may (movecancelforce).
 *
 * Where a copy has failed (g_bads, place.h; Specular's D-41): a new copy that fails (LOCAL_FAULT) while its server stays up
 * ends its move, and the volume is planned again. Nothing in the record says where it failed, and the planner took the
 * same server again and again. So the pair is noted here when such a move is cancelled, and when a move has taken a
 * volume off a copy that has failed (the balancer would bring it back). The planner and the balancer read the table;
 * an operator's move goes where it is told to. The table is this Raft leader's own and starts empty with each term.
 *
 * Crash points (crashpt.h): move-added when this Raft leader first sees the move's REPLICA_ADD applied, move-shrunk
 * when it first sees A out of the ISR, before its REMOVE is proposed.
 *
 * Mutants (TSDB_CLUSTER_MUTANT, test_cluster move*): moveshrinkfirst (DROP_MEMBER before B joined, with one fewer
 * in-sync copy allowed for the slot B is to fill: the core's own min_isr check would otherwise hold it back), movenoreplaces
 * (only moves this Raft leader started are driven: the record's `replaces` is forgotten after an election),
 * moveremovebeforeshrink (REMOVE of A while it is in the ISR: meta refuses it), moveleaderfirst (REMOVE of the
 * leader's replica without a transfer: refused by meta), movenominisr (DROP_MEMBER with min_isr 0), movekeepleave (a
 * resumed move does not say that nobody leaves), movekeepcancel (a cancel never gives way), movekeeplost (the shrink
 * waits for a copy that is lost for good), movelastgood (nobody asks whether the copies that stay are good), moveoutlost
 * (the copy on a server that is OUT is lost as soon as the server is not heard), movecancelsmall (a cancel gives up a
 * good new copy although the ISR falls below min_isr), movetargetfixed (transfer_target ignores ISR membership and
 * health, picking only rep[0] or the other side of the move: Specular's D-47), movetransferkeepleave (a transfer that
 * waits with no target in the ISR does not tell the volume leader that nobody leaves: Specular's D-47 on 1/2 copies),
 * movecancelkeepleave (a cancel does not immediately send DROP_MEMBER(0) to clear an earlier leave order: Specular's
 * D-47), movetransferdamaged (transfer_target ignores copy health while keep_out still checks it: Specular's D-48),
 * moveresetkeepleave (resetting B does not clear m->mine so ST_CATCHUP leaves an earlier DROP_MEMBER(A) on the volume
 * leader).
 *
 * A move this Raft leader proposed is in g_mv before its REPLICA_ADD applies: until the record shows it (`seen`) the
 * duty does not take a record without it for the move's end, and after ADD_WAIT_NS unseen the entry goes as "not
 * applied" (refused by meta, or lost with a Raft leader), counted neither done nor cancelled (review F2).
 *
 * TSDB_CMOVE_TEST (tests only, comma-separated): duty_at_propose=1 runs the duty right after the admin op proposes the
 * ADD, so the round before the ADD applies is never missed (test_cluster move*); cancel_lose_leave=1 sends a cancel's
 * REMOVE without its DROP_MEMBER(0), as if that frame were lost (test_cluster movecancel: the volume leader must stop
 * the old member `leaving` from the record alone); hold_remove=PATH holds the last step, the REMOVE (a cancel's of the
 * new member too), while PATH exists (test_cluster moveforget, movelastgood); hold_shrink=PATH, last, holds the shrink
 * step while PATH exists (test_cluster movelag).
 *
 * The test hook TSDB_CLUSTER_TEST vol_trace=1 (cmove_trace) appends a line to <state-dir>/voltrace for every applied
 * entry that changed a replicated volume's set, epoch, leader or ISR: the test follows every committed record.
 */
#include <inttypes.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../client/tsdb_crypto.h"
#include "cluster_int.h"
#include "crashpt.h"
#include "place.h"

#define MS UINT64_C(1000000)
#define STEP_NS (1000 * MS) /* each step's command or proposal again while its condition holds */
#define ADD_WAIT_NS (10000 * MS) /* a proposed move whose ADD the record has not shown by then was not applied */

enum {
    MM_NONE = 0,
    MM_SHRINKFIRST,
    MM_NOREPLACES,
    MM_REMOVEBEFORESHRINK,
    MM_LEADERFIRST,
    MM_NOMINISR,
    MM_KEEPLEAVE,
    MM_KEEPCANCEL,
    MM_KEEPLOST,
    MM_LASTGOOD,
    MM_OUTLOST,
    MM_CANCELSMALL,
    MM_TARGETFIXED,
    MM_TRANSFERKEEPLEAVE,
    MM_CANCELKEEPLEAVE,
    MM_TRANSFERDAMAGED,
    MM_RESETKEEPLEAVE
};
static int mv_mutant(void)
{
#ifdef TSDB_TEST_HOOKS
    static int m = -1; /* the cluster thread's */
    if (m < 0) {
        const char *e = getenv("TSDB_CLUSTER_MUTANT");
        m = !e                                     ? MM_NONE
            : !strcmp(e, "moveshrinkfirst")        ? MM_SHRINKFIRST
            : !strcmp(e, "movenoreplaces")         ? MM_NOREPLACES
            : !strcmp(e, "moveremovebeforeshrink") ? MM_REMOVEBEFORESHRINK
            : !strcmp(e, "moveleaderfirst")        ? MM_LEADERFIRST
            : !strcmp(e, "movenominisr")           ? MM_NOMINISR
            : !strcmp(e, "movekeepleave")          ? MM_KEEPLEAVE
            : !strcmp(e, "movekeepcancel")         ? MM_KEEPCANCEL
            : !strcmp(e, "movekeeplost")           ? MM_KEEPLOST
            : !strcmp(e, "movelastgood")           ? MM_LASTGOOD
            : !strcmp(e, "moveoutlost")            ? MM_OUTLOST
            : !strcmp(e, "movecancelsmall")        ? MM_CANCELSMALL
            : !strcmp(e, "movetargetfixed")        ? MM_TARGETFIXED
            : !strcmp(e, "movetransferkeepleave")  ? MM_TRANSFERKEEPLEAVE
            : !strcmp(e, "movecancelkeepleave")    ? MM_CANCELKEEPLEAVE
            : !strcmp(e, "movetransferdamaged")    ? MM_TRANSFERDAMAGED
            : !strcmp(e, "moveresetkeepleave")     ? MM_RESETKEEPLEAVE
                                                   : MM_NONE;
        if (m != MM_NONE)
            cl_say("MUTANT %s (tests only)", e);
    }
    return m;
#else
    return MM_NONE;
#endif
}

enum { ST_CATCHUP = 0, ST_TRANSFER, ST_SHRINK, ST_REMOVE };
static const char *const step_name[] = {"catch-up", "transfer", "shrink", "remove"};

struct mv {
    uint32_t vol, a, b; /* moving from a to b */
    uint64_t rid;       /* b's instance */
    uint32_t min_isr;   /* the ISR's size before b joined (have_min: known) */
    int have_min, joined, mine, cancel, said_added, said_shrunk, said_lost, said_wait, step;
    int force;    /* a cancel that may leave fewer than min_isr members in the ISR (`--cancel --force`) */
    int a_failed; /* a's copy was at LOCAL_FAULT when it was removed */
    int seen; /* the record has shown the move (b with `replaces` a and rid): only then does its absence end it */
    const char *why;    /* the transfer's last reason not to start, said once */
    char wait[320];     /* why the move waits with the old copy in place (keep_out, STATUS); "": it does not */
    uint64_t t0, sent_ns, other_wait_ns;
    uint32_t good_node; /* the last node whose copy was to leave and said that it is good, and when (copy_needed) */
    uint64_t good_ns;
};
static struct mv g_mv[64];
static uint32_t g_nmv;
static uint64_t g_term; /* the Raft term g_mv and g_bads belong to */
static struct place_bads g_bads; /* where a copy of a volume has failed (place.h) */
static atomic_ulong n_started, n_done, n_cancelled;

/* TSDB_CMOVE_TEST: hold_shrink=PATH (test_cluster movelag): the shrink step waits while PATH exists, so a test can make
 * another member lag after the learner joined and before the move asks for the ISR without the old member;
 * duty_at_propose=1: cmove_admin runs the duty at once after its proposal; cancel_lose_leave=1 and hold_remove=PATH:
 * see the header */
static struct {
    int read, duty_at_propose, cancel_lose_leave;
    const char *hold;     /* the cluster thread's */
    char hold_remove[512]; /* "": none */
} T;
static void test_read(void)
{
#ifdef TSDB_TEST_HOOKS
    if (T.read)
        return;
    T.read = 1;
    const char *e = getenv("TSDB_CMOVE_TEST");
    if (!e)
        return;
    T.duty_at_propose = strstr(e, "duty_at_propose=1") != NULL;
    T.cancel_lose_leave = strstr(e, "cancel_lose_leave=1") != NULL;
    const char *h = strstr(e, "hold_shrink=");
    if (h && h[12])
        T.hold = h + 12;
    h = strstr(e, "hold_remove=");
    if (h)
        snprintf(T.hold_remove, sizeof T.hold_remove, "%.*s", (int)strcspn(h + 12, ","), h + 12);
#endif
}
static int remove_held(void)
{
    test_read();
    return T.hold_remove[0] && access(T.hold_remove, F_OK) == 0;
}
static int shrink_held(void)
{
    test_read();
    return T.hold && access(T.hold, F_OK) == 0;
}

/* 1 on the Raft leader, whose tables are those of its term: they start empty with it, the record says what is running */
static int own_term(void)
{
    uint64_t term = cl_leading() ? cl_term() : 0;
    if (term != g_term)
        g_nmv = 0, g_bads.n = 0;
    g_term = term;
    return term != 0;
}

static uint64_t since(uint64_t now, uint64_t t) { return now > t ? now - t : 0; }

static struct mv *mv_find(uint32_t vol)
{
    for (uint32_t i = 0; i < g_nmv; i++)
        if (g_mv[i].vol == vol)
            return &g_mv[i];
    return NULL;
}

static struct mv *mv_new(uint32_t vol, uint32_t a, uint32_t b, uint64_t rid, uint64_t now)
{
    if (g_nmv == sizeof g_mv / sizeof g_mv[0])
        return NULL;
    struct mv *m = &g_mv[g_nmv++];
    memset(m, 0, sizeof *m);
    m->vol = vol, m->a = a, m->b = b, m->rid = rid, m->t0 = now;
    return m;
}

/* the move recorded in v: the member that moves in (its `replaces` names the other), or NULL */
static const struct meta_replica *moving_in(const struct meta_volume *v)
{
    for (uint32_t i = 0; i < v->nrep; i++)
        if (v->rep[i].replaces)
            return &v->rep[i];
    return NULL;
}

static int member_up(uint32_t node, uint64_t now)
{
    const struct meta_member *m = meta_member(cl_meta(), node);
    return m && m->state == META_UP && cl_heard_fresh(node, now);
}

static uint64_t fresh_rid(const struct meta_volume *v)
{
    for (;;) {
        uint64_t rid = 0;
        tsdb_random(&rid, sizeof rid);
        int dup = !rid;
        for (uint32_t j = 0; j < v->nrep; j++)
            dup |= v->rep[j].rid == rid;
        if (!dup)
            return rid;
    }
}

static void drop_member(const struct meta_volume *v, uint32_t node, uint32_t min_isr)
{
    struct cluster_volcmd c = {.kind = CL_VOLCMD_DROP_MEMBER, .volume = v->number, .epoch = v->epoch, .node = node,
                               .arg = cl_term() << 8 | (min_isr & 0xff)};
    (void)cl_volcmd_send(v->leader, &c);
}

static void remove_member(const struct meta_volume *v, uint32_t node)
{
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_replica_remove(&e, v->number, v->epoch, node);
    (void)cl_propose(&e); /* frees e; refused or lost: the next second proposes again while the condition holds */
}

/* 1 if the copy of v on `node` reports now that it has failed */
static int copy_failed(const struct meta_volume *v, uint32_t node, uint64_t now)
{
    const struct meta_replica *rp = meta_replica(v, node);
    uint64_t rid = 0;
    return rp && cl_vol_health(node, v->number, now, &rid) == CL_HEALTH_LOCAL_FAULT &&
           (!rid || !rp->rid || rid == rp->rid);
}

static void note_bad(uint32_t vol, uint32_t node, uint64_t now)
{
    const struct place_bad *b = place_bad_note(&g_bads, cl_meta(), vol, node, cl_meta()->set.failstop_out_s, now / MS);
    cl_say("volume %" PRIu32 ": its copy failed on node %" PRIu32 " (%" PRIu32 " in a row): another node gets it, or this "
           "one again in %" PRIu64 " s if there is no other", vol, node, b->fails, (b->until_ms - b->last_ms) / 1000);
}

/* 1 if rp's copy does not come back by itself: its server is out of the cluster, or the copy has failed for as long as
 * the planner waits before it gives such a copy a new home (place.c; not while an operator holds the server). */
static int copy_lost(const struct meta_volume *v, const struct meta_replica *rp, uint64_t now)
{
    const struct meta_state *sm = cl_meta();
    const struct meta_member *mb = meta_member(sm, rp->node);
    if (!mb || mb->state >= META_OUT)
        return 1;
    if (!sm->set.failstop_out_s || cl_vol_fault_s(rp->node, v->number, now) < sm->set.failstop_out_s)
        return 0;
    uint64_t wall_ms = cl_wall_ms();
    return !(mb->hold_until_ms > wall_ms || (sm->prepared_node == rp->node && sm->prepared_until_ms > wall_ms));
}

/* 1 if the copy on `node` is good and stays where it is (cl_copy_good: also on a server that is being drained) */
static int copy_good(const struct meta_volume *v, uint32_t node, uint64_t now)
{
    return cl_copy_good(v, node, 0, now);
}

static int node_out(uint32_t node)
{
    const struct meta_member *mb = meta_member(cl_meta(), node);
    return !mb || mb->state >= META_OUT;
}

/* 1 if rp, the copy that the move takes away, may be one that the volume needs. Not a learner, which never had all the
 * rows, nor a damaged copy or one that is lost. A server that is OUT but alive can still have the only good copy, so
 * what it says of it counts before its state. It counts for a while after it was last heard, too (rebuild_after_s, for
 * which the cluster waits for any server): such a server comes back into the cluster by a restart, and the move must not
 * take the copy away meanwhile. A Raft leader that has not heard everybody yet knows of no copy that it is lost. */
static int copy_needed(const struct meta_volume *v, struct mv *m, const struct meta_replica *rp, uint64_t now)
{
    uint64_t rid = 0;
    if (rp->learner)
        return 0;
    int h = cl_vol_health(rp->node, v->number, now, &rid);
    if (h >= 0 && (!rid || !rp->rid || rid == rp->rid)) {
        if (h == CL_HEALTH_OK) {
            m->good_node = rp->node, m->good_ns = now;
            return 1;
        }
        if (h == CL_HEALTH_DAMAGED)
            return 0;
    }
    if (!copy_lost(v, rp, now))
        return 1;
    if (h >= 0 || mv_mutant() == MM_OUTLOST)
        return 0;
    uint64_t wait = (uint64_t)cl_meta()->set.rebuild_after_s * 1000 * MS;
    return !cl_leader_settled(now) || (m->good_node == rp->node && since(now, m->good_ns) < wait);
}

/* NULL when `out` may leave the volume, else why not (m->wait): it is needed, and the ISR without it does not have as
 * many good copies as it could have, min_isr at most and one at least. A copy that is lost for good is not waited for:
 * its new home is another move, which starts when this one has ended (as in shrink_min). */
static const char *keep_out(const struct meta_volume *v, struct mv *m, uint32_t out, uint64_t now)
{
    const struct meta_replica *ro = meta_replica(v, out);
    if (!ro || mv_mutant() == MM_LASTGOOD || !copy_needed(v, m, ro, now))
        return NULL;
    uint32_t good = 0, can = 0;
    char bad[96] = "";
    size_t bl = 0;
    for (uint32_t i = 0; i < v->nrep; i++) {
        const struct meta_replica *rp = &v->rep[i];
        if (rp->node == out)
            continue;
        if (copy_good(v, rp->node, now)) {
            good++, can++;
            continue;
        }
        if (!copy_lost(v, rp, now))
            can++;
        int h = cl_vol_health(rp->node, v->number, now, NULL);
        int l = snprintf(bad + bl, sizeof bad - bl, "%snode %" PRIu32 " %s", bl ? ", " : "", rp->node,
                         h == CL_HEALTH_DAMAGED              ? "is damaged"
                         : h == CL_HEALTH_LOCAL_FAULT        ? "has failed"
                         : h < 0                             ? "does not report its copy"
                         : !meta_volume_in_isr(v, rp->node) ? "is not in the ISR"
                                                             : "is not ready");
        if (l > 0)
            bl += (size_t)l < sizeof bad - bl ? (size_t)l : sizeof bad - bl - 1;
    }
    uint32_t need = v->min_isr < can ? v->min_isr : can;
    if (!need)
        need = 1;
    if (good >= need)
        return NULL;
    int l = snprintf(m->wait, sizeof m->wait, "node %" PRIu32 "'s copy stays, without it the ISR has %" PRIu32
                     " good cop%s of %" PRIu32 " (%s)", out, good, good == 1 ? "y" : "ies", need, bad);
    if (l > 0 && (size_t)l < sizeof m->wait && node_out(out) && !good) /* nothing heals from it: no client reaches it */
        snprintf(m->wait + l, sizeof m->wait - (size_t)l, "; node %" PRIu32 " is out of the cluster: start its server "
                 "again and the others are made anew from it", out);
    return m->wait;
}

/* The damaged copy that is to leave the ISR while the move waits, or 0: not the volume's leader (its lead goes to a
 * good copy first: cheal.c), and only when the ISR without it still has min_isr members, and as many good copies as its
 * reset asks for (counted as cheal.c does). */
static uint32_t damaged_to_drop(const struct meta_volume *v, uint32_t out, uint64_t now)
{
    uint32_t good = 0, bad = 0;
    for (uint32_t i = 0; i < v->nisr; i++) {
        const struct meta_replica *rp = meta_replica(v, v->isr[i]);
        uint64_t rid = 0;
        if (cl_copy_good(v, v->isr[i], 1, now))
            good++;
        else if (!bad && rp && rp->node != out && rp->node != v->leader &&
                 cl_vol_health(rp->node, v->number, now, &rid) == CL_HEALTH_DAMAGED &&
                 (!rid || !rp->rid || rid == rp->rid))
            bad = rp->node;
    }
    uint32_t min = v->min_isr ? v->min_isr : 1;
    return v->nisr > min && good >= min ? bad : 0;
}

/* the move waits (m->wait): said once for each kind of reason, W_* */
enum { W_NONE = 0, W_GOOD, W_SIZE, W_FORCE };
static void say_wait(const struct meta_volume *v, struct mv *m, int kind)
{
    if (m->said_wait != kind)
        cl_say("volume %" PRIu32 ": the move from node %" PRIu32 " to node %" PRIu32 "%s waits: %s", v->number, m->a,
               m->b, m->cancel ? " (cancelling)" : "", m->wait);
    m->said_wait = kind;
}

/* The move waits with the old copy in place: said once, shown in STATUS. What it waits for is mostly the reset of a
 * damaged copy, which has to leave the ISR for that. The volume's leader sees to it by itself, but not while a move
 * runs: the order to leave is the move's then (repld.c, damaged_leader_sync_locked), so it is given here. Else nobody is
 * to leave: the leader may still have an earlier order to drop `out`, or keep out the member that it dropped. Every
 * second, the frame can be lost. */
static void wait_with_out(const struct meta_volume *v, struct mv *m, uint32_t out, uint64_t now)
{
    say_wait(v, m, W_GOOD);
    m->sent_ns = now;
    if (!v->leader)
        return;
    uint32_t bad = damaged_to_drop(v, out, now);
    drop_member(v, bad, bad ? (v->min_isr ? v->min_isr : 1) : 0);
}

static void wait_over(struct mv *m) { m->said_wait = W_NONE, m->wait[0] = 0, m->other_wait_ns = 0; }

/* The transfer away from `out`: to rep[0] when that is neither side of the move, else to the other side of the move (b
 * for a move, a for a cancel), which takes or keeps rep[0]'s slot, else to any other member. Before that, to a good copy,
 * and to a server that is up rather than one that is being drained: the lead has to leave that one again. When no copy
 * is good, 0 if `out` is good itself: the lead stays there. A copy that is no better than the others gives the lead away
 * as if all were good. 0 as well when no other member may lead (ctr_may_lead). */
static uint32_t transfer_target(const struct meta_volume *v, struct mv *m, uint32_t out, uint64_t now)
{
    uint32_t other = out == m->a ? m->b : m->a, best = 0;
    int mut = mv_mutant();
    if (mut == MM_TARGETFIXED) { /* planted (D-47): pre-D-43 rule, never falls back to a third ISR member */
        uint32_t pref = v->rep[0].node;
        if (pref != out && pref != other && meta_volume_in_isr(v, pref) && member_up(pref, now))
            return pref;
        return other;
    }
    int bs = -1, best_good = 0, blind = mut == MM_LASTGOOD || mut == MM_TRANSFERDAMAGED;
    for (uint32_t i = 0; i < v->nrep; i++) {
        uint32_t n = v->rep[i].node;
        if (n == out || !meta_volume_in_isr(v, n) || !ctr_may_lead(n, now))
            continue;
        int good = blind || copy_good(v, n, now);
        int s = 8 * good + 4 * member_up(n, now) + (n == other ? 1 : i == 0 ? 2 : 0);
        if (s > bs)
            bs = s, best = n, best_good = good;
    }
    return best_good || !copy_needed(v, m, meta_replica(v, out), now) ? best : 0;
}

/* How many members the ISR must keep without `out`: what it had before b joined (m->min_isr), but no more than it can
 * have, without the copies that are lost for good. The move did not lose those, and with no move the ISR would be as
 * small. Their new home is a move of its own, which starts when this one has ended: waiting for them, both waited for
 * ever (Specular's D-18; mutant movekeeplost). Never below the volume's min_isr: the writes go on. The one exception is
 * a cancel that gives up a copy which is damaged or lost: nothing else gives the others their new home, and the
 * operator asked for the old copy alone. A good b stays instead (Specular's D-43, test_cluster movecancelmin): two good
 * copies that take writes are worth more than the end of the cancel. That wait has no end when the lost copy's server
 * never comes back, so *force says that only an operator's `--cancel --force` ends it (movecancelforce). */
static uint32_t shrink_min(const struct meta_volume *v, struct mv *m, uint32_t out, uint64_t now, int *force)
{
    uint32_t can = 0;
    *force = 0;
    for (uint32_t i = 0; i < v->nrep; i++)
        if (v->rep[i].node != out && (meta_volume_in_isr(v, v->rep[i].node) || !copy_lost(v, &v->rep[i], now)))
            can++;
    if (can < v->min_isr && !(m->cancel && (m->force || mv_mutant() == MM_CANCELSMALL ||
                                            !copy_needed(v, m, meta_replica(v, out), now)))) {
        *force = can > 0;
        can = v->min_isr;
    }
    if (m->min_isr <= can || !can || mv_mutant() == MM_KEEPLOST)
        return m->min_isr;
    if (!m->said_lost) {
        m->said_lost = 1;
        cl_say("volume %" PRIu32 ": the move from node %" PRIu32 " to node %" PRIu32 " does not wait for a copy that is "
               "lost for good: the ISR keeps at least %" PRIu32 " members without node %" PRIu32 ", not %" PRIu32,
               v->number, m->a, m->b, can, out, m->min_isr);
    }
    return can;
}

/* the cancel can not end as one: the move goes on to b */
static void cancel_dropped(const struct meta_volume *v, struct mv *m, const char *why)
{
    m->cancel = m->force = 0, m->sent_ns = 0, m->said_shrunk = 0;
    cl_say("volume %" PRIu32 ": the cancel of the move from node %" PRIu32 " to node %" PRIu32 " is dropped: %s (the move "
           "finishes)", v->number, m->a, m->b, why);
}

static int due(const struct mv *m, uint64_t now) { return !m->sent_ns || since(now, m->sent_ns) >= STEP_NS; }

static void step(const struct meta_volume *v, struct mv *m, uint64_t now)
{
    int mut = mv_mutant();
    if (!m->said_added) {
        m->said_added = 1;
        crash_point(CP_MOVE_ADDED);
        cl_say("volume %" PRIu32 ": move from node %" PRIu32 " to node %" PRIu32 " (replica %016" PRIx64
               ") driven by this Raft leader%s", v->number, m->a, m->b, m->rid, m->mine ? "" : " (resumed)");
    }
    int b_in = meta_volume_in_isr(v, m->b);
    if (!m->cancel && !b_in && !m->joined && mut != MM_SHRINKFIRST) {
        m->min_isr = v->nisr; /* the last size seen before b joined */
        m->have_min = 1;
        m->step = ST_CATCHUP;
        wait_over(m);
        /* A move that this Raft leader did not start: the one before it may have been cancelling, and the volume's
         * leader still have b as the member that leaves (it goes by the record alone only once b is out of it). Such a
         * member is never asked back into the ISR, so b would never join. Said again every second: the frame can be
         * lost, and it changes nothing for a leader that nobody is leaving. */
        if (!m->mine && v->leader && mut != MM_KEEPLEAVE && due(m, now)) {
            m->sent_ns = now;
            drop_member(v, 0, 0);
        }
        return;
    }
    if (!m->have_min) /* resumed after the join: the replication factor (every member but b) */
        m->min_isr = v->nrep - 1, m->have_min = 1;
    if (b_in && !m->joined) {
        m->joined = 1;
        cl_say("volume %" PRIu32 ": node %" PRIu32 " joined the ISR (version %" PRIu64 "); the ISR keeps at least %"
               PRIu32 " members without node %" PRIu32, v->number, m->b, v->isr_version, m->min_isr, m->a);
    }
    if (m->cancel && b_in && !meta_volume_in_isr(v, m->a) && mut != MM_KEEPCANCEL) {
        const struct meta_replica *ra = NULL;
        for (uint32_t i = 0; i < v->nrep; i++)
            if (v->rep[i].node == m->a)
                ra = &v->rep[i];
        if (!ra || copy_lost(v, ra, now)) /* a does not come back to make up b's place in the ISR */
            cancel_dropped(v, m, "the old copy is lost and the new one has the volume's data");
    }
    uint32_t out = m->cancel ? m->b : m->a;
    if (m->cancel && !b_in) {
        m->step = ST_REMOVE;
        if (due(m, now) && keep_out(v, m, m->b, now)) { /* b joined, left again, and now a's copy is the damaged one */
            wait_with_out(v, m, m->b, now);
        } else if (due(m, now) && !remove_held()) {
            wait_over(m);
            m->sent_ns = now;
            test_read();
            if (v->leader && !T.cancel_lose_leave) /* the test hook models a lost frame (test_cluster movecancel) */
                drop_member(v, 0, 0); /* repl_leave(-1): nobody is leaving */
            remove_member(v, m->b);
        }
        return;
    }
    if (meta_volume_in_isr(v, out)) {
        m->said_shrunk = 0; /* it left and was let back in */
        if (v->leader == out && mut != MM_LEADERFIRST) {
            m->step = ST_TRANSFER;
            if (cl_promo_running(v->number) || ctr_running(v->number) || !due(m, now))
                return;
            /* When transferring off rep[0] (or cancelling back to it), the replacement copy may have just installed
             * a snapshot and joined the ISR a few ms before its post-open CL_HEALTH_OK heartbeat clears a stale
             * CL_HEALTH_RECOVERING (or absent/old-rid) report. Wait briefly (bounded) so transfer_target does not
             * misplace lead onto a non-preferred replica; never waits on DAMAGED or LOCAL_FAULT. */
            uint32_t other = out == m->a ? m->b : m->a;
            const struct meta_replica *ro = meta_replica(v, other);
            if ((v->rep[0].node == out || v->rep[0].node == other) && ro && meta_volume_in_isr(v, other) &&
                member_up(other, now) && ctr_may_lead(other, now) && !copy_good(v, other, now)) {
                uint64_t orid = 0;
                int oh = cl_vol_health(other, v->number, now, &orid);
                int pending = oh < 0 || oh == CL_HEALTH_RECOVERING ||
                              (oh == CL_HEALTH_OK && orid && ro->rid && orid != ro->rid);
                if (pending) {
                    if (!m->other_wait_ns)
                        m->other_wait_ns = now;
                    uint64_t wait_lim = (uint64_t)cl_meta()->set.heartbeat_ms * 3 * MS;
                    if (wait_lim < STEP_NS)
                        wait_lim = STEP_NS;
                    if (since(now, m->other_wait_ns) < wait_lim)
                        return;
                }
            }
            m->other_wait_ns = 0;
            uint32_t to = transfer_target(v, m, out, now);
            if (!to && m->cancel && node_out(m->a)) { /* a may still run, but its server leads nothing any more */
                cancel_dropped(v, m, "the old copy's server is out of the cluster and can not lead the volume again");
                return;
            }
            if (!to) {
                if (!keep_out(v, m, out, now))
                    snprintf(m->wait, sizeof m->wait, "node %" PRIu32 " leads the volume, and no other server that is up "
                             "has %s copy of it in the ISR", out,
                             copy_needed(v, m, meta_replica(v, out), now) ? "a good" : "a");
                if (mut == MM_TRANSFERKEEPLEAVE) {
                    say_wait(v, m, W_GOOD);
                    m->sent_ns = now;
                } else {
                    wait_with_out(v, m, out, now);
                }
                return;
            }
            wait_over(m);
            m->sent_ns = now;
            const char *no = ctr_move_start(v->number, to, now);
            if (no && no != m->why)
                cl_say("volume %" PRIu32 ": the move's transfer from node %" PRIu32 " to node %" PRIu32
                       " waits: %s", v->number, out, to, no);
            m->why = no;
            return;
        }
        m->other_wait_ns = 0;
        m->step = ST_SHRINK;
        if (!due(m, now) || shrink_held())
            return;
        if (keep_out(v, m, out, now)) {
            wait_with_out(v, m, out, now);
            return;
        }
        int force;
        uint32_t min = shrink_min(v, m, out, now, &force);
        if (v->nisr > min) {
            wait_over(m);
        } else {
            snprintf(m->wait, sizeof m->wait, "node %" PRIu32 "'s copy stays, without it the ISR has %" PRIu32
                     " member%s and it must keep %" PRIu32 "%s", out, v->nisr - 1, v->nisr == 2 ? "" : "s", min,
                     force ? "; if the lost copy's server never comes back: volume move --cancel --force (no write is "
                             "taken then until the volume has its copies again)"
                           : "");
            say_wait(v, m, force ? W_FORCE : W_SIZE);
        }
        m->sent_ns = now;
        if (mut == MM_REMOVEBEFORESHRINK || (mut == MM_LEADERFIRST && v->leader == out))
            remove_member(v, out);
        else if (v->leader)
            drop_member(v, out, mut == MM_NOMINISR                   ? 0
                               : mut == MM_SHRINKFIRST && m->min_isr ? m->min_isr - 1 /* "b takes a's slot" */
                                                                     : min);
        return;
    }
    if (!m->said_shrunk) {
        m->said_shrunk = 1;
        if (!m->cancel)
            crash_point(CP_MOVE_SHRUNK);
        cl_say("volume %" PRIu32 ": node %" PRIu32 " left the ISR (version %" PRIu64 ", %" PRIu32 " members): its "
               "REPLICA_REMOVE follows", v->number, out, v->isr_version, v->nisr);
        m->sent_ns = 0;
    }
    m->step = ST_REMOVE;
    if (!due(m, now) || remove_held())
        return;
    if (keep_out(v, m, out, now)) { /* the copy that was to replace it is damaged: `out` joins the ISR again */
        wait_with_out(v, m, out, now);
        return;
    }
    wait_over(m);
    m->sent_ns = now;
    m->a_failed = out == m->a && copy_failed(v, out, now);
    remove_member(v, out);
}

void cmove_duty(uint64_t now)
{
    if (!own_term())
        return;
    const struct meta_state *sm = cl_meta();
    place_bad_prune(&g_bads, sm, now / MS);
    for (uint32_t i = 0; i < g_nmv;) { /* moves that ended (the record has no `replaces` now, or another one) */
        const struct meta_volume *v = meta_volume(sm, g_mv[i].vol);
        const struct meta_replica *in = v ? moving_in(v) : NULL;
        if (in && in->node == g_mv[i].b && in->replaces == g_mv[i].a && in->rid == g_mv[i].rid) {
            g_mv[i].seen = 1;
            i++;
            continue;
        }
        struct mv *m = &g_mv[i];
        if (in && m->seen && in->node == m->b && in->replaces == m->a) { /* the same move, b's copy was reset */
            cl_say("volume %" PRIu32 ": node %" PRIu32 "'s copy was reset (replica %016" PRIx64
                   "): the move from node %" PRIu32 " goes on with it", m->vol, m->b, in->rid, m->a);
            m->rid = in->rid;
            m->joined = m->said_shrunk = m->said_lost = 0;
            if (mv_mutant() != MM_RESETKEEPLEAVE)
                m->mine = 0; /* the volume leader may still hold a DROP_MEMBER from before the reset; catch-up clears it */
            m->sent_ns = 0;
            i++;
            continue;
        }
        if (!m->seen && v && !in && since(now, m->t0) < ADD_WAIT_NS) { /* proposed here, not applied yet */
            i++;
            continue;
        }
        int a_member = v && meta_replica(v, m->a), b_member = v && meta_replica(v, m->b);
        const char *how = !v                    ? "ended: the volume is gone"
                          : !m->seen            ? "not applied: its REPLICA_ADD was refused or lost (try again)"
                          : a_member && !b_member ? "cancelled: the old set is back"
                          : !a_member && b_member ? "done"
                                                  : "ended";
        if (v && m->seen)
            atomic_fetch_add_explicit(!a_member && b_member ? &n_done : &n_cancelled, 1, memory_order_relaxed);
        cl_say("volume %" PRIu32 ": move from node %" PRIu32 " to node %" PRIu32 " %s after %" PRIu64 " ms", m->vol,
               m->a, m->b, how, since(now, m->t0) / MS);
        if (v && m->seen && !a_member && b_member) {
            place_bad_forget(&g_bads, m->vol, m->b);
            if (m->a_failed) /* nothing else keeps the balancer from bringing the copy back */
                note_bad(m->vol, m->a, now);
        }
        *m = g_mv[--g_nmv];
    }
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        if (v->kind != META_VOL_REPLICATED || !v->nhist)
            continue;
        const struct meta_replica *in = moving_in(v);
        if (!in)
            continue;
        struct mv *m = mv_find(v->number);
        if (!m) {
            if (mv_mutant() == MM_NOREPLACES)
                continue; /* planted: a move this Raft leader did not start is forgotten */
            if (!(m = mv_new(v->number, in->replaces, in->node, in->rid, now)))
                continue;
            m->seen = 1;
        }
        if (!m->seen) /* an entry of another move than the record's (the first loop ends it after ADD_WAIT_NS) */
            continue;
        step(v, m, now);
    }
}

uint32_t cmove_leaving(uint32_t vol)
{
    if (!own_term())
        return 0;
    const struct meta_volume *v = meta_volume(cl_meta(), vol);
    const struct meta_replica *in = v ? moving_in(v) : NULL;
    if (!in)
        return 0;
    const struct mv *m = mv_find(vol);
    return m && m->seen && m->a == in->replaces && m->b == in->node && m->cancel ? m->b : in->replaces;
}

static void reply(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
static void reply(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
{
    char b[320];
    va_list ap;
    va_start(ap, fmt);
    int l = vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    cl_admin_reply(conn, reqid, rc, b, l < 0 ? 0 : (size_t)l < sizeof b ? (size_t)l : sizeof b - 1);
}

const char cmove_err_already_proposed[] = "a move of the volume is already proposed";

/* Shared validation and proposal path for operator (`cmove_admin`) and planner (`cmove_start_auto`) log moves.
 * Returns NULL on success (with *rid_out set), or an error string (and *rc_out set to META_ERR_* / CLUSTER_ERR_*). */
static const char *mv_propose_add(const struct meta_volume *v, uint32_t from, uint32_t to, uint64_t now, int dedup_pend,
                                  int *rc_out, uint64_t *rid_out)
{
    const struct meta_replica *in = moving_in(v);
    struct mv *prev = mv_find(v->number);
    if (dedup_pend && prev && !prev->seen && since(now, prev->t0) < ADD_WAIT_NS) {
        *rc_out = CLUSTER_ERR_RETRY;
        return cmove_err_already_proposed;
    }
    const struct meta_member *mb = meta_member(cl_meta(), to);
    const char *log_why = NULL;
    const char *no = in                                         ? "a move of the volume is running"
                     : !meta_replica(v, from)                   ? "the old node is not a member of the volume"
                     : meta_replica(v, to)                      ? "the new node is a member already"
                     : !mb || !(mb->flags & META_MF_VOLUMES_OK) ? "the new node may not hold volumes"
                     : !member_up(to, now)                      ? "the new node is not up"
                     : !cl_member_log_ok(to, now, &log_why)
                           ? (log_why ? log_why : "the new node is not eligible for log replicas")
                     : v->nrep >= META_REPLICAS_MAX             ? "the volume has as many replicas as it may"
                     : g_nmv == sizeof g_mv / sizeof g_mv[0]    ? "too many moves under way"
                                                                : NULL;
    if (no) {
        *rc_out = META_ERR_INVALID;
        return no;
    }
    uint64_t rid = fresh_rid(v);
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_replica_add(&e, v->number, v->epoch, to, rid, from);
    if (cl_propose(&e) != 0) { /* frees e */
        *rc_out = CLUSTER_ERR_RETRY;
        return "not proposed (try again)";
    }
    if (prev) /* an entry of a move whose end this leader has not seen yet */
        *prev = g_mv[--g_nmv];
    struct mv *m = mv_new(v->number, from, to, rid, now);
    if (m) {
        m->mine = 1;
        m->min_isr = v->nisr;
        m->have_min = 1;
    }
    atomic_fetch_add_explicit(&n_started, 1, memory_order_relaxed);
    *rid_out = rid;
    return NULL;
}

void cmove_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    uint32_t vol, from, to, flags;
    if (cluster_volume_move_decode(body, n, &vol, &from, &to, &flags) != 0) {
        reply(conn, reqid, META_ERR_INVALID, "a move's body is 16 bytes (got %zu)", n);
        return;
    }
    uint64_t now = cl_now_ns();
    (void)own_term(); /* a cancel right after an election must not be forgotten with the old term's moves */
    int cancel = (flags & CLUSTER_MOVE_CANCEL) != 0, force = (flags & CLUSTER_MOVE_FORCE) != 0;
    char what[112];
    snprintf(what, sizeof what, "%smove of volume %" PRIu32 " from node %" PRIu32 " to node %" PRIu32,
             cancel ? "cancel of the " : "", vol, from, to);
    const struct meta_volume *v = meta_volume(cl_meta(), vol);
    if (!v) {
        reply(conn, reqid, META_ERR_NOTFOUND, "%s: no such volume", what);
        return;
    }
    const char *no = !(flags & CLUSTER_MOVE_LOG)                  ? "--log is required (positions come with R8)"
                     : v->kind != META_VOL_REPLICATED || !v->nhist ? "not a replicated volume"
                     : from == to                                  ? "the same node twice"
                     : force && !cancel                            ? "--force goes with --cancel"
                                                                   : NULL;
    const struct meta_replica *in = moving_in(v);
    struct mv *m = mv_find(vol);
    int cancelling = m && m->seen && m->a == from && m->b == to && m->cancel;
    if (!no && cancel) {
        if (!in || in->node != to || in->replaces != from)
            no = "no such move is running";
        else if (!cancelling && !meta_volume_in_isr(v, from) && meta_volume_in_isr(v, to))
            no = "too late: the old member has left the ISR (the move finishes)";
    }
    if (no) {
        reply(conn, reqid, META_ERR_INVALID, "%s: %s", what, no);
        return;
    }
    if (cancel) {
        if (m && (m->a != from || m->b != to)) { /* stale entry of an unseen move */
            *m = g_mv[--g_nmv];
            m = NULL;
        }
        if (!m && !(m = mv_new(vol, from, to, in->rid, now))) {
            reply(conn, reqid, CLUSTER_ERR_RETRY, "%s: too many moves under way", what);
            return;
        }
        int was_cancel = m->cancel;
        if (!was_cancel && copy_failed(v, to, now)) /* the operator was quicker than the planner */
            note_bad(vol, to, now);
        m->rid = in->rid;
        m->cancel = 1, m->sent_ns = 0, m->said_shrunk = 0, m->seen = 1; /* the record shows it (checked above) */
        m->force |= force;
        test_read();
        if (!was_cancel && v->leader && !T.cancel_lose_leave && mv_mutant() != MM_CANCELKEEPLEAVE)
            drop_member(v, 0, 0); /* take back any DROP_MEMBER(from) sent before the cancel (Specular's D-47) */
        cl_say("volume %" PRIu32 ": %s by the operator%s (step %s)", vol, what, force ? " with --force" : "",
               step_name[m->step]);
        reply(conn, reqid, META_OK, "%s: cancelling (node %" PRIu32 " leaves, node %" PRIu32 " stays)\n", what, to,
              from);
        return;
    }
    int rc = META_OK;
    uint64_t rid = 0;
    no = mv_propose_add(v, from, to, now, 0, &rc, &rid);
    if (no) {
        reply(conn, reqid, rc, "%s: %s", what, no);
        return;
    }
    cl_say("volume %" PRIu32 ": %s proposed (replica %016" PRIx64 ", ISR of %" PRIu32 ")", vol, what, rid, v->nisr);
    test_read();
    if (T.duty_at_propose) /* the round that falls before the ADD applies, every time */
        cmove_duty(now);
    reply(conn, reqid, META_OK,
          "%s: proposed (replica %016" PRIx64 "); it runs in the background: learner, join, shrink, remove\n", what,
          rid);
}

const char *cmove_start_auto(uint32_t vol, uint32_t from, uint32_t to, uint64_t now)
{
    if (!own_term())
        return "not the Raft leader";
    const struct meta_volume *v = meta_volume(cl_meta(), vol);
    if (!v)
        return "no such volume";
    if (v->kind != META_VOL_REPLICATED || !v->nhist)
        return "not a replicated volume";
    if (from == to)
        return "the same node twice";
    if (place_mutant_env() != PLACE_MUT_BAD_AGAIN &&
        place_bad_rank(&g_bads, vol, to, now / MS) == PLACE_BAD_PAUSED) /* for callers that do not ask the planner */
        return "a copy of the volume failed on the new node a short while ago";
    int rc = META_OK;
    uint64_t rid = 0;
    const char *no = mv_propose_add(v, from, to, now, 1, &rc, &rid);
    if (no)
        return no;
    cl_say("volume %" PRIu32 ": automatic move from node %" PRIu32 " to node %" PRIu32
           " proposed (replica %016" PRIx64 ", ISR of %" PRIu32 ")", vol, from, to, rid, v->nisr);
    return NULL;
}

const char *cmove_cancel_auto(uint32_t vol, uint32_t from, uint32_t to, uint64_t now, const char *why)
{
    if (!own_term())
        return "not the Raft leader";
    const struct meta_volume *v = meta_volume(cl_meta(), vol);
    if (!v || v->kind != META_VOL_REPLICATED || !v->nhist)
        return "no such replicated volume";
    const struct meta_replica *in = moving_in(v);
    if (!in || in->node != to || in->replaces != from)
        return "no such move is running";
    if (meta_volume_in_isr(v, to)) /* one that joined and left again (its server died) can be taken back */
        return "too late: the new node is in the ISR";
    struct mv *m = mv_find(vol);
    if (!m && !(m = mv_new(vol, from, to, in->rid, now)))
        return "too many moves under way";
    if (m->cancel && m->a == from && m->b == to && m->rid == in->rid)
        return NULL; /* already cancelling */
    if (copy_failed(v, to, now))
        note_bad(vol, to, now);
    m->a = from;
    m->b = to;
    m->rid = in->rid;
    m->cancel = 1;
    m->sent_ns = 0;
    m->said_shrunk = 0;
    m->seen = 1;
    test_read();
    if (v->leader && !T.cancel_lose_leave && mv_mutant() != MM_CANCELKEEPLEAVE)
        drop_member(v, 0, 0);
    cl_say("volume %" PRIu32 ": move from node %" PRIu32 " to node %" PRIu32
           " cancelled automatically (%s)", vol, from, to, why);
    return NULL;
}

const struct place_bads *cmove_bads(void) { return own_term() ? &g_bads : NULL; }

size_t cmove_status(char *out, size_t n, uint64_t now)
{
    size_t o = 0;
    if (n)
        out[0] = 0;
    for (uint32_t i = 0; i < g_nmv && o + 1 < n; i++) {
        const struct mv *m = &g_mv[i];
        int l = snprintf(out + o, n - o, "move volume %" PRIu32 " node %" PRIu32 " -> node %" PRIu32 "%s: %s, %" PRIu64
                         " s%s%s\n", m->vol, m->a, m->b, m->cancel ? " (cancelling)" : "", step_name[m->step],
                         since(now, m->t0) / (1000 * MS), m->wait[0] ? ", waits: " : "", m->wait);
        if (l < 0)
            break;
        o += (size_t)l < n - o ? (size_t)l : n - o - 1;
    }
    for (uint32_t i = 0; cl_leading() && i < g_bads.n && o + 1 < n; i++) {
        const struct place_bad *b = &g_bads.e[i];
        uint64_t ms = now / MS;
        int l = snprintf(out + o, n - o, "copy of volume %" PRIu32 " failed on node %" PRIu32 " (%" PRIu32
                         " in a row): not placed there again for %" PRIu64 " s, then only if no other node can take it\n",
                         b->volume, b->node, b->fails, b->until_ms > ms ? (b->until_ms - ms + 999) / 1000 : 0);
        if (l < 0)
            break;
        o += (size_t)l < n - o ? (size_t)l : n - o - 1;
    }
    return o;
}

void cmove_counts(unsigned long *started, unsigned long *done, unsigned long *cancelled)
{
    *started = atomic_load_explicit(&n_started, memory_order_relaxed);
    *done = atomic_load_explicit(&n_done, memory_order_relaxed);
    *cancelled = atomic_load_explicit(&n_cancelled, memory_order_relaxed);
}

/* TSDB_CLUSTER_TEST vol_trace=1: a line per applied entry that changed a replicated volume:
 * "<index> v<N> set <sv> epoch <e> leader <l> isrv <iv> isr <a,b,..> rep <node[:L][<r]>,..>" (L: a learner, <r: it
 * moves in for r) */
void cmove_trace(const struct meta_state *sm, uint64_t index, const char *path)
{
    static struct {
        uint32_t vol, leader, nisr;
        uint64_t sv, epoch, iv;
    } last[256];
    static uint32_t nlast;
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        uint32_t k = 0;
        while (k < nlast && last[k].vol != v->number)
            k++;
        if (k == nlast) {
            if (nlast == sizeof last / sizeof last[0])
                continue;
            memset(&last[nlast], 0, sizeof last[0]);
            last[nlast++].vol = v->number;
        }
        if (last[k].sv == v->set_version && last[k].epoch == v->epoch && last[k].iv == v->isr_version &&
            last[k].leader == v->leader && last[k].nisr == v->nisr)
            continue;
        last[k].sv = v->set_version, last[k].epoch = v->epoch, last[k].iv = v->isr_version;
        last[k].leader = v->leader, last[k].nisr = v->nisr;
        char line[1024];
        size_t o = 0;
        int r = snprintf(line, sizeof line, "%" PRIu64 " v%" PRIu32 " set %" PRIu64 " epoch %" PRIu64
                         " leader %" PRIu32 " isrv %" PRIu64 " isr ", index, v->number, v->set_version,
                         v->epoch, v->leader, v->isr_version);
        if (r > 0)
            o = (size_t)r < sizeof line ? (size_t)r : sizeof line - 1;
        for (uint32_t j = 0; j < v->nisr && o + 64 < sizeof line; j++) {
            r = snprintf(line + o, sizeof line - o, "%s%" PRIu32, j ? "," : "", v->isr[j]);
            if (r > 0)
                o += (size_t)r < sizeof line - o ? (size_t)r : sizeof line - o - 1;
        }
        if (o + 1 < sizeof line) {
            r = snprintf(line + o, sizeof line - o, " rep ");
            if (r > 0)
                o += (size_t)r < sizeof line - o ? (size_t)r : sizeof line - o - 1;
        }
        for (uint32_t j = 0; j < v->nrep && o + 64 < sizeof line; j++) {
            r = snprintf(line + o, sizeof line - o, "%s%" PRIu32 "%s", j ? "," : "", v->rep[j].node,
                         v->rep[j].learner ? ":L" : "");
            if (r > 0)
                o += (size_t)r < sizeof line - o ? (size_t)r : sizeof line - o - 1;
            if (v->rep[j].replaces && o + 1 < sizeof line) {
                r = snprintf(line + o, sizeof line - o, "<%" PRIu32, v->rep[j].replaces);
                if (r > 0)
                    o += (size_t)r < sizeof line - o ? (size_t)r : sizeof line - o - 1;
            }
        }
        FILE *f = fopen(path, "a");
        if (f) {
            fprintf(f, "%s\n", line);
            fclose(f);
        }
    }
}
