/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Replica set changes in the replication driver (rset.h; R4 plan D8, design-cluster.md 8.1 step 5).
 *
 * A record whose set_version moved is not applied where it arrives (repld_update, the volume manager's thread): the
 * core may have actions queued in the old indexes, and the volume's thread may be in the middle of carrying them out
 * with rv->mu let go of (an APPLY, a SAVE). rset_change keeps the newest such record (rv->set->next) and has the
 * thread take it at its next META (rset_apply, at the head of IN_META, and at every tick while one waits): there the
 * core's queue is drained through the OLD record, then, under rv->mu in one step, the core is reconfigured
 * (repl_reconfig, old_of by node and rid: a reset member, same node with a new rid, is a new learner) and set to the
 * new version, and the driver's own per-index state moves with its members: the cursors rv->peer[] (acked, which the
 * leader's keep bound comes from, sent, want, heard...), rv->self, rv->nnodes and the record itself. An ISR request the
 * driver reports (rv->isr_req, a bitmask of old indexes) is dropped: the core asks again in the new ones. Until then
 * the record stays the old one, so every index the driver and the core use means the same node.
 *
 * A snapshot being installed or sent (rv->snap, rsnap.c) holds the change back: it finishes under the old set version
 * (or is abandoned by rsnap.c), never under a core reconfigured mid-install (task item 5).
 *
 * Every message the driver builds carries the core's set version (rset_stamp); a peer message of another version is
 * dropped before the driver looks at it (rset_msg_ok), counted, and said at most every 5 s with the count.
 *
 * Mutants (TSDB_REPLD_MUTANT): `setkeepold` keeps the old set (the stub's behaviour: a learner never joins),
 * `setnoversion` lets a message of any set version through the driver, `setdrvnoremap` remaps the core but not the
 * driver's cursors (test_cluster removeindex), `setoldofnode` maps a reset member (same node, new rid) to its old
 * index, carrying the old replica's ack over to the fresh one (test_cluster resetlost). TSDB_REPLD_TEST=setstale: while <dir>/setstale exists, this server's
 * drivers keep the set they have (test_cluster setstale: the others drop its messages).
 */
#include <inttypes.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "rset.h"

struct rset {
    int pending;                 /* `next` waits for the volume's thread */
    struct cluster_vol_rec next; /* the newest record of another set version */
    uint64_t drain_waited;       /* nonzero once the setdrainwait hook has paused this volume's first drain */
    uint64_t next_gen;           /* bumped at every write of `next`: apply() works on a copy and starts over when it moved */
    uint64_t next_set_ver;       /* `next.set_version`, read atomically by setdrainwait so same-version updates don't wake it */
    uint64_t dropped;            /* peer messages of another set version, dropped */
    uint64_t dropped_said, said_ms;
    uint64_t defer_said;         /* the set version a deferral was said for */
    int stale_said;
    uint64_t drop_term;            /* DROP_MEMBER: the newest Raft term heard (arg >> 8); an older one is ignored */
    int drop_nomove;               /* 1 while a non-move DROP_MEMBER (R13 fast-disk OUT) holds repl_leave */
    uint64_t drop_nomove_until_ms; /* monotonic ms lease for drop_nomove (refreshed every 1 s; auto-expires in 5 s) */
    uint64_t drop_said;            /* last command key: (node << 40) ^ (min_isr << 32) ^ epoch; deduped with drop_said_ok */
    int drop_said_ok;              /* whether drop_said was accepted (1) or refused (0) */
};

static uint64_t ms_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static struct rset *set_of(struct rvol *rv)
{
    if (!rv->set)
        rv->set = calloc(1, sizeof *rv->set);
    return rv->set;
}

static int held_stale(void)
{
    char f[sizeof G.dir + 16];
    if (!G.set_stale)
        return 0;
    snprintf(f, sizeof f, "%s/setstale", G.dir);
    return access(f, F_OK) == 0;
}

int rset_change(struct rvol *rv, const struct cluster_vol_rec *r)
{
    struct rset *s = rv->set;
    int pend = s && s->pending;
    if (r->set_version == rv->rec.set_version && !pend) {
        rec_set(rv, r); /* the same set: epoch, ISR, leader, addresses, a rid filled in at its first open */
        return 0;
    }
    if (r->set_version < (pend ? s->next.set_version : rv->rec.set_version))
        return 0; /* older than one already seen (a rebuilt copy): never back */
    if (G.mutant == RM_SETKEEPOLD) {
        if (!rv->set_changed)
            say("volume %" PRIu32 ": its replica set changed; this driver keeps the old one until a restart", r->number);
        rv->set_changed = 1;
        return 0;
    }
    if (!(s = set_of(rv)))
        return 0; /* no memory: the next push tries again */
    s->next = *r;
    __atomic_store_n(&s->next_set_ver, r->set_version, __ATOMIC_RELAXED);
    __atomic_fetch_add(&s->next_gen, 1, __ATOMIC_RELAXED); /* apply() checks next_gen under rv->mu */
    s->pending = 1;
    return 1;
}

/* 0 applied, 1 it waits. It works on a copy of `next`: drain() lets rv->mu go, and a push meanwhile (rset_change) may
 * write a newer record there, of another member list. Then self and old_of, computed from the record it began with,
 * no longer describe it: it starts over from the new one (mutant setnextstale reconfigures the core with the new
 * count and the old maps, and hands the driver the new record). */
/* the record names a member moving in for another (a move between its REPLICA_ADD and the REMOVE that ends it) */
static int rec_moving(const struct cluster_vol_rec *r)
{
    for (uint32_t i = 0; i < r->nrep; i++)
        if (r->rep[i].replaces)
            return 1;
    return 0;
}

static int apply(struct rvol *rv, struct rset *s)
{
    struct cluster_vol_rec cur;
    const struct cluster_vol_rec *n = &cur;
    uint64_t gen;
again:
    cur = s->next;
    gen = s->next_gen;
    if (held_stale()) {
        if (!s->stale_said)
            say("volume %" PRIu32 ": setstale: kept on replica set version %" PRIu64 " (the record has %" PRIu64 ")",
                rv->number, rv->rec.set_version, n->set_version);
        s->stale_said = 1;
        return 1;
    }
    int self = -1;
    for (uint32_t i = 0; i < n->nrep; i++)
        if (n->rep[i].node == G.self)
            self = (int)i;
    if (self < 0 || n->nrep > REPL_MAX_NODES || rv->snap) {
        if (s->defer_said != n->set_version)
            say("volume %" PRIu32 ": replica set version %" PRIu64 " waits: %s", rv->number, n->set_version,
                self < 0 ? "it no longer names this server (the volume manager closes the volume)"
                         : rv->snap ? "a snapshot of the volume is in progress under the old set" : "too many replicas");
        s->defer_said = n->set_version;
        return 1;
    }
    if (repl_is_leader(rv->core) && n->epoch > repl_epoch(rv->core) && G.mutant != RM_SETNODEPOSE) {
        /* This leader was replaced and heard of neither the fence nor the record of it: this one, which holds a set
         * change as well, is the first (it was cut off meanwhile). A member that is gone may be in the ISR it still
         * believes in, and a leader refuses that change (src/repl.h). So it steps down first, as at the fence it missed
         * (Specular's D-15, test_cluster setcutoff). */
        say("volume %" PRIu32 ": replica set version %" PRIu64 " comes with epoch %" PRIu64 ": this leader of epoch %"
            PRIu64 " steps down first", rv->number, n->set_version, n->epoch, repl_epoch(rv->core));
        struct repl_msg m = {.type = REPL_M_REFUSE, .from = REPL_META, .to = rv->self, .epoch = n->epoch, .leader = -1};
        rset_stamp(rv, &m);
        repl_recv(rv->core, &m);
        drain(rv);
        if (rv->failed || !rv->core || !s->pending)
            return 1;
        if (s->next_gen != gen)
            goto again;
    }
    int old_of[REPL_MAX_NODES];
    for (uint32_t i = 0; i < n->nrep; i++) {
        old_of[i] = -1;
        for (uint32_t j = 0; j < rv->rec.nrep; j++)
            if (rv->rec.rep[j].node == n->rep[i].node &&
                (rv->rec.rep[j].rid == n->rep[i].rid || !rv->rec.rep[j].rid || !n->rep[i].rid ||
                 G.mutant == RM_SETOLDOFNODE)) /* planted: by node alone */
                old_of[i] = (int)j; /* a reset member (same node, a new rid) is new: -1 */
    }
    int rc = REPL_E_PENDING;
    for (int tries = 0; tries < 8 && rc == REPL_E_PENDING; tries++) {
        if (tries == 0 && G.set_drain_wait && !s->drain_waited) {
            s->drain_waited = gen; /* test hook: pause the first drain so the next push arrives during it */
            say("volume %" PRIu32 ": setdrainwait: replica set version %" PRIu64 " drains for up to 10 s", rv->number,
                n->set_version);
            pthread_mutex_unlock(&rv->mu);
            for (int k = 0; k < 1000 && __atomic_load_n(&s->next_set_ver, __ATOMIC_RELAXED) == n->set_version; k++)
                usleep(10000);
            pthread_mutex_lock(&rv->mu);
        } else {
            rc = repl_reconfig(rv->core, (int)n->nrep, self, old_of);
            if (rc == REPL_E_PENDING)
                drain(rv); /* the queued actions go out through the old record, in the old indexes */
        }
        if (rv->failed || !rv->core || !s->pending)
            return 1; /* nothing for the caller to hand over */
        if (s->next_gen != gen) {
            if (G.mutant != RM_SETNEXTSTALE)
                goto again; /* a newer record came while the queue drained: nothing of this one was applied yet */
            for (uint32_t i = cur.nrep; i < s->next.nrep && i < REPL_MAX_NODES; i++)
                old_of[i] = 0; /* planted: the new member count with this record's self and old_of (past its count:
                                * whatever the stack held, 0 here) */
            cur.nrep = s->next.nrep;
            memcpy(cur.rep, s->next.rep, sizeof cur.rep);
            cur.set_version = s->next.set_version;
            gen = s->next_gen;
        }
    }
    if (rc == REPL_E_PENDING)
        return 1; /* the next tick */
    if (rc != REPL_OK) {
        /* a leader whose record's ISR holds a removed member, in a record of its own epoch: the group never removes an
         * ISR member (src/repl.h), so its records contradict each other. The volume stops (LOCAL_FAULT) and is opened
         * again at the next start. */
        say("volume %" PRIu32 ": the core refuses replica set version %" PRIu64 " (%d)", rv->number, n->set_version, rc);
        s->pending = 0;
        vol_fail(rv, "a replica set change the core refused");
        return 1;
    }
    repl_set_version(rv->core, n->set_version);
    if (G.mutant != RM_SETDRVNOREMAP) {
        struct rpeer np[REPL_MAX_NODES];
        memset(np, 0, sizeof np);
        for (uint32_t i = 0; i < n->nrep; i++)
            if (old_of[i] >= 0)
                np[i] = rv->peer[old_of[i]];
        memcpy(rv->peer, np, sizeof np);
    }
    rv->isr_want = 0; /* a bitmask of old indexes: the core asks again */
    uint64_t was = rv->rec.set_version;
    /* each member with what the driver carries over for it: a peer's ack is the keep bound's input, and a test reads
     * it back (removeindex: the member that stays keeps its own ack, never the removed one's) */
    char nodes[REPL_MAX_NODES * 48 + 1];
    size_t o = 0;
    nodes[0] = 0;
    for (uint32_t i = 0; i < n->nrep && o + 48 < sizeof nodes; i++) {
        int r = snprintf(nodes + o, sizeof nodes - o, "%s%" PRIu32, i ? ", " : "", n->rep[i].node);
        if (r > 0)
            o += (size_t)r < sizeof nodes - o ? (size_t)r : sizeof nodes - o - 1;
        if (o + 1 < sizeof nodes) {
            if ((int)i == self)
                r = snprintf(nodes + o, sizeof nodes - o, " (this)");
            else if (old_of[i] < 0)
                r = snprintf(nodes + o, sizeof nodes - o, " (new)");
            else
                r = snprintf(nodes + o, sizeof nodes - o, " (acked %" PRIu64 ")", rv->peer[i].acked);
            if (r > 0)
                o += (size_t)r < sizeof nodes - o ? (size_t)r : sizeof nodes - o - 1;
        }
    }
    rec_set(rv, n);
    rv->self = self;
    /* a member leaves only for a move (D11), and a record with no member moving in (`replaces`) has none: a cancel's
     * REMOVE of the learner applied, so whatever its DROP_MEMBER(0) did (a lost frame is never resent once the REMOVE
     * applied), the old member is not left `leaving`, never asked back into the ISR (review F4) */
    s->drop_nomove = 0;
    s->drop_nomove_until_ms = 0;
    if (repl_leaving(rv->core) >= 0 && !rec_moving(n) && G.mutant != RM_SETKEEPLEAVE) {
        say("volume %" PRIu32 ": replica set version %" PRIu64 " has no move: replica %d no longer leaves", rv->number,
            n->set_version, repl_leaving(rv->core));
        repl_leave(rv->core, -1, 0);
    }
    rv->nnodes = (int)n->nrep;
    s->pending = 0;
    say("volume %" PRIu32 ": replica set version %" PRIu64 " -> %" PRIu64 ": nodes %s; this is replica %d of %d",
        rv->number, was, rv->rec.set_version, nodes, self, rv->nnodes);
    return 0;
}

int rset_apply(struct rvol *rv)
{
    struct rset *s = rv->set;
    if (!s || !s->pending || rv->failed || !rv->core)
        return 0;
    return apply(rv, s) ? 1 : 2;
}

int rset_msg_ok(struct rvol *rv, const struct repl_msg *m)
{
    uint64_t v = repl_get_set_version(rv->core);
    if (m->set_version == v || G.mutant == RM_SETNOVERSION)
        return 1;
    struct rset *s = set_of(rv);
    if (!s)
        return 0;
    s->dropped++;
    uint64_t now = ms_now();
    if (now >= s->said_ms + 5000) {
        say("volume %" PRIu32 ": dropped %" PRIu64 " messages of another replica set version (the last: version %"
            PRIu64 " from replica %d, this driver is at %" PRIu64 ")", rv->number, s->dropped - s->dropped_said,
            m->set_version, m->from, v);
        s->dropped_said = s->dropped;
        s->said_ms = now;
    }
    return 0;
}

void rset_stamp(struct rvol *rv, struct repl_msg *m) { m->set_version = repl_get_set_version(rv->core); }

int rset_pending(const struct rvol *rv) { return rv->set && rv->set->pending ? 1 : 0; }

const struct cluster_vol_rec *rset_newest(const struct rvol *rv)
{
    return rset_pending(rv) && G.mutant != RM_SNAPSETFROZEN ? &rv->set->next : &rv->rec;
}

int rset_in_isr(const struct rvol *rv)
{
    const struct cluster_vol_rec *r = rset_newest(rv);
    for (uint32_t k = 0; k < r->nisr; k++)
        if (r->isr[k] == G.self)
            return 1;
    return 0;
}

uint64_t rset_dropped(const struct rvol *rv) { return rv->set ? rv->set->dropped : 0; }

/* DROP_MEMBER (D11; cmove.c): {epoch, node, arg = Raft term << 8 | min_isr}; node 0 cancels (repl_leave(-1)). Only the
 * volume's leader at that epoch acts; a command of an older Raft term than one heard is a deposed Raft leader's and is
 * ignored (the frame carries no term of its own, cluster.h). The Raft leader resends it every second while the move
 * needs it, so a refusal here is never final. */
void rset_cmd(struct rvol *rv, const struct cluster_volcmd *c, uint32_t from)
{
    struct rset *s = set_of(rv);
    if (!s || !rv->core)
        return;
    uint64_t term = c->arg >> 8;
    int nomove = (c->arg & 0x80u) != 0;
    uint32_t min_isr = (uint32_t)(c->arg & 0x7fu);
    if (term < s->drop_term) {
        say("volume %" PRIu32 ": DROP_MEMBER of node %" PRIu32 " from node %" PRIu32 " of Raft term %" PRIu64
            " ignored (term %" PRIu64 " was heard)", rv->number, c->node, from, term, s->drop_term);
        return;
    }
    s->drop_term = term;
    if (c->node == 0) {
        /* A nomove cancel (bit 0x80) only clears a non-move leave and must never cancel an active R4 move's shrink. */
        if (nomove && (rec_moving(&rv->rec) || !s->drop_nomove))
            return;
        if (repl_leaving(rv->core) >= 0)
            say("volume %" PRIu32 ": a move is cancelled: replica %d no longer leaves", rv->number,
                repl_leaving(rv->core));
        repl_leave(rv->core, -1, 0);
        s->drop_nomove = 0;
        s->drop_nomove_until_ms = 0;
        s->drop_said = 0;
        s->drop_said_ok = 0;
        return;
    }
    int idx = -1;
    for (uint32_t i = 0; i < rv->rec.nrep; i++)
        if (rv->rec.rep[i].node == c->node)
            idx = (int)i;
    const char *no = rv->mode != M_WRITER || !repl_is_leader(rv->core) ? "this node does not lead it"
                     : c->epoch != repl_epoch(rv->core)                 ? "another epoch"
                     : (nomove && rec_moving(&rv->rec))                 ? "a move is active in the record"
                     : (!nomove && !rec_moving(&rv->rec))               ? "no move in the record"
                     : idx < 0                                          ? "no such member"
                     : idx == rv->self                                  ? "the member is this leader"
                                                                        : NULL;
    int rc = no ? REPL_E_INVALID : repl_leave(rv->core, idx, min_isr);
    if (!no && rc == REPL_OK) {
        s->drop_nomove = nomove ? 1 : 0;
        s->drop_nomove_until_ms = nomove ? (ms_now() + 5000) : 0;
    }
    int ok = !no && rc == REPL_OK;
    uint64_t key = (uint64_t)c->node << 40 ^ (uint64_t)min_isr << 32 ^ c->epoch;
    if (s->drop_said == key && s->drop_said_ok == ok)
        return;
    s->drop_said = key;
    s->drop_said_ok = ok;
    if (!ok)
        say("volume %" PRIu32 ": DROP_MEMBER of node %" PRIu32 " at epoch %" PRIu64 " from node %" PRIu32 " refused: %s",
            rv->number, c->node, c->epoch, from, no ? no : "the core refuses it");
    else
        say("volume %" PRIu32 ": node %" PRIu32 " (replica %d) leaves: the ISR without it once it keeps %" PRIu32
            " members (epoch %" PRIu64 ")", rv->number, c->node, idx, min_isr, c->epoch);
}

int rset_drop_nomove(const struct rvol *rv)
{
    return (rv && rv->set && rv->set->drop_nomove && ms_now() < rv->set->drop_nomove_until_ms) ? 1 : 0;
}

void rset_collect_peers(const struct rvol *rv, uint32_t *keep, uint32_t *nkeep, uint32_t cap, uint32_t self)
{
    if (!rv->set || !rv->set->pending)
        return;
    const struct cluster_vol_rec *r = &rv->set->next;
    for (uint32_t k = 0; k < r->nrep && k < META_REPLICAS_MAX; k++) {
        uint32_t id = r->rep[k].node;
        if (!id || id == self)
            continue;
        int seen = 0;
        for (uint32_t j = 0; j < *nkeep; j++)
            if (keep[j] == id) {
                seen = 1;
                break;
            }
        if (!seen && *nkeep < cap)
            keep[(*nkeep)++] = id;
    }
}
