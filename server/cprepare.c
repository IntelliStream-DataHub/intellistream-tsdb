/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Rolling-upgrade node prepare handler & Raft-leader duty (docs/design-cluster-data.md E38, §14.1 step 3; P1).
 *
 * Runs on the cluster thread only (like ctransfer.c, cmove.c, cnode.c, cupgrade.c).
 *
 * Planted mutants (TSDB_CLUSTER_MUTANT under TSDB_TEST_HOOKS):
 *   - preparenomargin:   skips the margin < 1 without N refusal check in NODE_PREPARE and READY's re-check.
 *   - preparenoquorum:   skips the Raft voter-majority check (admission and READY's re-check).
 *   - preparereadystale: READY is not re-checked once the prepare was accepted (a replica or voter that died since).
 *   - preparetwo:        allows preparing a second node while another is already prepared (paired with meta.c).
 *   - preparestayleader: reports READY while the prepared node still leads volumes or Raft (and skips draining).
 */
#include "cprepare.h"

#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cluster_int.h"

#define MS UINT64_C(1000000)
#define PREP_BACKOFF_MIN_NS (500 * MS)
#define PREP_BACKOFF_MAX_NS (8000 * MS)
#define PREP_RAFT_RETRY_NS (500 * MS)
#define PREP_END_RETRY_NS (1000 * MS)

static int cprepare_mutant(const char *name)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_CLUSTER_MUTANT");
    return m && !strcmp(m, name);
#else
    (void)name;
    return 0;
#endif
}

static void reply_text(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
static void reply_text(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
{
    char b[512];
    va_list ap;
    va_start(ap, fmt);
    int l = vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    cl_admin_reply(conn, reqid, rc, b, l < 0 ? 0 : (size_t)l < sizeof b ? (size_t)l : sizeof b - 1);
}

static void put_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static uint32_t get_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

size_t cprepare_req_encode(uint32_t node_id, uint32_t for_s, uint32_t flags, const uint32_t triple[3],
                           uint32_t target_level, uint8_t *out, size_t cap)
{
    if (!out || cap < CLUSTER_PREPARE_REQ_LEN)
        return 0;
    put_le32(out + 0, node_id);
    put_le32(out + 4, for_s);
    put_le32(out + 8, flags);
    put_le32(out + 12, triple ? triple[0] : 0);
    put_le32(out + 16, triple ? triple[1] : 0);
    put_le32(out + 20, triple ? triple[2] : 0);
    put_le32(out + 24, target_level);
    return CLUSTER_PREPARE_REQ_LEN;
}

int cprepare_req_decode(const uint8_t *p, size_t n, uint32_t *node_id, uint32_t *for_s, uint32_t *flags,
                        uint32_t triple[3], uint32_t *target_level)
{
    if (!p || n != CLUSTER_PREPARE_REQ_LEN)
        return -1;
    uint32_t id = get_le32(p + 0);
    if (id == 0)
        return -1;
    if (node_id)
        *node_id = id;
    if (for_s)
        *for_s = get_le32(p + 4);
    if (flags)
        *flags = get_le32(p + 8);
    if (triple) {
        triple[0] = get_le32(p + 12);
        triple[1] = get_le32(p + 16);
        triple[2] = get_le32(p + 20);
    }
    if (target_level)
        *target_level = get_le32(p + 24);
    return 0;
}

/* ---- cluster-thread state (observed on every node so Raft failover preserves start incarnation) ---- */

struct prep_vol_retry {
    uint32_t vol;
    uint32_t fails;
    uint64_t next_ns;
};

static uint32_t g_obs_node;      /* currently observed sm->prepared_node */
static uint64_t g_obs_until_ms;  /* currently observed sm->prepared_until_ms */
static uint64_t g_obs_start_inc; /* member incarnation recorded when this prepare began */

/* Raft-leader in-flight drain state (reset when g_obs_node changes or leadership is lost). */
static uint32_t g_xfer_vol;
static uint32_t g_xfer_dst;
static int g_xfer_active;
static struct prep_vol_retry *g_retries;
static uint32_t g_nretries, g_cretries;
static uint64_t g_raft_xfer_next_ns;
static uint64_t g_end_prop_next_ns;
static uint32_t g_logged_ready_node;

static void clear_leader_state(void)
{
    g_xfer_vol = 0;
    g_xfer_dst = 0;
    g_xfer_active = 0;
    g_nretries = 0;
    g_raft_xfer_next_ns = 0;
    g_end_prop_next_ns = 0;
    g_logged_ready_node = 0;
}

void cprepare_reset(void)
{
    g_obs_node = 0;
    g_obs_until_ms = 0;
    g_obs_start_inc = 0;
    clear_leader_state();
    free(g_retries);
    g_retries = NULL;
    g_cretries = 0;
}

void cprepare_observe(const struct meta_state *sm)
{
    if (!sm || !sm->initialised || sm->prepared_node == 0) {
        if (g_obs_node != 0) {
            g_obs_node = 0;
            g_obs_until_ms = 0;
            g_obs_start_inc = 0;
            clear_leader_state();
        }
        return;
    }
    if (sm->prepared_node != g_obs_node) {
        g_obs_node = sm->prepared_node;
        g_obs_until_ms = sm->prepared_until_ms;
        const struct meta_member *mb = meta_member(sm, g_obs_node);
        g_obs_start_inc = mb ? mb->incarnation : 0;
        clear_leader_state();
    } else {
        g_obs_until_ms = sm->prepared_until_ms;
    }
}

void cprepare_state_replaced(const struct meta_state *sm)
{
    if (!sm || !sm->initialised || sm->prepared_node == 0) {
        if (g_obs_node != 0) {
            g_obs_node = 0;
            g_obs_until_ms = 0;
            g_obs_start_inc = 0;
            clear_leader_state();
        }
        return;
    }
    /* A snapshot jump to a different prepared node or a new prepare window (different until_ms) refreshes start_inc;
     * a snapshot of the same active prepare window preserves the pre-restart incarnation recorded earlier. */
    if (sm->prepared_node != g_obs_node || sm->prepared_until_ms != g_obs_until_ms) {
        g_obs_node = sm->prepared_node;
        g_obs_until_ms = sm->prepared_until_ms;
        const struct meta_member *mb = meta_member(sm, g_obs_node);
        g_obs_start_inc = mb ? mb->incarnation : 0;
        clear_leader_state();
    }
}

static struct prep_vol_retry *retry_get(uint32_t vol)
{
    for (uint32_t i = 0; i < g_nretries; i++)
        if (g_retries[i].vol == vol)
            return &g_retries[i];
    if (g_nretries == g_cretries) {
        uint32_t nc = g_cretries ? g_cretries * 2 : 16;
        struct prep_vol_retry *nr = realloc(g_retries, (size_t)nc * sizeof *nr);
        if (!nr)
            return NULL;
        g_retries = nr;
        g_cretries = nc;
    }
    struct prep_vol_retry *r = &g_retries[g_nretries++];
    memset(r, 0, sizeof *r);
    r->vol = vol;
    return r;
}

/* ---- margin check without node N (E38) ---- */

struct prep_live_ctx {
    uint32_t exclude;
    uint64_t now;
};

static int prep_live_without(const void *vctx, uint32_t node)
{
    const struct prep_live_ctx *ctx = vctx;
    if (node == ctx->exclude)
        return 0;
    const struct meta_member *mb = meta_member(cl_meta(), node);
    if (!mb || mb->state != META_UP)
        return 0;
    return cl_heard_fresh(node, ctx->now);
}

static int vol_has_stripe_node(const struct meta_volume *v, uint32_t node)
{
    for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++)
        if (v->stripe[p] == node)
            return 1;
    return 0;
}

static int check_margins_without(const struct meta_state *sm, uint32_t node_id, uint64_t now, char *why, size_t wn)
{
    struct prep_live_ctx lctx = {.exclude = node_id, .now = now};
    struct meta_liveness lv = {.live = prep_live_without, .ctx = &lctx};

    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        int in_log = meta_replica(v, node_id) != NULL;
        int in_stripe = vol_has_stripe_node(v, node_id);
        if (!in_log && !in_stripe)
            continue;

        if (in_log) {
            if (v->kind == META_VOL_REPLICATED) {
                /* ISR must be full (no learner/move in progress, every replica in ISR). */
                for (uint32_t k = 0; k < v->nrep; k++) {
                    if (v->rep[k].learner || v->rep[k].replaces) {
                        snprintf(why, wn, "volume %" PRIu32 " (%s) has a replica move or learner in progress (node %" PRIu32 ")",
                                 v->number, v->name, v->rep[k].node);
                        return -1;
                    }
                }
                if (v->nisr < v->nrep) {
                    snprintf(why, wn, "volume %" PRIu32 " (%s) ISR is not full (%" PRIu32 "/%" PRIu32 ")", v->number,
                             v->name, v->nisr, v->nrep);
                    return -1;
                }
                uint32_t other_live_isr = 0;
                for (uint32_t k = 0; k < v->nrep; k++) {
                    uint32_t u = v->rep[k].node;
                    if (u == node_id)
                        continue;
                    const struct meta_member *um = meta_member(sm, u);
                    if (!um || um->state != META_UP) {
                        snprintf(why, wn, "volume %" PRIu32 " (%s) member node %" PRIu32 " is %s (margin < 1 without node %" PRIu32 ")",
                                 v->number, v->name, u, um ? meta_member_state_name(um->state) : "unknown", node_id);
                        return -1;
                    }
                    if (!cl_heard_fresh(u, now)) {
                        snprintf(why, wn, "volume %" PRIu32 " (%s) member node %" PRIu32 " is not heard fresh (margin < 1 without node %" PRIu32 ")",
                                 v->number, v->name, u, node_id);
                        return -1;
                    }
                    uint64_t urid = 0;
                    int uh = cl_vol_health(u, v->number, now, &urid);
                    if (uh == CL_HEALTH_DAMAGED || uh == CL_HEALTH_LOCAL_FAULT) {
                        snprintf(why, wn,
                                 "volume %" PRIu32 " (%s) member node %" PRIu32 " reports %s (margin < 1 without node %" PRIu32 ")",
                                 v->number, v->name, u, uh == CL_HEALTH_DAMAGED ? "damaged" : "local fault", node_id);
                        return -1;
                    }
                    if (meta_volume_in_isr(v, u))
                        other_live_isr++;
                }
                /* Survivability young margin without N is other_live_isr - 1; must stay >= 1 (and >= min_isr). */
                if ((int)other_live_isr - 1 < 1 || other_live_isr < v->min_isr) {
                    snprintf(why, wn,
                             "volume %" PRIu32 " (%s) would have young margin %d (< 1, or < min_isr %" PRIu32
                             ") without node %" PRIu32,
                             v->number, v->name, (int)other_live_isr - 1, v->min_isr, node_id);
                    return -1;
                }
            } else {
                snprintf(why, wn,
                         "shared volume %" PRIu32 " (%s) does not support planned leadership transfer for node prepare",
                         v->number, v->name);
                return -1;
            }
        }

        /* Settled EC tier check for any EC volume N participates in (or carries leftover EC geometry on). */
        int has_ec = (v->redundancy == META_RED_EC && v->nstripe > 0) ||
                     ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
                      v->conv.orig_redundancy == META_RED_EC && v->nstripe > 0) ||
                     (v->mixed_redundancy == META_RED_EC && v->nstripe > 0);
        if (has_ec) {
            if (in_stripe) {
                for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                    uint32_t u = v->stripe[p];
                    if (v->stripe_pos[p].state == META_STRIPE_FILLING) {
                        snprintf(why, wn,
                                 "volume %" PRIu32 " (%s) stripe pos %" PRIu32 " (node %" PRIu32 ") is filling",
                                 v->number, v->name, p, u);
                        return -1;
                    }
                    if (u == node_id)
                        continue;
                    const struct meta_member *um = meta_member(sm, u);
                    if (!um || um->state != META_UP) {
                        snprintf(why, wn,
                                 "volume %" PRIu32 " (%s) stripe pos %" PRIu32 " (node %" PRIu32
                                 ") is %s (margin < 1 without node %" PRIu32 ")",
                                 v->number, v->name, p, u, um ? meta_member_state_name(um->state) : "unknown", node_id);
                        return -1;
                    }
                    if (!cl_heard_fresh(u, now)) {
                        snprintf(why, wn,
                                 "volume %" PRIu32 " (%s) stripe pos %" PRIu32 " (node %" PRIu32
                                 ") is not heard fresh",
                                 v->number, v->name, p, u);
                        return -1;
                    }
                }
            }
            int settled_without = 0;
            meta_vol_margins(sm, v, &lv, NULL, &settled_without);
            if (settled_without < 1) {
                snprintf(why, wn,
                         "volume %" PRIu32 " (%s) would have settled margin %d (< 1) without node %" PRIu32, v->number,
                         v->name, settled_without, node_id);
                return -1;
            }
        }
    }
    return 0;
}

/* ---- READY predicate (shared with cupgrade_status_admin) ---- */

/* Is it still safe to stop N? Margins of every volume N holds and the voter majority of the metadata group, both
 * evaluated without N. The same predicate admits a prepare and keeps its READY. */
static int prepare_unsafe(const struct meta_state *sm, uint32_t node, uint64_t now, char *why, size_t wn)
{
    if (!cprepare_mutant("preparenoquorum") && cl_raft_quorum_without(node, now, why, wn) != 0)
        return -1;
    if (!cprepare_mutant("preparenomargin") && check_margins_without(sm, node, now, why, wn) != 0)
        return -1;
    return 0;
}

int cprepare_ready_state(const struct meta_state *sm, uint32_t raft_leader, uint64_t now, char *why, size_t wn)
{
    if (why && wn)
        why[0] = '\0';
    if (!sm || !sm->initialised || sm->prepared_node == 0)
        return CPREP_NONE;
    if (cprepare_mutant("preparestayleader"))
        return CPREP_READY;
    uint32_t node = sm->prepared_node;
    if (raft_leader == 0 || raft_leader == node)
        return CPREP_NONE;
    for (uint32_t i = 0; i < sm->nvolumes; i++)
        if (sm->volumes[i].kind == META_VOL_REPLICATED && sm->volumes[i].leader == node)
            return CPREP_NONE;
    /* Drained. READY is said only while N is up, heard and still on the incarnation the prepare began with: an N that
     * is stopped, not heard or back and catching up (out of an ISR) is not a node the caller may stop, so it reads as
     * "draining", never READY (a caller that needs READY after the stop remembers it from before). A replica or voter
     * that died after the prepare was accepted takes READY back, as a fresh prepare would be refused. */
    const struct meta_member *mb = meta_member(sm, node);
    char buf[256];
    if (!why) {
        why = buf;
        wn = sizeof buf;
    }
    if (!mb || mb->state != META_UP || g_obs_node != node || mb->incarnation > g_obs_start_inc ||
        !cl_heard_fresh(node, now))
        return CPREP_NONE;
    if (!cprepare_mutant("preparereadystale") && prepare_unsafe(sm, node, now, why, wn) != 0)
        return CPREP_UNSAFE;
    return CPREP_READY;
}

/* ---- admin handler (CLUSTER_OP_NODE_PREPARE = 30, Raft leader only via r4_admin) ---- */

void cprepare_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    uint32_t node_id = 0, for_s = 0, flags = 0, triple[3] = {0, 0, 0}, target_level = 0;
    if (n != CLUSTER_PREPARE_REQ_LEN) {
        reply_text(conn, reqid, META_ERR_INVALID, "node prepare: expected %u-byte request body (got %zu)",
                   (unsigned)CLUSTER_PREPARE_REQ_LEN, n);
        return;
    }
    if (cprepare_req_decode(body, n, &node_id, &for_s, &flags, triple, &target_level) != 0) {
        reply_text(conn, reqid, META_ERR_INVALID, "node prepare: invalid node id 0");
        return;
    }
    if (flags & ~CLUSTER_PREPARE_CANCEL) {
        reply_text(conn, reqid, META_ERR_INVALID, "node prepare: unknown flags 0x%" PRIx32, flags);
        return;
    }
    const struct meta_state *sm = cl_meta();
    if (!sm || !sm->initialised) {
        reply_text(conn, reqid, CLUSTER_ERR_STATE, "node prepare: cluster is not initialised");
        return;
    }

    if (flags & CLUSTER_PREPARE_CANCEL) {
        if (for_s != 0 || triple[0] != 0 || triple[1] != 0 || triple[2] != 0 || target_level != 0) {
            reply_text(conn, reqid, META_ERR_INVALID, "node prepare --cancel cannot be combined with --to or --for");
            return;
        }
        if (sm->prepared_node == 0) {
            reply_text(conn, reqid, META_ERR_STATE, "node prepare --cancel: no node is currently prepared");
            return;
        }
        if (sm->prepared_node != node_id) {
            reply_text(conn, reqid, META_ERR_STATE,
                       "node prepare --cancel: node %" PRIu32 " is prepared, not node %" PRIu32, sm->prepared_node,
                       node_id);
            return;
        }
        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_node_prepare_end(&e, node_id, META_PREP_END_CANCEL);
        char ok[160];
        snprintf(ok, sizeof ok, "node %" PRIu32 ": prepare cancelled", node_id);
        if (cl_propose_reply(&e, conn, reqid, node_id, ok) == 0)
            cl_say("node prepare: %s", ok);
        return;
    }

    if (sm->mode != META_MODE_REPLICATED) {
        reply_text(conn, reqid, META_ERR_INVALID, "node prepare: supported in replicated cluster mode only");
        return;
    }
    if (for_s == 0 || (uint64_t)for_s * 1000ull > META_HOLD_MAX_MS) {
        reply_text(conn, reqid, META_ERR_INVALID,
                   "node prepare: duration %" PRIu32 " s out of range (expected 1 to 86400 s)", for_s);
        return;
    }
    const struct meta_member *mb = meta_member(sm, node_id);
    if (!mb) {
        reply_text(conn, reqid, META_ERR_NOTFOUND, "node prepare: unknown node %" PRIu32, node_id);
        return;
    }
    if (mb->state == META_OUT || mb->state == META_DESTROYED) {
        reply_text(conn, reqid, META_ERR_STATE, "node prepare: node %" PRIu32 " is %s", node_id,
                   meta_member_state_name(mb->state));
        return;
    }
    if (mb->state == META_DRAINING) {
        reply_text(conn, reqid, META_ERR_STATE, "node prepare: node %" PRIu32 " is draining", node_id);
        return;
    }

    uint32_t ctriple[3] = {0, 0, 0};
    meta_triple(sm, ctriple);
    /* Members that run another triple than the record: a window that `upgrade finish` has not closed yet. */
    for (uint32_t i = 0; i < sm->nmembers; i++) {
        const struct meta_member *um = &sm->members[i];
        struct cluster_build_info bi;
        if (um->state != META_UP)
            continue;
        if (um->id == cl_self()) /* no heartbeat of this node arrives here: its own build is read directly */
            cl_self_build_info(&bi);
        else if (!cluster_member_build(um->id, &bi) || bi.incarnation < um->incarnation)
            continue;
        if (bi.triple[0] != ctriple[0] || bi.triple[1] != ctriple[1] || bi.triple[2] != ctriple[2]) {
            reply_text(conn, reqid, META_ERR_STATE,
                       "node prepare: node %" PRIu32 " runs compat %" PRIu32 " %" PRIu32 " %" PRIu32
                       " but the cluster records %" PRIu32 " %" PRIu32 " %" PRIu32
                       ": a maintenance window is not finished; run tsdb cluster upgrade finish",
                       um->id, bi.triple[0], bi.triple[1], bi.triple[2], ctriple[0], ctriple[1], ctriple[2]);
            return;
        }
    }
    if (triple[0] != ctriple[0] || triple[1] != ctriple[1] || triple[2] != ctriple[2]) {
        reply_text(conn, reqid, META_ERR_INVALID,
                   "node prepare: target compat %" PRIu32 " %" PRIu32 " %" PRIu32 " differs from cluster compat %" PRIu32
                   " %" PRIu32 " %" PRIu32
                   "; this release needs a maintenance window: see its CHANGELOG and docs/cluster-operations.md",
                   triple[0], triple[1], triple[2], ctriple[0], ctriple[1], ctriple[2]);
        return;
    }
    uint32_t cver = meta_cluster_version(sm);
    if (target_level < cver) {
        reply_text(conn, reqid, META_ERR_INVALID,
                   "node prepare: target binary (level %" PRIu32 ") is older than cluster version %" PRIu32,
                   target_level, cver);
        return;
    }

    if (sm->prepared_node != 0 && sm->prepared_node != node_id && !cprepare_mutant("preparetwo")) {
        reply_text(conn, reqid, META_ERR_EXISTS,
                   "node prepare: node %" PRIu32 " is already prepared (one server at a time)", sm->prepared_node);
        return;
    }

    uint64_t now = cl_now_ns();
    {
        char why[384] = {0};
        if (prepare_unsafe(sm, node_id, now, why, sizeof why) != 0) {
            reply_text(conn, reqid, META_ERR_STATE, "node prepare: refused: %s", why);
            return;
        }
    }

    uint64_t wms = cl_wall_ms();
    uint64_t until_ms = wms + (uint64_t)for_s * 1000ull;
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_node_prepare(&e, node_id, until_ms, triple, cl_self());
    char ok[192];
    snprintf(ok, sizeof ok, "node %" PRIu32 ": prepared for %" PRIu32 " s (until %" PRIu64 " ms)", node_id, for_s,
             until_ms);
    if (cl_propose_reply(&e, conn, reqid, node_id, ok) == 0)
        cl_say("node prepare: %s", ok);
}

/* ---- Raft-leader duty (draining, Raft hand-off, completion, expiry) ---- */

static int member_back_in_all_groups(const struct meta_state *sm, uint32_t node, uint64_t now)
{
    int has_stripe = 0;
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        const struct meta_replica *r = meta_replica(v, node);
        if (r) {
            if (v->kind == META_VOL_REPLICATED) {
                if (r->learner || !meta_volume_in_isr(v, node))
                    return 0;
                uint64_t hrid = 0;
                int h = cl_vol_health(node, v->number, now, &hrid);
                if (h == CL_HEALTH_LOCAL_FAULT || h == CL_HEALTH_DAMAGED)
                    return 0;
            }
        }
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            if (v->stripe[p] == node) {
                has_stripe = 1;
                if (v->stripe_pos[p].state != META_STRIPE_WHOLE)
                    return 0;
            }
        }
    }
    if (has_stripe && cl_member_chunk_stores(node) == 0)
        return 0;
    return 1;
}

static uint32_t count_vols_led(const struct meta_state *sm, uint32_t node)
{
    uint32_t c = 0;
    for (uint32_t i = 0; i < sm->nvolumes; i++)
        if (sm->volumes[i].leader == node)
            c++;
    return c;
}

static uint32_t pick_transfer_target(const struct meta_state *sm, const struct meta_volume *v, uint32_t from_node,
                                     uint64_t now)
{
    uint32_t best = 0;
    uint32_t best_led = UINT32_MAX;
    int best_pref = -1;
    for (uint32_t j = 0; j < v->nisr; j++) {
        uint32_t u = v->isr[j];
        if (u == from_node)
            continue;
        const struct meta_member *um = meta_member(sm, u);
        if (!um || um->state != META_UP || !cl_heard_fresh(u, now))
            continue;
        uint64_t urid = 0;
        if (cl_vol_health(u, v->number, now, &urid) == CL_HEALTH_DAMAGED)
            continue;
        int pref = (v->nrep > 0 && v->rep[0].node == u) ? 1 : 0;
        uint32_t led = count_vols_led(sm, u);
        if (!best || pref > best_pref || (pref == best_pref && (led < best_led || (led == best_led && u < best)))) {
            best = u;
            best_pref = pref;
            best_led = led;
        }
    }
    return best;
}

static void propose_prepare_end(uint32_t node, uint8_t reason, uint64_t now, const char *detail)
{
    if (cl_pend_member(node) || (g_end_prop_next_ns && now < g_end_prop_next_ns))
        return;
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_node_prepare_end(&e, node, reason);
    if (cl_propose(&e) == 0) {
        g_end_prop_next_ns = now + PREP_END_RETRY_NS;
        cl_say("node prepare: node %" PRIu32 ": %s; proposing NODE_PREPARE_END (%s)", node, detail,
               meta_prepare_end_reason_name(reason));
    }
}

void cprepare_duty(uint64_t now)
{
    if (!cl_leading()) {
        clear_leader_state();
        return;
    }
    const struct meta_state *sm = cl_meta();
    cprepare_observe(sm);
    if (!sm || !sm->initialised || sm->prepared_node == 0)
        return;

    uint32_t node = sm->prepared_node;
    const struct meta_member *mb = meta_member(sm, node);
    if (!mb || mb->state >= META_OUT)
        return;

    /* 1. Completion check: N rejoined with a strictly higher incarnation (seen in member state AND HBS_BUILD), is UP
     *    and not opening, and is back in every ISR and stripe group it belongs to. */
    if (mb->state == META_UP && cl_heard_fresh(node, now) && !cl_member_opening(node) &&
        mb->incarnation > g_obs_start_inc) {
        struct cluster_build_info bi;
        int have_bi = 0;
        if (node == cl_self()) {
            cl_self_build_info(&bi);
            have_bi = 1;
        } else {
            have_bi = cluster_member_build(node, &bi);
        }
        if (have_bi && bi.incarnation > g_obs_start_inc && bi.incarnation >= mb->incarnation &&
            member_back_in_all_groups(sm, node, now)) {
            char detail[160];
            snprintf(detail, sizeof detail,
                     "rejoined at incarnation %" PRIu64 " (was %" PRIu64 ") and back in every ISR and stripe group",
                     bi.incarnation, g_obs_start_inc);
            propose_prepare_end(node, META_PREP_END_DONE, now, detail);
            return;
        }
    }

    /* 2. Expiry check (proposer's wall clock against recorded prepared_until_ms). */
    uint64_t wms = cl_wall_ms();
    if (sm->prepared_until_ms > 0 && wms >= sm->prepared_until_ms) {
        char detail[128];
        snprintf(detail, sizeof detail, "prepare expired at %" PRIu64 " ms (until %" PRIu64 " ms)", wms,
                 sm->prepared_until_ms);
        propose_prepare_end(node, META_PREP_END_EXPIRED, now, detail);
        return;
    }

    /* Mutant preparestayleader skips draining leaderships while cprepare_is_ready() falsely reports READY. */
    if (cprepare_mutant("preparestayleader"))
        return;

    /* 3. Track any in-flight volume leadership transfer we initiated (one at a time). */
    if (g_xfer_active) {
        const struct meta_volume *tv = meta_volume(sm, g_xfer_vol);
        if (!tv || tv->leader != node) {
            cl_say("node prepare: node %" PRIu32 ": volume %" PRIu32 " leadership moved away (now node %" PRIu32 ")",
                   node, g_xfer_vol, tv ? tv->leader : 0u);
            struct prep_vol_retry *r = retry_get(g_xfer_vol);
            if (r) {
                r->fails = 0;
                r->next_ns = 0;
            }
            g_xfer_active = 0;
            g_xfer_vol = 0;
            g_xfer_dst = 0;
        } else if (ctr_running(g_xfer_vol) || cl_promo_running(g_xfer_vol)) {
            return; /* wait for current transfer to finish */
        } else {
            /* Transfer failed / timed out / cancelled without moving leadership: retry with exponential backoff. */
            struct prep_vol_retry *r = retry_get(g_xfer_vol);
            uint64_t delay = PREP_BACKOFF_MIN_NS;
            if (r) {
                for (uint32_t k = 0; k < r->fails && delay < PREP_BACKOFF_MAX_NS; k++)
                    delay *= 2;
                if (delay > PREP_BACKOFF_MAX_NS)
                    delay = PREP_BACKOFF_MAX_NS;
                r->fails++;
                r->next_ns = now + delay;
            }
            cl_say("node prepare: node %" PRIu32 ": volume %" PRIu32 " transfer to node %" PRIu32
                   " did not complete; retrying in %" PRIu64 " ms",
                   node, g_xfer_vol, g_xfer_dst, delay / MS);
            g_xfer_active = 0;
            g_xfer_vol = 0;
            g_xfer_dst = 0;
        }
    }

    /* 4. Drain volume leaderships off N, one at a time via R4 planned transfers. */
    uint32_t nled = 0;
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        if (v->kind != META_VOL_REPLICATED || v->leader != node)
            continue;
        nled++;
        if (ctr_running(v->number) || cl_promo_running(v->number)) {
            g_xfer_active = 1;
            g_xfer_vol = v->number;
            g_xfer_dst = 0;
            return;
        }
        struct prep_vol_retry *r = retry_get(v->number);
        if (r && r->next_ns && now < r->next_ns)
            continue;
        uint32_t dst = pick_transfer_target(sm, v, node, now);
        if (!dst) {
            if (r) {
                uint64_t delay = PREP_BACKOFF_MIN_NS;
                for (uint32_t k = 0; k < r->fails && delay < PREP_BACKOFF_MAX_NS; k++)
                    delay *= 2;
                if (delay > PREP_BACKOFF_MAX_NS)
                    delay = PREP_BACKOFF_MAX_NS;
                r->fails++;
                r->next_ns = now + delay;
            }
            continue;
        }
        const char *no = ctr_move_start(v->number, dst, now);
        if (!no) {
            cl_say("node prepare: node %" PRIu32 ": started planned transfer of volume %" PRIu32 " to node %" PRIu32
                   " at epoch %" PRIu64,
                   node, v->number, dst, v->epoch);
            g_xfer_active = 1;
            g_xfer_vol = v->number;
            g_xfer_dst = dst;
            return;
        }
        if (r) {
            uint64_t delay = PREP_BACKOFF_MIN_NS;
            for (uint32_t k = 0; k < r->fails && delay < PREP_BACKOFF_MAX_NS; k++)
                delay *= 2;
            if (delay > PREP_BACKOFF_MAX_NS)
                delay = PREP_BACKOFF_MAX_NS;
            r->fails++;
            r->next_ns = now + delay;
        }
        cl_say("node prepare: node %" PRIu32 ": volume %" PRIu32 " transfer to node %" PRIu32 " deferred: %s", node,
               v->number, dst, no);
    }

    if (nled > 0)
        return;

    /* 5. Once N leads zero volumes, hand off Raft leadership if N is the Raft leader. */
    if (node == cl_self()) {
        if (g_raft_xfer_next_ns && now < g_raft_xfer_next_ns)
            return;
        g_raft_xfer_next_ns = now + PREP_RAFT_RETRY_NS;
        uint32_t to = 0;
        int trc = cl_raft_transfer_best(now, &to);
        if (trc == 0) {
            cl_say("node prepare: node %" PRIu32 " leads 0 volumes; transferring Raft leadership to voter %" PRIu32,
                   node, to);
        } else if (trc < 0) {
            cl_say("node prepare: node %" PRIu32 " leads 0 volumes; no eligible voter to transfer Raft leadership to yet",
                   node);
        }
        return;
    }

    /* 6. N leads zero volumes and is not Raft leader: READY, unless stopping it is no longer safe. Log once per
     *    prepared node. */
    char why[256];
    int st = cprepare_ready_state(sm, cl_leader_id(), now, why, sizeof why);
    if (st == CPREP_NONE)
        return;
    if (st == CPREP_UNSAFE) {
        if (g_logged_ready_node == node)
            cl_say("node prepare: node %" PRIu32 " is no longer safe to stop: %s", node, why);
        g_logged_ready_node = 0;
        return;
    }
    if (g_logged_ready_node != node) {
        g_logged_ready_node = node;
        cl_say("node prepare: node %" PRIu32 " is READY for restart/upgrade (leads 0 volumes, not Raft leader)", node);
    }
}
