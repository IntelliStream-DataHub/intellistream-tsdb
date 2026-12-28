/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * R9 pure placement planner (server/place.h; tracks r9-plan and r9-return).
 *
 * Pure module (D7): NO I/O, NO clock reads, NO locks, NO globals mutated inside place_plan, place_volume,
 * place_stripe, or place_rack_survivable. Every input arrives in `struct place_in`; every decision leaves in
 * `struct place_out` (or output arrays for initial placement).
 *
 * Implements:
 *   - Initial log-group (`place_volume`) and EC stripe-group (`place_stripe`) placement obeying §3.2 rules 1-4,
 *     E9 (one position per server; best-effort rack cap minimizing per-rack counts toward ceil((k+m)/racks),
 *     exceeding it only when no other rack has a spare server), and D20.
 *   - Single-rack-loss survivability check (`place_rack_survivable`) for STATUS (E9, D20).
 *   - `place_plan`:
 *       1. `STRIPE_WHOLE` proposals for `META_STRIPE_FILLING` positions whose fill report reports `whole == 1` at the
 *          volume's current `stripe_version` (D10 version barrier).
 *       2. `place_cancel_gone`: a log move whose new server is out of the cluster, or whose new copy has failed, is
 *          cancelled; `place_return` (r9-return, D13): a server that came back takes its positions and copies back.
 *       3. Re-placement of log replicas and EC stripe positions on `META_OUT` / `META_DESTROYED` / `META_DRAINING`
 *          members, faulted replicas (D6, either forwarded from `pout_plan` or reported in `in->members[].faults`),
 *          and active `node replace OLD NEW` intents (D22), ordered by E13 (smallest margin first via
 *          `meta_vol_margins`, OUT/fault/replace before DRAINING, larger byte size first, stable by volume number;
 *          margin <= 0 preempts higher-margin queued and in-flight jobs), respecting `rebuild_max` per server sending
 *          and receiving, one log move per volume, and `rebuild_concurrency` per server for stripe fills.
 *
 * Planted mutants (`in->mutant`; `TSDB_PLACE_MUTANT` parsed once by `place_mutant_env` for tsdbd):
 *   - `orderfifo`      (PLACE_MUT_ORDER_FIFO):       skip E13 margin sorting (FIFO by volume number).
 *   - `rackignored`    (PLACE_MUT_RACK_IGNORED):     ignore E9 / §3.2 rack spreading.
 *   - `twoperserver`   (PLACE_MUT_TWO_PER_SERVER):   place a second replica/position on a server already holding one.
 *   - `moveshrinks`    (PLACE_MUT_MOVE_SHRINKS):     emit REPLICA_REMOVE before the replacement joins.
 *   - `wholenobarrier` (PLACE_MUT_WHOLE_NO_BARRIER): emit STRIPE_WHOLE ignoring `whole == 1` and `stripe_version`.
 *   - `deadtarget`     (PLACE_MUT_DEAD_TARGET):      a move to a server that is out of the cluster is never cancelled.
 *   - `deadlearner`    (PLACE_MUT_DEAD_LEARNER):     a learner on a server that is out counts as a running move.
 *   - `faulttarget`    (PLACE_MUT_FAULT_TARGET):     a move whose new copy has failed (LOCAL_FAULT) is never cancelled.
 *   - `faultlearner`   (PLACE_MUT_FAULT_LEARNER):    a learner whose copy has failed counts as a running move.
 *   - `badagain`       (PLACE_MUT_BAD_AGAIN):        a copy goes to a server where one of the same volume just failed.
 */
#include "place.h"

#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void place_settings_default(struct place_settings *s)
{
    if (!s)
        return;
    *s = (struct place_settings){
        .rebuild_after_s = 1800,
        .opening_hold_s = 3600,
        .failstop_out_s = 60,
        .out_guard_pct = 25,
        .out_guard_hold_s = 7200,
        .repl_retain_down_gb = 64,
        .young_move_pct = 80,
        .young_high_pct = 90,
        .balance_mb_s = 0,
        .rebuild_concurrency = 4,
        .balance = 1,
    };
}

void place_out_init(struct place_out *out)
{
    if (!out)
        return;
    memset(out, 0, sizeof *out);
}

void place_out_free(struct place_out *out)
{
    if (!out)
        return;
    free(out->props);
    free(out->logs);
    memset(out, 0, sizeof *out);
}

int place_out_push(struct place_out *out, const struct place_prop *p)
{
    if (!out || !p)
        return -1;
    if (out->nprops == out->cap_props) {
        uint32_t ncap = out->cap_props ? out->cap_props * 2 : 16;
        struct place_prop *np = realloc(out->props, (size_t)ncap * sizeof *np);
        if (!np)
            return -1;
        out->props = np;
        out->cap_props = ncap;
    }
    out->props[out->nprops++] = *p;
    return 0;
}

int place_out_log(struct place_out *out, const char *fmt, ...)
{
    if (!out || !fmt)
        return -1;
    if (out->nlogs == out->cap_logs) {
        uint32_t ncap = out->cap_logs ? out->cap_logs * 2 : 8;
        struct place_log *nl = realloc(out->logs, (size_t)ncap * sizeof *nl);
        if (!nl)
            return -1;
        out->logs = nl;
        out->cap_logs = ncap;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(out->logs[out->nlogs].msg, sizeof out->logs[out->nlogs].msg, fmt, ap);
    va_end(ap);
    out->nlogs++;
    return 0;
}

int place_mutant_parse(const char *name)
{
#ifdef TSDB_TEST_HOOKS
    if (!name || !*name)
        return PLACE_MUT_NONE;
    if (!strcmp(name, "orderfifo"))
        return PLACE_MUT_ORDER_FIFO;
    if (!strcmp(name, "rackignored"))
        return PLACE_MUT_RACK_IGNORED;
    if (!strcmp(name, "twoperserver"))
        return PLACE_MUT_TWO_PER_SERVER;
    if (!strcmp(name, "moveshrinks"))
        return PLACE_MUT_MOVE_SHRINKS;
    if (!strcmp(name, "wholenobarrier"))
        return PLACE_MUT_WHOLE_NO_BARRIER;
    if (!strcmp(name, "deleteunmarked"))
        return PLACE_MUT_DELETE_UNMARKED;
    if (!strcmp(name, "guardunbounded"))
        return PLACE_MUT_GUARD_UNBOUNDED;
    if (!strcmp(name, "noguard"))
        return PLACE_MUT_NO_GUARD;
    if (!strcmp(name, "holdignored"))
        return PLACE_MUT_HOLD_IGNORED;
    if (!strcmp(name, "openingunbounded"))
        return PLACE_MUT_OPENING_UNBOUNDED;
    if (!strcmp(name, "failstopslow"))
        return PLACE_MUT_FAILSTOP_SLOW;
    if (!strcmp(name, "balanceunbounded"))
        return PLACE_MUT_BALANCE_UNBOUNDED;
    if (!strcmp(name, "loghdd"))
        return PLACE_MUT_LOG_HDD;
    if (!strcmp(name, "mixstripe"))
        return PLACE_MUT_MIX_STRIPE;
    if (!strcmp(name, "placefull"))
        return PLACE_MUT_PLACE_FULL;
    if (!strcmp(name, "takebackwhole"))
        return PLACE_MUT_TAKEBACK_WHOLE;
    if (!strcmp(name, "partialdelnow"))
        return PLACE_MUT_PARTIAL_DEL_NOW;
    if (!strcmp(name, "usechange"))
        return PLACE_MUT_USE_CHANGE;
    if (!strcmp(name, "wholenolive"))
        return PLACE_MUT_WHOLE_NO_LIVE;
    if (!strcmp(name, "targetkept"))
        return PLACE_MUT_TARGET_KEPT;
    if (!strcmp(name, "deadtarget"))
        return PLACE_MUT_DEAD_TARGET;
    if (!strcmp(name, "deadlearner"))
        return PLACE_MUT_DEAD_LEARNER;
    if (!strcmp(name, "faulttarget"))
        return PLACE_MUT_FAULT_TARGET;
    if (!strcmp(name, "faultlearner"))
        return PLACE_MUT_FAULT_LEARNER;
    if (!strcmp(name, "badagain"))
        return PLACE_MUT_BAD_AGAIN;
    if (!strcmp(name, "balancebad"))
        return PLACE_MUT_BALANCE_BAD;
    return -1;
#else
    return (!name || !*name) ? PLACE_MUT_NONE : -1;
#endif
}

int place_mutant_env(void)
{
#ifdef TSDB_TEST_HOOKS
    static _Atomic int cached = -1;
    int v = atomic_load_explicit(&cached, memory_order_relaxed);
    if (v < 0) {
        int m = place_mutant_parse(getenv("TSDB_PLACE_MUTANT"));
        v = m > 0 ? m : PLACE_MUT_NONE;
        atomic_store_explicit(&cached, v, memory_order_relaxed);
    }
    return v;
#else
    return PLACE_MUT_NONE;
#endif
}

/* ------------------------------------------------------------------ pure helpers */

static int32_t member_idx(const struct meta_state *sm, uint32_t id)
{
    if (!sm || !id)
        return -1;
    for (uint32_t i = 0; i < sm->nmembers; i++)
        if (sm->members[i].id == id)
            return (int32_t)i;
    return -1;
}

/* Open-addressed uint32_t -> int32_t hash table built once per planner call to avoid O(N) / O(V) inner scans. */
struct u32_map {
    uint32_t *keys;
    int32_t *vals;
    uint32_t mask;
};

static inline uint32_t u32_hash(uint32_t x)
{
    x ^= x >> 16;
    x *= 0x7feb352du;
    x ^= x >> 15;
    x *= 0x846ca68bu;
    x ^= x >> 16;
    return x;
}

static int u32_map_init(struct u32_map *m, uint32_t count)
{
    uint32_t cap = 16;
    while (cap < count * 2u)
        cap <<= 1;
    m->keys = calloc(cap, sizeof *m->keys);
    m->vals = malloc((size_t)cap * sizeof *m->vals);
    if (!m->keys || !m->vals) {
        free(m->keys);
        free(m->vals);
        m->keys = NULL;
        m->vals = NULL;
        m->mask = 0;
        return -1;
    }
    for (uint32_t i = 0; i < cap; i++)
        m->vals[i] = -1;
    m->mask = cap - 1;
    return 0;
}

static void u32_map_free(struct u32_map *m)
{
    free(m->keys);
    free(m->vals);
    m->keys = NULL;
    m->vals = NULL;
    m->mask = 0;
}

static void u32_map_put(struct u32_map *m, uint32_t key, int32_t val)
{
    if (!m->vals)
        return;
    uint32_t i = u32_hash(key) & m->mask;
    while (m->vals[i] >= 0) {
        if (m->keys[i] == key)
            return;
        i = (i + 1) & m->mask;
    }
    m->keys[i] = key;
    m->vals[i] = val;
}

static inline int32_t u32_map_get(const struct u32_map *m, uint32_t key)
{
    if (!m->vals)
        return -1;
    uint32_t i = u32_hash(key) & m->mask;
    while (m->vals[i] >= 0) {
        if (m->keys[i] == key)
            return m->vals[i];
        i = (i + 1) & m->mask;
    }
    return -1;
}

static int build_sm_map(const struct meta_state *sm, struct u32_map *m)
{
    if (u32_map_init(m, sm ? sm->nmembers : 0) != 0)
        return -1;
    if (sm) {
        for (uint32_t i = 0; i < sm->nmembers; i++)
            u32_map_put(m, sm->members[i].id, (int32_t)i);
    }
    return 0;
}

static void fill_pm_by_mi(const struct place_in *in, const struct u32_map *sm_map,
                          const struct place_member **pm_by_mi)
{
    if (!in || !in->members || !pm_by_mi)
        return;
    for (uint32_t i = 0; i < in->nmembers; i++) {
        int32_t mi = u32_map_get(sm_map, in->members[i].id);
        if (mi >= 0 && !pm_by_mi[mi])
            pm_by_mi[mi] = &in->members[i];
    }
}

/* Intern each member's non-empty rack string into dense ID 0..nracks-1 (-1 for empty rack). */
static int build_rack_ids(const struct meta_state *sm, int32_t *rack_id, uint32_t *nracks_out)
{
    uint32_t nm = sm->nmembers;
    const char **names = calloc(nm ? nm : 1, sizeof *names);
    if (!names)
        return -1;
    uint32_t nr = 0;
    for (uint32_t i = 0; i < nm; i++) {
        const char *rk = sm->members[i].rack;
        if (!rk[0]) {
            rack_id[i] = -1;
            continue;
        }
        int32_t found = -1;
        for (uint32_t r = 0; r < nr; r++) {
            if (strcmp(names[r], rk) == 0) {
                found = (int32_t)r;
                break;
            }
        }
        if (found < 0) {
            found = (int32_t)nr;
            names[nr++] = rk;
        }
        rack_id[i] = found;
    }
    free(names);
    if (nracks_out)
        *nracks_out = nr;
    return 0;
}

static const struct place_member *find_pm(const struct place_in *in, uint32_t id)
{
    if (!in || !in->members)
        return NULL;
    for (uint32_t i = 0; i < in->nmembers; i++)
        if (in->members[i].id == id)
            return &in->members[i];
    return NULL;
}

static int member_heard_fresh_pm(const struct place_in *in, uint32_t id, const struct place_member *pm)
{
    if (!in->members && !in->nmembers)
        return 1;
    if (in->self_id && id == in->self_id)
        return 1;
    if (!pm)
        return 0;
    uint64_t timeout_ms = in->sm->set.node_timeout_ms ? in->sm->set.node_timeout_ms : 3000ull;
    return pm->heard_age_ms < timeout_ms;
}

static uint32_t replace_target_of(const struct place_in *in, uint32_t old_node)
{
    if (!in->replaces)
        return 0;
    for (uint32_t i = 0; i < in->nreplaces; i++)
        if (in->replaces[i].old_node == old_node && in->replaces[i].new_node != 0)
            return in->replaces[i].new_node;
    return 0;
}

static int is_replace_old(const struct place_in *in, uint32_t id)
{
    return replace_target_of(in, id) != 0;
}

/* ------------------------------------------------------------------ R13 capability, class & fill helpers */

static uint64_t sat_add_u64(uint64_t a, uint64_t b)
{
    return UINT64_MAX - a < b ? UINT64_MAX : a + b;
}

static uint32_t effective_young_move_pct(const struct place_in *in)
{
    if (in && in->set.young_move_pct)
        return in->set.young_move_pct;
    if (in && in->sm && in->sm->set.young_move_pct)
        return in->sm->set.young_move_pct;
    return 80u;
}

static const struct place_disk_usage *find_disk_usage_hint(const struct place_member *pm, const uint8_t store_id[16],
                                                           uint32_t hint)
{
    if (!pm || !pm->disks || pm->ndisks == 0)
        return NULL;
    if (hint < pm->ndisks && memcmp(pm->disks[hint].store_id, store_id, 16) == 0)
        return &pm->disks[hint];
    for (uint32_t i = 0; i < pm->ndisks; i++)
        if (memcmp(pm->disks[i].store_id, store_id, 16) == 0)
            return &pm->disks[i];
    return NULL;
}

static const struct place_disk_usage *find_disk_usage(const struct place_member *pm, const uint8_t store_id[16])
{
    return find_disk_usage_hint(pm, store_id, 0);
}

uint8_t place_disks_chunk_class(const struct meta_disk *disks, uint32_t ndisks)
{
    if (!disks || ndisks == 0)
        return META_DISK_NONE;
    uint8_t cls = META_DISK_NONE;
    for (uint32_t i = 0; i < ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &disks[i];
        if (d->state != META_STORE_UP || !(d->uses & META_DISK_USE_CHUNK))
            continue;
        if (d->disk_class > cls)
            cls = d->disk_class; /* HDD(3) > SSD(2) > NVME(1) */
    }
    if (cls != META_DISK_NONE)
        return cls;
    /* Fallback to non-DESTROYED chunk disks so transient store DOWN does not erase class identity in STATUS. */
    for (uint32_t i = 0; i < ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &disks[i];
        if (d->state == META_STORE_DESTROYED || !(d->uses & META_DISK_USE_CHUNK))
            continue;
        if (d->disk_class > cls)
            cls = d->disk_class;
    }
    return cls;
}

uint8_t place_member_chunk_class(const struct meta_member *mb)
{
    return mb ? place_disks_chunk_class(mb->disks, mb->ndisks) : META_DISK_NONE;
}

int place_stripe_mixed_class(const struct meta_state *sm, const struct meta_volume *v)
{
    if (!sm || !v || v->redundancy != META_RED_EC)
        return 0;
    uint32_t active = (uint32_t)v->ec_k + v->ec_m;
    if (active > v->nstripe)
        active = v->nstripe;
    if (active > META_STRIPE_MAX)
        active = META_STRIPE_MAX;
    uint8_t first = META_DISK_NONE;
    for (uint32_t p = 0; p < active; p++) {
        const struct meta_member *mb = meta_member(sm, v->stripe[p]);
        uint8_t cls = place_member_chunk_class(mb);
        if (cls == META_DISK_NONE)
            continue;
        if (first == META_DISK_NONE)
            first = cls;
        else if (cls != first)
            return 1;
    }
    return 0;
}

/* Compute cluster-wide chunk store fill mark in ppm (0..1000000) per §5.6 / E53:
 *   mark = full * (1 - largest_domain_share), with full = 95% (950000 ppm; rebuilds may use up to full),
 *   fallback 90% if only 1 failure domain exists. Runs in O(N * D) using precomputed pm_by_mi and rack_id. */
static uint64_t chunk_fill_mark_ppm_fast(const struct place_in *in, const struct place_member *const *pm_by_mi,
                                         const int32_t *rack_id, uint32_t nracks)
{
    if (!in || !in->sm || in->sm->nmembers == 0)
        return 900000ull;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    int all_racked = 1;
    uint64_t total_cap = 0;
    uint32_t nstorage = 0;
    uint64_t max_node = 0;
    uint64_t *rack_cap = (rack_id && nracks > 0) ? calloc(nracks, sizeof *rack_cap) : NULL;
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0)
            continue;
        const struct place_member *pm = pm_by_mi ? pm_by_mi[i] : find_pm(in, mb->id);
        uint64_t mcap = 0;
        for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
            const struct meta_disk *dk = &mb->disks[d];
            if (dk->state != META_STORE_UP || !(dk->uses & META_DISK_USE_CHUNK))
                continue;
            const struct place_disk_usage *du = find_disk_usage_hint(pm, dk->store_id, d);
            uint64_t sz = (du && du->size_bytes > 0) ? du->size_bytes : dk->size_bytes;
            mcap = sat_add_u64(mcap, sz);
        }
        if (mcap == 0)
            continue;
        nstorage++;
        total_cap = sat_add_u64(total_cap, mcap);
        if (mcap > max_node)
            max_node = mcap;
        if (!mb->rack[0])
            all_racked = 0;
        else if (rack_cap && rack_id[i] >= 0)
            rack_cap[rack_id[i]] = sat_add_u64(rack_cap[rack_id[i]], mcap);
    }
    if (total_cap == 0 || nstorage <= 1) {
        free(rack_cap);
        return 900000ull;
    }
    uint64_t max_dom = 0;
    if (all_racked && rack_cap) {
        for (uint32_t r = 0; r < nracks; r++)
            if (rack_cap[r] > max_dom)
                max_dom = rack_cap[r];
    } else if (!all_racked) {
        max_dom = max_node;
    } else {
        /* Fallback if rack_cap allocation failed. */
        for (uint32_t i = 0; i < nm; i++) {
            const struct meta_member *mb = &sm->members[i];
            if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0)
                continue;
            int seen = 0;
            for (uint32_t j = 0; j < i; j++) {
                if (sm->members[j].state < META_OUT && sm->members[j].role != META_ROLE_COMPUTE &&
                    sm->members[j].ndisks > 0 && !strcmp(sm->members[j].rack, mb->rack)) {
                    seen = 1;
                    break;
                }
            }
            if (seen)
                continue;
            uint64_t dcap = 0;
            for (uint32_t j = i; j < nm; j++) {
                const struct meta_member *mj = &sm->members[j];
                if (mj->state >= META_OUT || mj->role == META_ROLE_COMPUTE || mj->ndisks == 0 ||
                    strcmp(mj->rack, mb->rack) != 0)
                    continue;
                const struct place_member *pm = pm_by_mi ? pm_by_mi[j] : find_pm(in, mj->id);
                for (uint32_t d = 0; d < mj->ndisks && d < META_DISKS_MAX; d++) {
                    const struct meta_disk *dk = &mj->disks[d];
                    if (dk->state != META_STORE_UP || !(dk->uses & META_DISK_USE_CHUNK))
                        continue;
                    const struct place_disk_usage *du = find_disk_usage_hint(pm, dk->store_id, d);
                    uint64_t sz = (du && du->size_bytes > 0) ? du->size_bytes : dk->size_bytes;
                    dcap = sat_add_u64(dcap, sz);
                }
            }
            if (dcap > max_dom)
                max_dom = dcap;
        }
    }
    free(rack_cap);
    if (max_dom >= total_cap)
        return 900000ull;
    return (uint64_t)(((__uint128_t)950000ull * (total_cap - max_dom)) / total_cap);
}

static uint64_t chunk_fill_mark_ppm(const struct place_in *in)
{
    if (!in || !in->sm || in->sm->nmembers == 0)
        return 900000ull;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    struct u32_map sm_map = {0};
    const struct place_member **pm_by_mi = calloc(nm, sizeof *pm_by_mi);
    int32_t *rack_id = malloc((size_t)nm * sizeof *rack_id);
    uint32_t nracks = 0;
    if (pm_by_mi && rack_id && build_sm_map(sm, &sm_map) == 0 && build_rack_ids(sm, rack_id, &nracks) == 0) {
        fill_pm_by_mi(in, &sm_map, pm_by_mi);
        uint64_t res = chunk_fill_mark_ppm_fast(in, pm_by_mi, rack_id, nracks);
        u32_map_free(&sm_map);
        free(pm_by_mi);
        free(rack_id);
        return res;
    }
    u32_map_free(&sm_map);
    free(pm_by_mi);
    free(rack_id);
    return chunk_fill_mark_ppm_fast(in, NULL, NULL, 0);
}

static int member_log_eval_pm(const struct place_in *in, const struct meta_member *mb, const struct place_member *pm,
                              uint64_t add_bytes, int *fast_out, uint64_t *young_ppm_out, const char **why_out)
{
    if (fast_out)
        *fast_out = 1;
    if (young_ppm_out)
        *young_ppm_out = 0;
    if (!in || !in->sm || !mb) {
        if (why_out)
            *why_out = "unknown member";
        return 0;
    }
    int has_fast = (mb->ndisks == 0) || meta_member_has_fast_disk(mb);
    if (fast_out)
        *fast_out = has_fast;
    if (in->mutant != PLACE_MUT_LOG_HDD) {
        if (mb->role == META_ROLE_STORAGE) {
            if (why_out)
                *why_out = "the node's role is storage-only";
            return 0;
        }
        if (mb->addr[0] && !meta_addr_has_client_port(mb->addr)) {
            if (why_out)
                *why_out = "the node has no client port (storage-only)";
            return 0;
        }
        if (mb->ndisks > 0 && !(meta_member_effective_cap(mb) & META_CAP_COMPUTE)) {
            if (why_out)
                *why_out = "the node is not compute-capable";
            return 0;
        }
    }
    if (mb->ndisks == 0)
        return 1;

    uint32_t mark = effective_young_move_pct(in);
    /* has_fast == meta_member_has_fast_disk(mb) here since mb->ndisks > 0. */
    int use_fast = has_fast;
    uint32_t n_elig = 0, n_avail = 0;
    int have_ppm = 0;
    uint64_t best_ppm = 0;
    for (uint32_t i = 0; i < mb->ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &mb->disks[i];
        if (d->state != META_STORE_UP)
            continue;
        if (use_fast) {
            if (!meta_disk_class_fast(d->disk_class))
                continue;
        } else if (in->sm->set.log_on_hdd || in->mutant == PLACE_MUT_LOG_HDD) {
            if (d->disk_class != META_DISK_HDD)
                continue;
        } else {
            continue;
        }
        n_elig++;
        const struct place_disk_usage *du = find_disk_usage_hint(pm, d->store_id, i);
        if (!du || !du->have_usage || du->size_bytes == 0) {
            n_avail++;
            continue;
        }
        /* E53 / §15.4: young marks on a shared disk (LOG|CHUNK) are of the room its chunks leave. */
        uint64_t denom = du->size_bytes;
        if ((d->uses & META_DISK_USE_CHUNK) && du->chunk_bytes > 0)
            denom = du->size_bytes > du->chunk_bytes ? du->size_bytes - du->chunk_bytes : 0;
        uint64_t proj = sat_add_u64(du->young_bytes, add_bytes);
        int full = (denom == 0) || ((__uint128_t)proj * 100u >= (__uint128_t)mark * denom);
        uint64_t ppm = denom ? (uint64_t)(((__uint128_t)proj * 1000000ull) / denom) : 1000000ull;
        if (ppm > 1000000ull)
            ppm = 1000000ull;
        if (!full || in->mutant == PLACE_MUT_PLACE_FULL) {
            n_avail++;
            if (!have_ppm || ppm < best_ppm) {
                best_ppm = ppm;
                have_ppm = 1;
            }
        }
    }
    if (n_elig > 0 && n_avail == 0) {
        if (why_out)
            *why_out = "all eligible fast disks are at or above young_move_pct";
        return 0;
    }
    if (have_ppm && young_ppm_out)
        *young_ppm_out = best_ppm;
    return 1;
}

static int member_log_eval(const struct place_in *in, const struct meta_member *mb, uint64_t add_bytes, int *fast_out,
                           uint64_t *young_ppm_out, const char **why_out)
{
    return member_log_eval_pm(in, mb, mb ? find_pm(in, mb->id) : NULL, add_bytes, fast_out, young_ppm_out, why_out);
}

int place_member_log_ok(const struct place_in *in, const struct meta_member *mb, uint64_t add_bytes,
                        const char **why_out)
{
    return member_log_eval(in, mb, add_bytes, NULL, NULL, why_out);
}

static int member_stripe_eval_pm(const struct place_in *in, const struct meta_member *mb, const struct place_member *pm,
                                 int is_rebuild, uint64_t mark_ppm, uint64_t *chunk_ppm_out, const char **why_out)
{
    if (chunk_ppm_out)
        *chunk_ppm_out = 0;
    if (!in || !in->sm || !mb) {
        if (why_out)
            *why_out = "unknown member";
        return 0;
    }
    int allow_use_change = (in->mutant == PLACE_MUT_USE_CHANGE && is_rebuild);
    if (!allow_use_change) {
        if (mb->role == META_ROLE_COMPUTE) {
            if (why_out)
                *why_out = "the node's role is compute-only";
            return 0;
        }
        if (mb->ndisks > 0 && !(meta_member_effective_cap(mb) & META_CAP_STORAGE)) {
            if (why_out)
                *why_out = "the node is not storage-capable";
            return 0;
        }
        if ((pm ? pm->chunk_stores : 0u) == 0) {
            if (why_out)
                *why_out = "the node has no chunk stores up";
            return 0;
        }
    }
    if (mb->ndisks == 0)
        return 1;

    uint64_t eff_mark = is_rebuild ? 950000ull : mark_ppm;
    uint32_t n_elig = 0, n_avail = 0;
    int have_ppm = 0;
    uint64_t best_ppm = 0;
    for (uint32_t i = 0; i < mb->ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &mb->disks[i];
        if (d->state != META_STORE_UP || !(d->uses & META_DISK_USE_CHUNK))
            continue;
        n_elig++;
        const struct place_disk_usage *du = find_disk_usage_hint(pm, d->store_id, i);
        if (!du || !du->have_usage || du->size_bytes == 0) {
            n_avail++;
            continue;
        }
        uint64_t cppm = (uint64_t)(((__uint128_t)du->chunk_bytes * 1000000ull) / du->size_bytes);
        if (cppm > 1000000ull)
            cppm = 1000000ull;
        int full = (cppm >= eff_mark);
        /* Shared disk (LOG|CHUNK) young reserve (E50, §15.4): keep >= max(10% of size, 2 * 7-day peak of young-tier
         * bytes). A member remains eligible while at least one UP chunk store is below the mark. */
        if (!full && !is_rebuild && (d->uses & META_DISK_USE_LOG)) {
            uint64_t reserve = du->size_bytes / 10u;
            uint64_t peak = du->young_peak_7d > du->young_bytes ? du->young_peak_7d : du->young_bytes;
            uint64_t y2 = peak > (UINT64_MAX / 2u) ? UINT64_MAX : peak * 2u;
            if (y2 > reserve)
                reserve = y2;
            if (du->size_bytes <= du->chunk_bytes || (du->size_bytes - du->chunk_bytes) < reserve)
                full = 1;
        }
        if (!full || in->mutant == PLACE_MUT_PLACE_FULL) {
            n_avail++;
            if (!have_ppm || cppm < best_ppm) {
                best_ppm = cppm;
                have_ppm = 1;
            }
        }
    }
    if (n_elig > 0 && n_avail == 0) {
        if (why_out)
            *why_out = "all chunk stores are past the fill mark";
        return 0;
    }
    if (have_ppm && chunk_ppm_out)
        *chunk_ppm_out = best_ppm;
    return 1;
}

static int member_stripe_eval(const struct place_in *in, const struct meta_member *mb, int is_rebuild,
                              uint64_t mark_ppm, uint64_t *chunk_ppm_out, const char **why_out)
{
    return member_stripe_eval_pm(in, mb, mb ? find_pm(in, mb->id) : NULL, is_rebuild, mark_ppm, chunk_ppm_out,
                                 why_out);
}

int place_member_stripe_ok_mark(const struct place_in *in, const struct meta_member *mb, int is_rebuild,
                                uint64_t mark_ppm, const char **why_out)
{
    return member_stripe_eval(in, mb, is_rebuild, mark_ppm, NULL, why_out);
}

int place_member_stripe_ok(const struct place_in *in, const struct meta_member *mb, int is_rebuild,
                           const char **why_out)
{
    uint64_t mark_ppm = is_rebuild ? 950000ull : chunk_fill_mark_ppm(in);
    return member_stripe_eval(in, mb, is_rebuild, mark_ppm, NULL, why_out);
}

static int vol_has_rep(const struct meta_volume *v, uint32_t node)
{
    for (uint32_t i = 0; i < v->nrep; i++)
        if (v->rep[i].node == node)
            return 1;
    return 0;
}

static int vol_has_stripe(const struct meta_volume *v, uint32_t node)
{
    for (uint32_t i = 0; i < v->nstripe && i < META_STRIPE_MAX; i++)
        if (v->stripe[i] == node)
            return 1;
    return 0;
}

/* Precompute symmetric nm x nm co-location matrices for §3.2 rule 4 pair spreading in O(nvolumes * group^2). */
static void build_pair_matrices(const struct meta_state *sm, const struct u32_map *sm_map, uint32_t *log_pairs,
                                uint32_t *stripe_pairs)
{
    uint32_t nm = sm->nmembers;
    if (!nm)
        return;
    for (uint32_t vi = 0; vi < sm->nvolumes; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (log_pairs && v->kind == META_VOL_REPLICATED) {
            int32_t idx[META_REPLICAS_MAX];
            uint32_t cnt = 0;
            for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
                int32_t mi = sm_map ? u32_map_get(sm_map, v->rep[k].node) : member_idx(sm, v->rep[k].node);
                if (mi >= 0)
                    idx[cnt++] = mi;
            }
            for (uint32_t a = 0; a < cnt; a++)
                for (uint32_t b = a + 1; b < cnt; b++) {
                    log_pairs[(size_t)idx[a] * nm + (size_t)idx[b]]++;
                    log_pairs[(size_t)idx[b] * nm + (size_t)idx[a]]++;
                }
        }
        if (stripe_pairs && v->nstripe > 0) {
            int32_t idx[META_STRIPE_MAX];
            uint32_t cnt = 0;
            for (uint32_t k = 0; k < v->nstripe && k < META_STRIPE_MAX; k++) {
                int32_t mi = sm_map ? u32_map_get(sm_map, v->stripe[k]) : member_idx(sm, v->stripe[k]);
                if (mi >= 0)
                    idx[cnt++] = mi;
            }
            for (uint32_t a = 0; a < cnt; a++)
                for (uint32_t b = a + 1; b < cnt; b++) {
                    stripe_pairs[(size_t)idx[a] * nm + (size_t)idx[b]]++;
                    stripe_pairs[(size_t)idx[b] * nm + (size_t)idx[a]]++;
                }
        }
    }
}

/* ------------------------------------------------------------------ initial placement (moved from cluster.c) */

int place_volume(const struct place_in *in, uint32_t n, uint32_t *nodes)
{
    if (!in || !in->sm || !nodes || n == 0 || n > META_REPLICAS_MAX)
        return -1;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    if (nm < n)
        return -1;
    struct u32_map sm_map = {0};
    const struct place_member **pm_by_mi = calloc(nm, sizeof *pm_by_mi);
    int32_t *rack_id = malloc((size_t)nm * sizeof *rack_id);
    uint32_t *all_holds = calloc(nm, sizeof *all_holds);
    uint32_t *all_leads = calloc(nm, sizeof *all_leads);
    uint32_t *cand = calloc(nm, sizeof *cand);
    uint32_t *leads = calloc(nm, sizeof *leads);
    uint32_t *holds = calloc(nm, sizeof *holds);
    uint8_t *fast = calloc(nm, sizeof *fast);
    uint64_t *yppm = calloc(nm, sizeof *yppm);
    uint8_t *used = calloc(nm, sizeof *used);
    uint32_t *log_pairs = calloc((size_t)nm * nm, sizeof *log_pairs);
    if (!pm_by_mi || !rack_id || !all_holds || !all_leads || !cand || !leads || !holds || !fast || !yppm || !used ||
        !log_pairs || build_sm_map(sm, &sm_map) != 0 || build_rack_ids(sm, rack_id, NULL) != 0) {
        u32_map_free(&sm_map);
        free(pm_by_mi);
        free(rack_id);
        free(all_holds);
        free(all_leads);
        free(cand);
        free(leads);
        free(holds);
        free(fast);
        free(yppm);
        free(used);
        free(log_pairs);
        return -1;
    }
    fill_pm_by_mi(in, &sm_map, pm_by_mi);
    build_pair_matrices(sm, &sm_map, log_pairs, NULL);
    for (uint32_t v = 0; v < sm->nvolumes; v++) {
        const struct meta_volume *mv = &sm->volumes[v];
        for (uint32_t k = 0; k < mv->nrep; k++) {
            int32_t mi = u32_map_get(&sm_map, mv->rep[k].node);
            if (mi >= 0) {
                all_holds[mi]++;
                all_leads[mi] += (k == 0);
            }
        }
    }
    uint32_t nc = 0, nfast = 0;
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        const struct place_member *pm = pm_by_mi[i];
        if (mb->state != META_UP || !(mb->flags & META_MF_VOLUMES_OK) || is_replace_old(in, mb->id) ||
            (pm && pm->adopt_old != 0) || !member_heard_fresh_pm(in, mb->id, pm))
            continue;
        int is_fast = 1;
        uint64_t ppm = 0;
        if (!member_log_eval_pm(in, mb, pm, 0, &is_fast, &ppm, NULL))
            continue;
        holds[nc] = all_holds[i];
        leads[nc] = all_leads[i];
        fast[nc] = (uint8_t)(is_fast != 0);
        yppm[nc] = ppm;
        nfast += fast[nc];
        cand[nc++] = i;
    }
    int rc = -1;
    if (nc < n)
        goto done;
    /* E50: with log_on_hdd, HDD-only servers are used only when fewer than n fast servers qualify. */
    int fast_only = (in->mutant != PLACE_MUT_LOG_HDD && nfast >= n);
    int racks = (in->mutant != PLACE_MUT_RACK_IGNORED);
    for (uint32_t i = 0; i < nc && racks; i++) {
        if (fast_only && !fast[i])
            continue;
        if (rack_id[cand[i]] < 0)
            racks = 0;
    }
    int32_t picked_mi[META_REPLICAS_MAX];
    for (uint32_t k = 0; k < n; k++) {
        int best = -1;
        uint32_t best_rack = UINT32_MAX, best_pairs = UINT32_MAX;
        for (uint32_t i = 0; i < nc; i++) {
            if (fast_only && !fast[i])
                continue;
            if (in->mutant == PLACE_MUT_TWO_PER_SERVER && k > 0) {
                /* Planted mutant: intentionally pick an already-used server if one exists. */
                if (!used[i])
                    continue;
            } else if (used[i]) {
                continue;
            }
            const struct meta_member *mb = &sm->members[cand[i]];
            uint32_t rack_used = 0;
            if (racks) {
                int32_t ri = rack_id[cand[i]];
                for (uint32_t j = 0; j < k; j++)
                    if (ri == rack_id[picked_mi[j]])
                        rack_used++;
            }
            uint32_t pairs = 0;
            for (uint32_t j = 0; j < k; j++)
                pairs += log_pairs[(size_t)cand[i] * nm + (size_t)picked_mi[j]];
            int better = 0;
            if (best < 0) {
                better = 1;
            } else if (in->mutant != PLACE_MUT_LOG_HDD && fast[i] != fast[best]) {
                better = fast[i] > fast[best];
            } else if (rack_used != best_rack) {
                better = rack_used < best_rack;
            } else if (k == 0) {
                if (leads[i] != leads[best])
                    better = leads[i] < leads[best];
                else if (holds[i] != holds[best])
                    better = holds[i] < holds[best];
                else if (yppm[i] != yppm[best])
                    better = yppm[i] < yppm[best];
                else
                    better = mb->id < sm->members[cand[best]].id;
            } else {
                if (holds[i] != holds[best])
                    better = holds[i] < holds[best];
                else if (yppm[i] != yppm[best])
                    better = yppm[i] < yppm[best];
                else if (pairs != best_pairs)
                    better = pairs < best_pairs;
                else
                    better = mb->id < sm->members[cand[best]].id;
            }
            if (better) {
                best = (int)i;
                best_rack = rack_used;
                best_pairs = pairs;
            }
        }
        if (best < 0)
            goto done;
        used[best] = 1;
        picked_mi[k] = (int32_t)cand[best];
        nodes[k] = sm->members[cand[best]].id;
    }
    rc = 0;
done:
    u32_map_free(&sm_map);
    free(pm_by_mi);
    free(rack_id);
    free(all_holds);
    free(all_leads);
    free(log_pairs);
    free(cand);
    free(leads);
    free(holds);
    free(fast);
    free(yppm);
    free(used);
    return rc;
}

static int stripe_pick_greedy(const struct place_in *in, const uint32_t *cand, const uint32_t *holds,
                              const uint64_t *cppm, const uint8_t *ccls, const int32_t *rack_id, uint32_t nc,
                              uint8_t filter_cls, int racks, const uint32_t *stripe_pairs, uint32_t ns,
                              uint32_t *out_stripe, uint32_t *max_rack_out)
{
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    uint8_t *used = calloc(nc, sizeof *used);
    if (!used)
        return -1;
    int32_t picked_mi[META_STRIPE_MAX];
    int rc = -1;
    for (uint32_t k = 0; k < ns; k++) {
        int best = -1;
        uint32_t best_rack = UINT32_MAX, best_pairs = UINT32_MAX;
        for (uint32_t i = 0; i < nc; i++) {
            if (filter_cls && ccls[i] != filter_cls)
                continue;
            if (in->mutant == PLACE_MUT_TWO_PER_SERVER && k > 0) {
                if (!used[i])
                    continue;
            } else if (used[i]) {
                continue;
            }
            const struct meta_member *mb = &sm->members[cand[i]];
            uint32_t rack_cnt = 0;
            if (racks) {
                int32_t ri = rack_id[cand[i]];
                for (uint32_t j = 0; j < k; j++)
                    if (ri == rack_id[picked_mi[j]])
                        rack_cnt++;
            }
            uint32_t pairs = 0;
            for (uint32_t j = 0; j < k; j++)
                pairs += stripe_pairs[(size_t)cand[i] * nm + (size_t)picked_mi[j]];
            int better = 0;
            if (best < 0) {
                better = 1;
            } else if (rack_cnt != best_rack) {
                better = rack_cnt < best_rack;
            } else if (holds[i] != holds[best]) {
                better = holds[i] < holds[best];
            } else if (cppm[i] != cppm[best]) {
                better = cppm[i] < cppm[best];
            } else if (pairs != best_pairs) {
                better = pairs < best_pairs;
            } else {
                better = mb->id < sm->members[cand[best]].id;
            }
            if (better) {
                best = (int)i;
                best_rack = rack_cnt;
                best_pairs = pairs;
            }
        }
        if (best < 0)
            goto done;
        used[best] = 1;
        picked_mi[k] = (int32_t)cand[best];
        out_stripe[k] = sm->members[cand[best]].id;
    }
    if (max_rack_out) {
        uint32_t mx = 0;
        if (racks) {
            for (uint32_t a = 0; a < ns; a++) {
                int32_t ra = rack_id[picked_mi[a]];
                uint32_t cnt = 0;
                for (uint32_t b = 0; b < ns; b++)
                    if (ra == rack_id[picked_mi[b]])
                        cnt++;
                if (cnt > mx)
                    mx = cnt;
            }
        }
        *max_rack_out = mx;
    }
    rc = 0;
done:
    free(used);
    return rc;
}

int place_stripe(const struct place_in *in, uint32_t ns, uint32_t *stripe, uint32_t *qualify)
{
    if (qualify)
        *qualify = 0;
    if (!in || !in->sm || !stripe || ns == 0 || ns > META_STRIPE_MAX)
        return -1;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    if (nm == 0)
        return -1;
    struct u32_map sm_map = {0};
    const struct place_member **pm_by_mi = calloc(nm, sizeof *pm_by_mi);
    int32_t *rack_id = malloc((size_t)nm * sizeof *rack_id);
    uint32_t *all_holds = calloc(nm, sizeof *all_holds);
    uint32_t *cand = calloc(nm, sizeof *cand);
    uint32_t *holds = calloc(nm, sizeof *holds);
    uint64_t *cppm = calloc(nm, sizeof *cppm);
    uint8_t *ccls = calloc(nm, sizeof *ccls);
    uint32_t *stripe_pairs = calloc((size_t)nm * nm, sizeof *stripe_pairs);
    uint32_t nracks = 0;
    if (!pm_by_mi || !rack_id || !all_holds || !cand || !holds || !cppm || !ccls || !stripe_pairs ||
        build_sm_map(sm, &sm_map) != 0 || build_rack_ids(sm, rack_id, &nracks) != 0) {
        u32_map_free(&sm_map);
        free(pm_by_mi);
        free(rack_id);
        free(all_holds);
        free(cand);
        free(holds);
        free(cppm);
        free(ccls);
        free(stripe_pairs);
        return -1;
    }
    fill_pm_by_mi(in, &sm_map, pm_by_mi);
    build_pair_matrices(sm, &sm_map, NULL, stripe_pairs);
    for (uint32_t v = 0; v < sm->nvolumes; v++) {
        const struct meta_volume *mv = &sm->volumes[v];
        for (uint32_t k = 0; k < mv->nstripe && k < META_STRIPE_MAX; k++) {
            int32_t mi = u32_map_get(&sm_map, mv->stripe[k]);
            if (mi >= 0)
                all_holds[mi]++;
        }
    }
    uint64_t mark_ppm = chunk_fill_mark_ppm_fast(in, pm_by_mi, rack_id, nracks);
    uint32_t nc = 0;
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        const struct place_member *pm = pm_by_mi[i];
        if (mb->state != META_UP || !(mb->flags & META_MF_VOLUMES_OK) || is_replace_old(in, mb->id) ||
            (pm && pm->adopt_old != 0) || !member_heard_fresh_pm(in, mb->id, pm))
            continue;
        uint64_t ppm = 0;
        if (!member_stripe_eval_pm(in, mb, pm, 0, mark_ppm, &ppm, NULL))
            continue;
        holds[nc] = all_holds[i];
        cppm[nc] = ppm;
        ccls[nc] = place_member_chunk_class(mb);
        cand[nc++] = i;
    }
    if (qualify)
        *qualify = nc;
    int rc = -1;
    if (nc < ns)
        goto done;
    int racks = (in->mutant != PLACE_MUT_RACK_IGNORED);
    for (uint32_t i = 0; i < nc && racks; i++)
        if (rack_id[cand[i]] < 0)
            racks = 0;

    uint32_t all_stripe[META_STRIPE_MAX];
    uint32_t all_max_rack = 0;
    if (stripe_pick_greedy(in, cand, holds, cppm, ccls, rack_id, nc, 0, racks, stripe_pairs, ns, all_stripe,
                           &all_max_rack) != 0)
        goto done;

    /* E50 / E51 / §15.3: prefer a single-class stripe group (by chunk-use disks) when k + m members of one class
     * pass E9's rules (distinct servers and same rack spread); capacity class (HDD) before SSD before NVMe. */
    if (in->mutant != PLACE_MUT_MIX_STRIPE) {
        static const uint8_t cls_order[3] = {META_DISK_HDD, META_DISK_SSD, META_DISK_NVME};
        int have_single = 0;
        uint32_t best_cls_rack = UINT32_MAX;
        uint32_t best_cls_stripe[META_STRIPE_MAX];
        for (size_t ci = 0; ci < 3; ci++) {
            uint8_t cls = cls_order[ci];
            uint32_t cnt = 0;
            for (uint32_t i = 0; i < nc; i++)
                cnt += (ccls[i] == cls);
            if (cnt < ns)
                continue;
            uint32_t cur_stripe[META_STRIPE_MAX];
            uint32_t cur_rack = 0;
            if (stripe_pick_greedy(in, cand, holds, cppm, ccls, rack_id, nc, cls, racks, stripe_pairs, ns, cur_stripe,
                                   &cur_rack) != 0)
                continue;
            if (racks && cur_rack > all_max_rack)
                continue; /* single class would sacrifice E9 rack spread: allow mixed fallback */
            if (!have_single || cur_rack < best_cls_rack) {
                have_single = 1;
                best_cls_rack = cur_rack;
                memcpy(best_cls_stripe, cur_stripe, ns * sizeof(uint32_t));
            }
        }
        if (have_single) {
            memcpy(stripe, best_cls_stripe, ns * sizeof(uint32_t));
            rc = 0;
            goto done;
        }
    }

    memcpy(stripe, all_stripe, ns * sizeof(uint32_t));
    rc = 0;
done:
    u32_map_free(&sm_map);
    free(pm_by_mi);
    free(rack_id);
    free(all_holds);
    free(stripe_pairs);
    free(cand);
    free(holds);
    free(cppm);
    free(ccls);
    return rc;
}

/* ------------------------------------------------------------------ rack-loss survivability (E9, D20) */

int place_rack_survivable(const struct meta_state *sm, const struct meta_volume *v)
{
    if (!sm || !v || v->kind != META_VOL_REPLICATED)
        return 0;
    /* Check log group (non-learner replicas): every member must carry a rack, and losing any one rack must keep at
     * least max(1, min_isr) replicas. */
    uint32_t nfull = 0, rep_nodes[META_REPLICAS_MAX];
    for (uint32_t i = 0; i < v->nrep && i < META_REPLICAS_MAX; i++) {
        if (v->rep[i].learner)
            continue;
        int32_t mi = member_idx(sm, v->rep[i].node);
        if (mi < 0 || !sm->members[mi].rack[0])
            return 0;
        rep_nodes[nfull++] = (uint32_t)mi;
    }
    if (nfull < 2)
        return 0;
    uint32_t max_rep_rack = 0;
    for (uint32_t i = 0; i < nfull; i++) {
        uint32_t cnt = 0;
        for (uint32_t j = 0; j < nfull; j++)
            if (!strcmp(sm->members[rep_nodes[i]].rack, sm->members[rep_nodes[j]].rack))
                cnt++;
        if (cnt > max_rep_rack)
            max_rep_rack = cnt;
    }
    uint32_t floor_rep = v->min_isr ? v->min_isr : 1;
    if (max_rep_rack >= nfull || (nfull - max_rep_rack) < floor_rep)
        return 0;

    /* For EC volumes (and converting volumes with active EC geometries), check every active geometry's stripe group:
     * every holder must carry a rack, and at most m positions may sit on any single rack (E9). */
    struct {
        uint32_t npos;
        uint8_t m;
    } geoms[3];
    int ngeoms = 0;
    if (v->redundancy == META_RED_EC) {
        uint32_t need = (uint32_t)v->ec_k + (uint32_t)v->ec_m;
        if (v->nstripe == 0 || v->nstripe > META_STRIPE_MAX || v->nstripe < need || need == 0)
            return 0;
        geoms[ngeoms].npos = need;
        geoms[ngeoms].m = v->ec_m;
        ngeoms++;
    }
    if ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
        v->conv.orig_redundancy == META_RED_EC) {
        uint32_t need = (uint32_t)v->conv.orig_k + (uint32_t)v->conv.orig_m;
        if (need > 0 && v->nstripe >= need && v->nstripe <= META_STRIPE_MAX) {
            geoms[ngeoms].npos = need;
            geoms[ngeoms].m = v->conv.orig_m;
            ngeoms++;
        }
    }
    if (v->mixed_redundancy == META_RED_EC) {
        uint32_t need = (uint32_t)v->mixed_k + (uint32_t)v->mixed_m;
        if (need > 0 && v->nstripe >= need && v->nstripe <= META_STRIPE_MAX) {
            geoms[ngeoms].npos = need;
            geoms[ngeoms].m = v->mixed_m;
            ngeoms++;
        }
    }
    for (int gi = 0; gi < ngeoms; gi++) {
        uint32_t np = geoms[gi].npos;
        uint32_t sp_idx[META_STRIPE_MAX];
        for (uint32_t i = 0; i < np; i++) {
            int32_t mi = member_idx(sm, v->stripe[i]);
            if (mi < 0 || !sm->members[mi].rack[0])
                return 0;
            sp_idx[i] = (uint32_t)mi;
        }
        uint32_t max_stripe_rack = 0;
        for (uint32_t i = 0; i < np; i++) {
            uint32_t cnt = 0;
            for (uint32_t j = 0; j < np; j++)
                if (!strcmp(sm->members[sp_idx[i]].rack, sm->members[sp_idx[j]].rack))
                    cnt++;
            if (cnt > max_stripe_rack)
                max_stripe_rack = cnt;
        }
        if (max_stripe_rack > geoms[gi].m)
            return 0;
    }
    return 1;
}

/* ------------------------------------------------------------------ place_plan */

/* Returns 1 if member `mb`'s heartbeat confirms all of its prior chunk store ids are UP and intact (E28, D13). */
static int member_stores_intact(const struct place_in *in, const struct meta_member *mb)
{
    if (!in || !mb)
        return 0;
    const struct place_member *pm = find_pm(in, mb->id);
    if ((in->members || in->nmembers) && !pm)
        return 0;
    if (pm && pm->chunk_stores == 0)
        return 0;
    if (mb->ndisks > 0) {
        if (!pm || !pm->disks || pm->ndisks == 0)
            return 0;
        uint32_t expected_chunk = 0, up_chunk = 0;
        for (uint32_t i = 0; i < mb->ndisks && i < META_DISKS_MAX; i++) {
            const struct meta_disk *d = &mb->disks[i];
            if (!(d->uses & META_DISK_USE_CHUNK) || d->state == META_STORE_OUT || d->state == META_STORE_DESTROYED)
                continue;
            expected_chunk++;
            const struct place_disk_usage *du = find_disk_usage(pm, d->store_id);
            if (!du || du->state != META_STORE_UP)
                return 0;
            if (du->uses & META_DISK_USE_CHUNK)
                up_chunk++;
        }
        return expected_chunk > 0 && up_chunk > 0;
    }
    if (pm && pm->expected_nstore_ids > 0) {
        for (uint32_t i = 0; i < pm->expected_nstore_ids && i < PLACE_STORES_MAX; i++) {
            uint64_t want = pm->expected_store_ids[i];
            int found = 0;
            for (uint32_t j = 0; j < pm->nstore_ids && j < PLACE_STORES_MAX; j++) {
                if (pm->store_ids[j] == want) {
                    found = 1;
                    break;
                }
            }
            if (!found)
                return 0;
        }
    }
    return !pm || pm->chunk_stores > 0;
}

static int return_cand_has(const struct place_in *in, uint32_t vol, uint32_t pos, uint32_t prev_node, uint64_t version,
                           uint8_t is_log)
{
    if (!in || !in->return_cands || in->nreturn_cands == 0)
        return 0;
    for (uint32_t i = 0; i < in->nreturn_cands; i++) {
        const struct place_return_cand *c = &in->return_cands[i];
        if (c->is_log == is_log && c->volume == vol && c->prev_node == prev_node && c->version == version &&
            (is_log || c->pos == pos))
            return 1;
    }
    return 0;
}

static int member_has_vol_fault(const struct place_in *in, uint32_t node, uint32_t vol)
{
    const struct place_member *pm = find_pm(in, node);
    if (!pm)
        return 0;
    for (uint32_t i = 0; i < pm->nfaults && i < PLACE_FAULTS_MAX; i++)
        if (pm->faults[i].volume == vol)
            return 1;
    return 0;
}

static const struct place_vol_log *find_vol_log(const struct place_in *in, uint32_t node, uint32_t vol)
{
    if (!in || !in->vol_logs || in->nvol_logs == 0)
        return NULL;
    for (uint32_t i = 0; i < in->nvol_logs; i++)
        if (in->vol_logs[i].node == node && in->vol_logs[i].volume == vol)
            return &in->vol_logs[i];
    return NULL;
}

/* R9 (r9-return; E28, §5.4, D12, D13, D16):
 *   1. For a member UP again whose heartbeat shows its old store ids intact, take back each EC stripe position it
 *      previously held (recorded in return_cands) while the replacement is still FILLING (state FILLING until
 *      reconcile reports whole; B's partial fill is released by MK_GC once A is whole). Positions already WHOLE stay
 *      with B (mutant `takebackwhole` violates this).
 *   2. For a log move (recorded in return_cands) whose learner B has not joined the ISR, cancel the move when the
 *      returned replica A is UP, healthy, and can catch up from retained segments (already in ISR, or A's log_end >=
 *      leader's log_start / leader log_start <= 1). */
struct fault_req { /* the copy of `volume` on `node` has failed for failstop_out_s, and no operator holds the server */
    uint32_t volume;
    uint32_t node;
};

static int fault_req_has(const struct fault_req *reqs, uint32_t nreqs, uint32_t volume, uint32_t node)
{
    for (uint32_t i = 0; i < nreqs; i++)
        if (reqs[i].volume == volume && reqs[i].node == node)
            return 1;
    return 0;
}

struct plan_ctx {
    const struct place_in *in;
    const struct fault_req *faults; /* set once step 1 has collected them */
    uint32_t nfaults;
    struct u32_map sm_map;
    const struct place_member **pm_by_mi;
    int32_t *rack_id;
    uint32_t nracks;
    uint32_t *replace_target;
    uint8_t *pend_gone;
    uint8_t *heard_fresh;
    uint8_t *placeable;
    uint8_t *chunk_cls;
    uint8_t *log_ok_0;
    uint8_t *log_fast_0;
    uint64_t *log_yppm_0;
    uint8_t *stripe_ok_reb;
    uint64_t *stripe_cppm_reb;
    uint8_t *stripe_ok_drn;
    uint64_t *stripe_cppm_drn;
    uint8_t *lost_compute;
    uint8_t *needs_stripe_evict;
    uint32_t n_rackless_log_elig;
    uint32_t n_rackless_stripe_reb_elig;
    uint32_t n_rackless_stripe_drn_elig;
};

/* 1 if the record has `node` out of the cluster: OUT, DESTROYED, or no member at all */
static int node_gone(const struct plan_ctx *ctx, uint32_t node)
{
    int32_t mi = u32_map_get(&ctx->sm_map, node);
    return mi < 0 || ctx->in->sm->members[mi].state >= META_OUT;
}

/* 1 if this replica is being filled now: it moves in for another one, or it is a learner that can still catch up (a
 * copy that was reset, or added). A learner whose server is out of the cluster, or has lost every disk that could hold
 * it, fills up no more: it is a lost copy like any other, to be placed again. Taken for a running move, it kept the
 * volume one copy short for ever: a server that died for good while its copy was being rebuilt after a reset
 * (Specular's D-17; mutant `deadlearner`). So does one that has failed (LOCAL_FAULT) for failstop_out_s on a server
 * that lives: a copy that was reset because its disk is bad fails again there (Specular's D-42; mutant
 * `faultlearner`). */
static int rep_filling(const struct plan_ctx *ctx, const struct meta_volume *v, const struct meta_replica *r)
{
    if (r->replaces)
        return 1; /* one whose server is gone, or whose copy has failed, is cancelled first (place_cancel_gone) */
    if (!r->learner)
        return 0;
    int32_t mi = u32_map_get(&ctx->sm_map, r->node);
    if (node_gone(ctx, r->node) || (mi >= 0 && ctx->lost_compute[mi]))
        return ctx->in->mutant == PLACE_MUT_DEAD_LEARNER;
    return !fault_req_has(ctx->faults, ctx->nfaults, v->number, r->node) || ctx->in->mutant == PLACE_MUT_FAULT_LEARNER;
}

static int vol_has_move(const struct plan_ctx *ctx, const struct meta_volume *v)
{
    for (uint32_t i = 0; i < v->nrep; i++)
        if (rep_filling(ctx, v, &v->rep[i]))
            return 1;
    return 0;
}

static int plan_member_live(const void *vctx, uint32_t node)
{
    const struct plan_ctx *ctx = vctx;
    int32_t mi = u32_map_get(&ctx->sm_map, node);
    if (mi < 0 || ctx->pend_gone[mi])
        return 0;
    return ctx->heard_fresh[mi];
}

/* A move whose new server is out of the cluster before its copy is in the ISR ends by nothing: the learner never catches
 * up, and no other move of the volume starts while the record shows this one. It is cancelled: the new server leaves the
 * record, and the old one's place is planned again (step 5) if that needs a new home. Whoever asked for the move, an
 * operator too. A copy in the ISR stays: it may be the last one that has the newest rows (Specular's D-16; mutant
 * `deadtarget`).
 * The same for a new server that is UP, but whose copy of this volume has failed (LOCAL_FAULT) for failstop_out_s:
 * `faults`. A copy that fails anywhere else is replaced by a move, and there is none to start while this one runs, so
 * the volume waited for the failed copy to join (Specular's D-37; mutant `faulttarget`). */
static int place_cancel_gone(const struct plan_ctx *ctx, struct place_out *out, const int *vol_ym)
{
    const struct meta_state *sm = ctx->in->sm;
    for (uint32_t vi = 0; vi < sm->nvolumes; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED || !v->nhist)
            continue;
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            const struct meta_replica *rb = &v->rep[k];
            if (!rb->replaces || meta_volume_in_isr(v, rb->node))
                continue;
            int gone = node_gone(ctx, rb->node) && ctx->in->mutant != PLACE_MUT_DEAD_TARGET;
            int failed = plan_member_live(ctx, rb->node) && fault_req_has(ctx->faults, ctx->nfaults, v->number, rb->node) &&
                         ctx->in->mutant != PLACE_MUT_FAULT_TARGET;
            if (!gone && !failed)
                continue;
            struct place_prop prop = {
                .kind = PLACE_PROP_MOVE_CANCEL,
                .volume = v->number,
                .node = rb->node,
                .other_node = rb->replaces,
                .epoch = v->epoch,
                .version = rb->rid,
                .reason = gone ? 0 : META_DOWN_FAULT,
                .margin = vol_ym[vi],
            };
            if (place_out_push(out, &prop) != 0)
                return -1;
            break; /* at most one move per volume */
        }
    }
    return 0;
}

/* 1 if this round cancels the volume's move already */
static int out_cancels_move(const struct place_out *out, uint32_t volume)
{
    for (uint32_t i = 0; i < out->nprops; i++)
        if (out->props[i].kind == PLACE_PROP_MOVE_CANCEL && out->props[i].volume == volume)
            return 1;
    return 0;
}

static int place_return(const struct plan_ctx *ctx, struct place_out *out, const uint32_t *whole_mask,
                        const int *vol_ym, const int *vol_sm, uint8_t *vol_stripe_moved)
{
    const struct place_in *in = ctx->in;
    const struct meta_state *sm = in->sm;
    uint32_t nv = sm->nvolumes;
    if (!in->return_cands || in->nreturn_cands == 0)
        return 0;

    /* 1. EC stripe position take-backs. */
    for (uint32_t vi = 0; vi < nv; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED || v->redundancy != META_RED_EC || vol_stripe_moved[vi])
            continue;
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            if (v->stripe_pos[p].retired_ver != 0)
                continue;
            uint32_t prev = v->stripe_pos[p].prev;
            uint32_t cur = v->stripe[p];
            if (prev == 0 || prev == cur)
                continue;
            if (!return_cand_has(in, v->number, p, prev, v->stripe_pos[p].set_ver, 0))
                continue;
            int reported_whole = (whole_mask[vi] & (1u << p)) != 0;
            for (uint32_t fi = 0; !reported_whole && in->fills && fi < in->nfills; fi++) {
                const struct place_fill *f = &in->fills[fi];
                if (f->volume == v->number && f->pos == p && f->node == cur && f->whole == 1)
                    reported_whole = 1;
            }
            int is_filling = (v->stripe_pos[p].state == META_STRIPE_FILLING) && !reported_whole;
            if (!is_filling) {
                if (in->mutant != PLACE_MUT_TAKEBACK_WHOLE)
                    continue;
                /* Planted mutant `takebackwhole`: also takes back a position that is already WHOLE on cur. */
                if (v->stripe_pos[p].state != META_STRIPE_WHOLE)
                    continue;
            }
            int32_t ai = u32_map_get(&ctx->sm_map, prev);
            if (ai < 0 || ctx->pend_gone[ai])
                continue;
            const struct meta_member *mb_a = &sm->members[ai];
            if (!ctx->placeable[ai] || vol_has_stripe(v, prev))
                continue;
            if (mb_a->role == META_ROLE_COMPUTE)
                continue;
            if (mb_a->ndisks > 0 && !(meta_member_effective_cap(mb_a) & META_CAP_STORAGE))
                continue;
            if (!member_stores_intact(in, mb_a))
                continue;
            /* Never worsen rack survivability (e.g. if another position moved into A's rack while A was away; E9). */
            if (in->mutant != PLACE_MUT_RACK_IGNORED && place_rack_survivable(sm, v)) {
                struct meta_volume v_after = *v;
                v_after.stripe[p] = prev;
                if (!place_rack_survivable(sm, &v_after))
                    continue;
            }
            struct place_prop prop = {
                .kind = PLACE_PROP_STRIPE_SET,
                .volume = v->number,
                .node = prev,
                .other_node = cur,
                .pos = p,
                .version = v->stripe_version,
                .reason = META_STRIPE_FILLING,
                .is_return = 1,
                .margin = vol_sm[vi],
            };
            if (place_out_push(out, &prop) != 0)
                return -1;
            vol_stripe_moved[vi] = 1;
            break; /* one STRIPE_SET per volume per tick (stripe_version advances by 1) */
        }
    }

    /* 2. Log replica move cancellation before learner joins the ISR. */
    for (uint32_t vi = 0; vi < nv; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED || !v->nhist)
            continue;
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            const struct meta_replica *rb = &v->rep[k];
            if (!rb->replaces || !rb->learner)
                continue;
            uint32_t a = rb->replaces;
            uint32_t b = rb->node;
            if (meta_volume_in_isr(v, b) || out_cancels_move(out, v->number)) /* place_cancel_gone cancels it already */
                continue;
            if (!return_cand_has(in, v->number, 0, a, rb->rid, 1))
                continue;
            const struct meta_replica *ra = meta_replica(v, a);
            if (!ra)
                continue;
            int32_t ai = u32_map_get(&ctx->sm_map, a);
            if (ai < 0 || ctx->pend_gone[ai])
                continue;
            if (!ctx->placeable[ai] || member_has_vol_fault(in, a, v->number))
                continue;
            int can_catch_up = 0;
            if (meta_volume_in_isr(v, a)) {
                can_catch_up = 1;
            } else if (v->leader) {
                const struct place_vol_log *ll = find_vol_log(in, v->leader, v->number);
                const struct place_vol_log *la = find_vol_log(in, a, v->number);
                if (ll && la && ll->is_leader && ll->healthy && la->healthy && ll->epoch == v->epoch &&
                    ll->log_start > 0 && (la->rid == 0 || ra->rid == 0 || la->rid == ra->rid) &&
                    (ll->log_start <= 1 || la->log_end >= ll->log_start))
                    can_catch_up = 1;
            }
            if (!can_catch_up)
                continue;
            struct place_prop prop = {
                .kind = PLACE_PROP_MOVE_CANCEL,
                .volume = v->number,
                .node = b,
                .other_node = a,
                .epoch = v->epoch,
                .version = rb->rid,
                .is_return = 1,
                .margin = vol_ym[vi],
            };
            if (place_out_push(out, &prop) != 0)
                return -1;
            break; /* at most one move per volume */
        }
    }
    return 0;
}

enum job_kind { JOB_LOG = 0, JOB_STRIPE = 1 };

struct place_job {
    enum job_kind kind;
    uint32_t vol_idx;
    uint32_t volume;
    uint32_t pos;           /* rep index (JOB_LOG) or stripe pos (JOB_STRIPE) */
    uint32_t old_node;      /* node being replaced */
    uint32_t forced_target; /* node replace OLD NEW target (0: planner picks) */
    int margin;             /* young margin (JOB_LOG) or settled margin (JOB_STRIPE) */
    uint8_t is_drain;       /* 1 if triggered only by META_DRAINING, 0 for OUT/DESTROYED/fault/replace */
    uint64_t bytes;         /* from in->vol_sizes (larger bytes first on equal margin) */
};

static int job_cmp(const void *va, const void *vb)
{
    const struct place_job *a = va, *b = vb;
    if (a->margin != b->margin)
        return a->margin < b->margin ? -1 : 1;
    if (a->is_drain != b->is_drain)
        return a->is_drain < b->is_drain ? -1 : 1;
    if (a->bytes != b->bytes)
        return a->bytes > b->bytes ? -1 : 1;
    if (a->volume != b->volume)
        return a->volume < b->volume ? -1 : 1;
    if (a->kind != b->kind)
        return a->kind < b->kind ? -1 : 1;
    if (a->pos != b->pos)
        return a->pos < b->pos ? -1 : 1;
    return 0;
}

/* Where a copy of a volume has failed (place.h, D-41). */
static struct place_bad *bad_find(struct place_bads *t, uint32_t volume, uint32_t node)
{
    for (uint32_t i = 0; i < t->n; i++)
        if (t->e[i].volume == volume && t->e[i].node == node)
            return &t->e[i];
    return NULL;
}

const struct place_bad *place_bad_note(struct place_bads *t, const struct meta_state *sm, uint32_t volume, uint32_t node,
                                       uint32_t failstop_out_s, uint64_t mono_ms)
{
    const struct meta_member *mb = meta_member(sm, node);
    struct place_bad *b = bad_find(t, volume, node);
    if (!b && t->n < PLACE_BADS_MAX) {
        b = &t->e[t->n++];
        *b = (struct place_bad){.volume = volume, .node = node};
    } else if (!b) {
        b = &t->e[0];
        for (uint32_t i = 1; i < t->n; i++)
            if (t->e[i].last_ms < b->last_ms)
                b = &t->e[i];
        *b = (struct place_bad){.volume = volume, .node = node};
    }
    uint64_t pause_s = failstop_out_s ? failstop_out_s : 60;
    for (uint32_t i = 0; i < b->fails && pause_s < PLACE_BAD_PAUSE_MAX_S; i++)
        pause_s *= 2;
    if (pause_s > PLACE_BAD_PAUSE_MAX_S)
        pause_s = PLACE_BAD_PAUSE_MAX_S;
    b->fails++;
    b->incarnation = mb ? mb->incarnation : 0;
    b->last_ms = mono_ms;
    b->until_ms = mono_ms + pause_s * 1000;
    return b;
}

void place_bad_forget(struct place_bads *t, uint32_t volume, uint32_t node)
{
    struct place_bad *b = bad_find(t, volume, node);
    if (b)
        *b = t->e[--t->n];
}

void place_bad_prune(struct place_bads *t, const struct meta_state *sm, uint64_t mono_ms)
{
    for (uint32_t i = 0; i < t->n;) {
        const struct place_bad *b = &t->e[i];
        const struct meta_member *mb = meta_member(sm, b->node);
        const struct meta_volume *v = meta_volume(sm, b->volume);
        const struct meta_replica *r = v ? meta_replica(v, b->node) : NULL;
        int old = mono_ms >= b->last_ms + PLACE_BAD_KEEP_S * 1000ull && !(r && r->learner);
        if (!mb || !v || mb->incarnation != b->incarnation || old)
            t->e[i] = t->e[--t->n];
        else
            i++;
    }
}

enum place_bad_rank place_bad_rank(const struct place_bads *t, uint32_t volume, uint32_t node, uint64_t mono_ms)
{
    for (uint32_t i = 0; t && i < t->n; i++)
        if (t->e[i].volume == volume && t->e[i].node == node)
            return mono_ms < t->e[i].until_ms ? PLACE_BAD_PAUSED : PLACE_BAD_LAST;
    return PLACE_BAD_NONE;
}

static enum place_bad_rank plan_bad(const struct plan_ctx *ctx, const struct meta_volume *v, uint32_t node)
{
    if (ctx->in->mutant == PLACE_MUT_BAD_AGAIN)
        return PLACE_BAD_NONE;
    return place_bad_rank(ctx->in->bads, v->number, node, ctx->in->mono_ms);
}

/* Pick a log-replica target for volume `v`, replacing `v->rep[rep_idx]` (node A). Returns target node id or 0. A server
 * where a copy of `v` has failed comes last, whatever else speaks for it, and not at all while its pause lasts or while
 * a better one only has to finish other copies first. */
static uint32_t pick_log_target(const struct plan_ctx *ctx, const struct meta_volume *v, uint32_t rep_idx,
                                uint64_t vbytes, const uint32_t *log_holds, const uint32_t *log_recv,
                                const uint32_t *log_recv_urgent, const uint32_t *log_pairs, uint32_t rebuild_max,
                                int urgent)
{
    const struct place_in *in = ctx->in;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    uint32_t old_node = v->rep[rep_idx].node;
    int32_t rem_mi[META_REPLICAS_MAX];
    uint32_t nrem = 0;
    int racks = (in->mutant != PLACE_MUT_RACK_IGNORED);
    /* Racks count only when every remaining replica and every eligible candidate has a rack (D20). */
    for (uint32_t j = 0; j < v->nrep && j < META_REPLICAS_MAX; j++) {
        if (j == rep_idx)
            continue;
        int32_t ji = u32_map_get(&ctx->sm_map, v->rep[j].node);
        if (ji >= 0) {
            rem_mi[nrem++] = ji;
            if (ctx->rack_id[ji] < 0)
                racks = 0;
        } else {
            racks = 0;
        }
    }
    if (racks && ctx->n_rackless_log_elig > 0) {
        for (uint32_t i = 0; i < nm && racks; i++) {
            if (ctx->rack_id[i] >= 0 || ctx->pend_gone[i] || !ctx->placeable[i] || !ctx->log_ok_0[i])
                continue;
            const struct meta_member *mb = &sm->members[i];
            if (vbytes > 0 && !member_log_eval_pm(in, mb, ctx->pm_by_mi[i], vbytes, NULL, NULL, NULL))
                continue;
            if (!vol_has_rep(v, mb->id))
                racks = 0;
        }
    }

    int32_t best_mi = -1;
    uint32_t best_rack = UINT32_MAX, best_holds = UINT32_MAX, best_pairs = UINT32_MAX;
    uint64_t best_yppm = UINT64_MAX;
    int best_dup = 0, best_fast = -1, best_bad = 0, clean_busy = 0;
    for (uint32_t i = 0; i < nm; i++) {
        uint32_t used_recv = urgent ? log_recv_urgent[i] : log_recv[i];
        if (ctx->pend_gone[i] || !ctx->placeable[i] || !ctx->log_ok_0[i])
            continue;
        const struct meta_member *mb = &sm->members[i];
        if (mb->id == old_node)
            continue;
        int dup = vol_has_rep(v, mb->id);
        if (dup && in->mutant != PLACE_MUT_TWO_PER_SERVER)
            continue;
        int is_fast = ctx->log_fast_0[i];
        uint64_t yppm = ctx->log_yppm_0[i];
        if (vbytes > 0) {
            if (!member_log_eval_pm(in, mb, ctx->pm_by_mi[i], vbytes, &is_fast, &yppm, NULL))
                continue;
        }
        int bad = (int)plan_bad(ctx, v, mb->id);
        if (bad == PLACE_BAD_PAUSED)
            continue;
        if (used_recv >= rebuild_max) {
            clean_busy |= bad == PLACE_BAD_NONE;
            continue;
        }
        uint32_t rack_used = 0;
        if (racks) {
            int32_t ri = ctx->rack_id[i];
            for (uint32_t j = 0; j < nrem; j++)
                if (ri == ctx->rack_id[rem_mi[j]])
                    rack_used++;
        }
        uint32_t pairs = 0;
        for (uint32_t j = 0; j < nrem; j++)
            pairs += log_pairs[(size_t)i * nm + (size_t)rem_mi[j]];
        int better = 0;
        if (best_mi < 0) {
            better = 1;
        } else if (bad != best_bad) {
            better = bad < best_bad;
        } else if (in->mutant == PLACE_MUT_TWO_PER_SERVER && dup != best_dup) {
            better = dup > best_dup; /* planted mutant: actively pick an existing holder of v */
        } else if (in->mutant != PLACE_MUT_LOG_HDD && is_fast != best_fast) {
            better = is_fast > best_fast;
        } else if (rack_used != best_rack) {
            better = rack_used < best_rack;
        } else if (log_holds[i] != best_holds) {
            better = log_holds[i] < best_holds;
        } else if (yppm != best_yppm) {
            better = yppm < best_yppm;
        } else if (pairs != best_pairs) {
            better = pairs < best_pairs;
        } else {
            better = mb->id < sm->members[best_mi].id;
        }
        if (better) {
            best_mi = (int32_t)i;
            best_rack = rack_used;
            best_holds = log_holds[i];
            best_yppm = yppm;
            best_pairs = pairs;
            best_dup = dup;
            best_fast = is_fast;
            best_bad = bad;
        }
    }
    if (best_bad && clean_busy)
        return 0;
    return best_mi >= 0 ? sm->members[best_mi].id : 0;
}

/* Pick a stripe-position target for EC volume `v`, replacing `v->stripe[pos]`. Returns target node id or 0. */
static uint32_t pick_stripe_target(const struct plan_ctx *ctx, const struct meta_volume *v, uint32_t pos,
                                   int is_rebuild, const uint32_t *stripe_holds, const uint32_t *stripe_recv,
                                   const uint32_t *stripe_recv_urgent, const uint32_t *stripe_pairs,
                                   uint32_t stripe_cap, int urgent)
{
    const struct place_in *in = ctx->in;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers;
    uint32_t old_node = v->stripe[pos];
    int32_t rem_mi[META_STRIPE_MAX];
    uint32_t nrem = 0;
    int racks = (in->mutant != PLACE_MUT_RACK_IGNORED);
    uint8_t want_cls = META_DISK_NONE;
    int cls_mixed = 0;
    for (uint32_t j = 0; j < v->nstripe && j < META_STRIPE_MAX; j++) {
        if (j == pos)
            continue;
        int32_t ji = u32_map_get(&ctx->sm_map, v->stripe[j]);
        if (ji >= 0) {
            rem_mi[nrem++] = ji;
            if (ctx->rack_id[ji] < 0)
                racks = 0;
            uint8_t rc = ctx->chunk_cls[ji];
            if (rc != META_DISK_NONE) {
                if (want_cls == META_DISK_NONE)
                    want_cls = rc;
                else if (want_cls != rc)
                    cls_mixed = 1;
            }
        } else {
            racks = 0;
        }
    }
    if (cls_mixed || in->mutant == PLACE_MUT_MIX_STRIPE)
        want_cls = META_DISK_NONE;
    const uint8_t *stripe_ok = is_rebuild ? ctx->stripe_ok_reb : ctx->stripe_ok_drn;
    const uint64_t *stripe_cppm = is_rebuild ? ctx->stripe_cppm_reb : ctx->stripe_cppm_drn;
    uint32_t n_rackless = is_rebuild ? ctx->n_rackless_stripe_reb_elig : ctx->n_rackless_stripe_drn_elig;
    if (racks && n_rackless > 0) {
        for (uint32_t i = 0; i < nm && racks; i++) {
            if (ctx->rack_id[i] >= 0 || ctx->pend_gone[i] || !ctx->placeable[i] || !stripe_ok[i])
                continue;
            if (!vol_has_stripe(v, sm->members[i].id))
                racks = 0;
        }
    }

    int32_t best_mi = -1;
    uint32_t best_rack = UINT32_MAX, best_holds = UINT32_MAX, best_pairs = UINT32_MAX;
    uint64_t best_cppm = UINT64_MAX;
    int best_dup = 0, best_cls_match = 0, best_bad_use = 0;
    for (uint32_t i = 0; i < nm; i++) {
        uint32_t used_recv = urgent ? stripe_recv_urgent[i] : stripe_recv[i];
        if (used_recv >= stripe_cap || ctx->pend_gone[i] || !ctx->placeable[i] || !stripe_ok[i])
            continue;
        const struct meta_member *mb = &sm->members[i];
        if (mb->id == old_node)
            continue;
        int dup = vol_has_stripe(v, mb->id);
        if (dup && in->mutant != PLACE_MUT_TWO_PER_SERVER)
            continue;
        uint64_t cppm = stripe_cppm[i];
        int bad_use = (in->mutant == PLACE_MUT_USE_CHANGE && is_rebuild &&
                       (mb->role == META_ROLE_COMPUTE ||
                        (mb->ndisks > 0 && !(meta_member_effective_cap(mb) & META_CAP_STORAGE)) ||
                        (ctx->pm_by_mi[i] ? ctx->pm_by_mi[i]->chunk_stores : 0u) == 0))
                          ? 1
                          : 0;
        uint32_t rack_cnt = 0;
        if (racks) {
            int32_t ri = ctx->rack_id[i];
            for (uint32_t j = 0; j < nrem; j++)
                if (ri == ctx->rack_id[rem_mi[j]])
                    rack_cnt++;
        }
        int cls_match = (want_cls != META_DISK_NONE && ctx->chunk_cls[i] == want_cls) ? 1 : 0;
        uint32_t pairs = 0;
        for (uint32_t j = 0; j < nrem; j++)
            pairs += stripe_pairs[(size_t)i * nm + (size_t)rem_mi[j]];
        int better = 0;
        if (best_mi < 0) {
            better = 1;
        } else if (in->mutant == PLACE_MUT_USE_CHANGE && is_rebuild && bad_use != best_bad_use) {
            better = bad_use > best_bad_use; /* planted mutant: actively rebuild chunk onto non-storage node */
        } else if (in->mutant == PLACE_MUT_TWO_PER_SERVER && dup != best_dup) {
            better = dup > best_dup;
        } else if (rack_cnt != best_rack) {
            better = rack_cnt < best_rack;
        } else if (want_cls != META_DISK_NONE && cls_match != best_cls_match) {
            better = cls_match > best_cls_match;
        } else if (stripe_holds[i] != best_holds) {
            better = stripe_holds[i] < best_holds;
        } else if (cppm != best_cppm) {
            better = cppm < best_cppm;
        } else if (pairs != best_pairs) {
            better = pairs < best_pairs;
        } else {
            better = mb->id < sm->members[best_mi].id;
        }
        if (better) {
            best_mi = (int32_t)i;
            best_rack = rack_cnt;
            best_cls_match = cls_match;
            best_holds = stripe_holds[i];
            best_cppm = cppm;
            best_pairs = pairs;
            best_dup = dup;
            best_bad_use = bad_use;
        }
    }
    return best_mi >= 0 ? sm->members[best_mi].id : 0;
}

/* R13 r13-dev: true if an UP member permanently lost compute capability (all fast disks OUT/DESTROYED or changed to
 * HDD without log_on_hdd, with no transiently DOWN fast disk waiting to return). */
static int member_lost_compute_out(const struct meta_state *sm, const struct meta_member *mb)
{
    if (!mb || mb->state != META_UP || mb->ndisks == 0)
        return 0;
    if (meta_member_effective_cap(mb) & META_CAP_COMPUTE)
        return 0;
    for (uint32_t i = 0; i < mb->ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &mb->disks[i];
        if (d->state == META_STORE_DOWN &&
            (meta_disk_class_fast(d->disk_class) || (sm->set.log_on_hdd && d->disk_class == META_DISK_HDD)))
            return 0; /* transiently DOWN within rebuild_after_s: wait for return or OUT */
    }
    return 1;
}

/* R13 r13-dev: true if an UP member holding an EC stripe position must have positions moved off it because a capacity
 * store went OUT/DESTROYED and no other local capacity store has room (or the member lost all storage capability). */
static int member_needs_stripe_evict_pm(const struct place_in *in, const struct meta_member *mb,
                                        const struct place_member *pm, uint64_t mark_ppm)
{
    if (!mb || mb->state != META_UP || mb->ndisks == 0)
        return 0;
    int has_out_chunk = 0, has_down_chunk = 0;
    for (uint32_t i = 0; i < mb->ndisks && i < META_DISKS_MAX; i++) {
        const struct meta_disk *d = &mb->disks[i];
        if ((d->uses & META_DISK_USE_CHUNK) || d->disk_class == META_DISK_HDD) {
            if (d->state == META_STORE_OUT || d->state == META_STORE_DESTROYED)
                has_out_chunk = 1;
            else if (d->state == META_STORE_DOWN)
                has_down_chunk = 1;
        }
    }
    if (!(meta_member_effective_cap(mb) & META_CAP_STORAGE))
        return has_down_chunk ? 0 : 1;
    if (!has_out_chunk || has_down_chunk)
        return 0; /* wait rebuild_after_s while a sibling chunk store is transiently DOWN */
    if (pm && pm->disks) {
        for (uint32_t i = 0; i < pm->ndisks; i++) {
            if (pm->disks[i].no_local_room)
                return 1;
        }
    }
    if (!member_stripe_eval_pm(in, mb, pm, 1, mark_ppm, NULL, NULL))
        return 1;
    return 0;
}

static uint32_t log_move_sender(const struct plan_ctx *ctx, const struct meta_volume *v)
{
    const struct meta_state *sm = ctx->in->sm;
    if (v->leader) {
        int32_t li = u32_map_get(&ctx->sm_map, v->leader);
        if (li >= 0 && !ctx->pend_gone[li] &&
            (sm->members[li].state == META_UP || sm->members[li].state == META_DRAINING) && ctx->heard_fresh[li] &&
            meta_volume_in_isr(v, v->leader))
            return v->leader;
    }
    for (uint32_t i = 0; i < v->nisr; i++) {
        int32_t mi = u32_map_get(&ctx->sm_map, v->isr[i]);
        if (mi >= 0 && !ctx->pend_gone[mi] &&
            (sm->members[mi].state == META_UP || sm->members[mi].state == META_DRAINING) && ctx->heard_fresh[mi])
            return v->isr[i];
    }
    /* A live OUT leader that is the sole remaining ISR member (e.g. replicas=1 marked OUT) can still ship a snapshot
     * to its replacement before cmove transfers leadership off it. */
    if (v->leader) {
        int32_t li = u32_map_get(&ctx->sm_map, v->leader);
        if (li >= 0 && !ctx->pend_gone[li] && sm->members[li].state == META_OUT && ctx->heard_fresh[li] &&
            meta_volume_in_isr(v, v->leader))
            return v->leader;
    }
    return 0;
}

void place_plan(const struct place_in *in, struct place_out *out)
{
    if (!in || !in->sm || !out || !in->sm->initialised || in->sm->mode != META_MODE_REPLICATED)
        return;
    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers, nv = sm->nvolumes;
    if (nm == 0 || nv == 0)
        return;

    struct plan_ctx ctx = {.in = in};
    struct u32_map vsize_map = {0};
    uint8_t *pend_gone = calloc(nm, sizeof *pend_gone);
    uint32_t *log_holds = calloc(nm, sizeof *log_holds);
    uint32_t *log_recv = calloc(nm, sizeof *log_recv);
    uint32_t *log_send = calloc(nm, sizeof *log_send);
    uint32_t *log_recv_urg = calloc(nm, sizeof *log_recv_urg);
    uint32_t *log_send_urg = calloc(nm, sizeof *log_send_urg);
    uint32_t *stripe_holds = calloc(nm, sizeof *stripe_holds);
    uint32_t *stripe_recv = calloc(nm, sizeof *stripe_recv);
    uint32_t *stripe_recv_urg = calloc(nm, sizeof *stripe_recv_urg);
    uint8_t *vol_log_moved = calloc(nv, sizeof *vol_log_moved);
    uint8_t *vol_stripe_moved = calloc(nv, sizeof *vol_stripe_moved);
    uint32_t *whole_mask = calloc(nv, sizeof *whole_mask);
    int *vol_ym = calloc(nv, sizeof *vol_ym);
    int *vol_sm = calloc(nv, sizeof *vol_sm);
    uint32_t *log_pairs = calloc((size_t)nm * nm, sizeof *log_pairs);
    uint32_t *stripe_pairs = calloc((size_t)nm * nm, sizeof *stripe_pairs);
    struct fault_req *faults = NULL;
    uint32_t nfaults = 0, cap_faults = 0;
    struct place_job *jobs = NULL;
    uint32_t njobs = 0, cap_jobs = 0;

    ctx.pend_gone = pend_gone;
    ctx.pm_by_mi = calloc(nm, sizeof *ctx.pm_by_mi);
    ctx.rack_id = malloc((size_t)nm * sizeof *ctx.rack_id);
    ctx.replace_target = calloc(nm, sizeof *ctx.replace_target);
    ctx.heard_fresh = calloc(nm, sizeof *ctx.heard_fresh);
    ctx.placeable = calloc(nm, sizeof *ctx.placeable);
    ctx.chunk_cls = calloc(nm, sizeof *ctx.chunk_cls);
    ctx.log_ok_0 = calloc(nm, sizeof *ctx.log_ok_0);
    ctx.log_fast_0 = calloc(nm, sizeof *ctx.log_fast_0);
    ctx.log_yppm_0 = calloc(nm, sizeof *ctx.log_yppm_0);
    ctx.stripe_ok_reb = calloc(nm, sizeof *ctx.stripe_ok_reb);
    ctx.stripe_cppm_reb = calloc(nm, sizeof *ctx.stripe_cppm_reb);
    ctx.stripe_ok_drn = calloc(nm, sizeof *ctx.stripe_ok_drn);
    ctx.stripe_cppm_drn = calloc(nm, sizeof *ctx.stripe_cppm_drn);
    ctx.lost_compute = calloc(nm, sizeof *ctx.lost_compute);
    ctx.needs_stripe_evict = calloc(nm, sizeof *ctx.needs_stripe_evict);

    if (!pend_gone || !log_holds || !log_recv || !log_send || !log_recv_urg || !log_send_urg || !stripe_holds ||
        !stripe_recv || !stripe_recv_urg || !vol_log_moved || !vol_stripe_moved || !whole_mask || !vol_ym || !vol_sm ||
        !log_pairs || !stripe_pairs || !ctx.pm_by_mi || !ctx.rack_id || !ctx.replace_target || !ctx.heard_fresh ||
        !ctx.placeable || !ctx.chunk_cls || !ctx.log_ok_0 || !ctx.log_fast_0 || !ctx.log_yppm_0 || !ctx.stripe_ok_reb ||
        !ctx.stripe_cppm_reb || !ctx.stripe_ok_drn || !ctx.stripe_cppm_drn || !ctx.lost_compute ||
        !ctx.needs_stripe_evict || build_sm_map(sm, &ctx.sm_map) != 0 ||
        build_rack_ids(sm, ctx.rack_id, &ctx.nracks) != 0)
        goto cleanup;

    fill_pm_by_mi(in, &ctx.sm_map, ctx.pm_by_mi);
    if (in->replaces) {
        for (uint32_t i = 0; i < in->nreplaces; i++) {
            if (!in->replaces[i].new_node)
                continue;
            int32_t mi = u32_map_get(&ctx.sm_map, in->replaces[i].old_node);
            if (mi >= 0 && !ctx.replace_target[mi])
                ctx.replace_target[mi] = in->replaces[i].new_node;
        }
    }
    if (in->vol_sizes && in->nvol_sizes > 0) {
        if (u32_map_init(&vsize_map, in->nvol_sizes) != 0)
            goto cleanup;
        for (uint32_t i = 0; i < in->nvol_sizes; i++)
            u32_map_put(&vsize_map, in->vol_sizes[i].volume, (int32_t)i);
    }

    /* 1. Inspect proposals emitted earlier this tick by pout_plan: note members being marked DOWN/OUT/DESTROYED,
     * and consume unresolved fault-replace requests (PLACE_PROP_REPLICA_ADD with node == 0 and other_node != 0). */
    uint32_t kept = 0;
    for (uint32_t i = 0; i < out->nprops; i++) {
        struct place_prop p = out->props[i];
        if (p.kind == PLACE_PROP_MEMBER_STATE && p.state >= META_DOWN && p.state != META_DRAINING) {
            int32_t mi = u32_map_get(&ctx.sm_map, p.node);
            if (mi >= 0)
                pend_gone[mi] = 1;
            out->props[kept++] = p;
        } else if (p.kind == PLACE_PROP_REPLICA_ADD && p.node == 0 && p.other_node != 0) {
            if (!fault_req_has(faults, nfaults, p.volume, p.other_node)) {
                if (nfaults == cap_faults) {
                    uint32_t nc = cap_faults ? cap_faults * 2 : 16;
                    struct fault_req *nf = realloc(faults, (size_t)nc * sizeof *nf);
                    if (!nf)
                        goto cleanup;
                    faults = nf;
                    cap_faults = nc;
                }
                faults[nfaults++] = (struct fault_req){.volume = p.volume, .node = p.other_node};
            }
        } else {
            out->props[kept++] = p;
        }
    }
    out->nprops = kept;

    /* Precompute per-member liveness, placeability, capabilities, fill evaluations, and eviction triggers once. */
    uint64_t mark_ppm = chunk_fill_mark_ppm_fast(in, ctx.pm_by_mi, ctx.rack_id, ctx.nracks);
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        const struct place_member *pm = ctx.pm_by_mi[i];
        ctx.heard_fresh[i] = (uint8_t)member_heard_fresh_pm(in, mb->id, pm);
        ctx.placeable[i] =
            (uint8_t)(mb->state == META_UP && (mb->flags & META_MF_VOLUMES_OK) && !ctx.replace_target[i] &&
                      !(pm && pm->adopt_old != 0) && ctx.heard_fresh[i]);
        ctx.chunk_cls[i] = place_member_chunk_class(mb);
        ctx.lost_compute[i] = (uint8_t)member_lost_compute_out(sm, mb);
        ctx.needs_stripe_evict[i] = (uint8_t)member_needs_stripe_evict_pm(in, mb, pm, mark_ppm);
        if (!pend_gone[i] && ctx.placeable[i]) {
            int is_fast = 1;
            uint64_t yppm = 0;
            if (member_log_eval_pm(in, mb, pm, 0, &is_fast, &yppm, NULL)) {
                ctx.log_ok_0[i] = 1;
                ctx.log_fast_0[i] = (uint8_t)(is_fast != 0);
                ctx.log_yppm_0[i] = yppm;
                if (ctx.rack_id[i] < 0)
                    ctx.n_rackless_log_elig++;
            }
            uint64_t cppm = 0;
            if (member_stripe_eval_pm(in, mb, pm, 1, mark_ppm, &cppm, NULL)) {
                ctx.stripe_ok_reb[i] = 1;
                ctx.stripe_cppm_reb[i] = cppm;
                if (ctx.rack_id[i] < 0)
                    ctx.n_rackless_stripe_reb_elig++;
            }
            cppm = 0;
            if (member_stripe_eval_pm(in, mb, pm, 0, mark_ppm, &cppm, NULL)) {
                ctx.stripe_ok_drn[i] = 1;
                ctx.stripe_cppm_drn[i] = cppm;
                if (ctx.rack_id[i] < 0)
                    ctx.n_rackless_stripe_drn_elig++;
            }
        }
    }

    /* Also detect persistent per-replica LOCAL_FAULTs directly from in->members[].faults (D6) when UP & unheld. */
    if (in->members && in->set.failstop_out_s > 0) {
        for (uint32_t i = 0; i < in->nmembers; i++) {
            const struct place_member *pm = &in->members[i];
            int32_t mi = u32_map_get(&ctx.sm_map, pm->id);
            if (mi < 0 || pend_gone[mi] || sm->members[mi].state != META_UP)
                continue;
            if ((sm->members[mi].hold_until_ms && in->now_ms < sm->members[mi].hold_until_ms) ||
                (sm->prepared_node == sm->members[mi].id && sm->prepared_until_ms > in->now_ms))
                continue;
            for (uint32_t j = 0; j < pm->nfaults && j < PLACE_FAULTS_MAX; j++) {
                if (pm->faults[j].fault_s < in->set.failstop_out_s)
                    continue;
                if (!fault_req_has(faults, nfaults, pm->faults[j].volume, pm->id)) {
                    if (nfaults == cap_faults) {
                        uint32_t nc = cap_faults ? cap_faults * 2 : 16;
                        struct fault_req *nf = realloc(faults, (size_t)nc * sizeof *nf);
                        if (!nf)
                            goto cleanup;
                        faults = nf;
                        cap_faults = nc;
                    }
                    faults[nfaults++] = (struct fault_req){.volume = pm->faults[j].volume, .node = pm->id};
                }
            }
        }
    }

    ctx.faults = faults, ctx.nfaults = nfaults;

    struct meta_liveness liveness = {.live = plan_member_live, .ctx = &ctx};
    for (uint32_t vi = 0; vi < nv; vi++)
        meta_vol_margins(sm, &sm->volumes[vi], &liveness, &vol_ym[vi], &vol_sm[vi]);
    build_pair_matrices(sm, &ctx.sm_map, log_pairs, stripe_pairs);

    /* 2. Propose STRIPE_WHOLE for every FILLING position whose fill report says whole at the current version (D10).
     * Emitted before place_return and STRIPE_SET so whole commits aren't invalidated by a later stripe_version bump. */
    if (in->fills && in->nfills > 0) {
        for (uint32_t vi = 0; vi < nv; vi++) {
            const struct meta_volume *v = &sm->volumes[vi];
            if (v->nstripe == 0)
                continue;
            int smarg = vol_sm[vi];
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                if (v->stripe_pos[p].state != META_STRIPE_FILLING)
                    continue;
                uint32_t holder = v->stripe[p];
                /* Hold back STRIPE_WHOLE while the new holder is not live for the planner (META_UP, heard fresh,
                 * and not being proposed DOWN/OUT in this tick): a cached HBS_FILL from a silent or fail-stopped
                 * holder must not retire fallback to prev (docs/tasks/place-whole-holdback.md). */
                int32_t hmi = u32_map_get(&ctx.sm_map, holder);
                if (in->mutant != PLACE_MUT_WHOLE_NO_LIVE &&
                    (hmi < 0 || sm->members[hmi].state != META_UP || !plan_member_live(&ctx, holder)))
                    continue;
                int commit_whole = 0;
                for (uint32_t fi = 0; fi < in->nfills; fi++) {
                    const struct place_fill *f = &in->fills[fi];
                    if (f->volume != v->number || f->pos != p || f->node != holder)
                        continue;
                    if (in->mutant == PLACE_MUT_WHOLE_NO_BARRIER) {
                        /* Planted mutant: ignores both `whole == 1` and the `stripe_version` barrier. */
                        commit_whole = 1;
                        break;
                    }
                    if (f->whole == 1 && f->stripe_version == v->stripe_version) {
                        commit_whole = 1;
                        break;
                    }
                }
                if (commit_whole) {
                    struct place_prop prop = {
                        .kind = PLACE_PROP_STRIPE_WHOLE,
                        .volume = v->number,
                        .node = holder,
                        .pos = p,
                        .version = v->stripe_version,
                        .margin = smarg,
                    };
                    if (place_out_push(out, &prop) != 0)
                        goto cleanup;
                    whole_mask[vi] |= (1u << p);
                }
            }
        }
    }

    /* 3. Return-during-rebuild (r9-return; E28, §5.4, D13), and moves to a server that is gone. */
    if (place_cancel_gone(&ctx, out, vol_ym) != 0)
        goto cleanup;
    if (place_return(&ctx, out, whole_mask, vol_ym, vol_sm, vol_stripe_moved) != 0)
        goto cleanup;

    /* 4. Count current replica/stripe holdings and in-flight rebuilds per server. */
    for (uint32_t vi = 0; vi < nv; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        int ym = vol_ym[vi], smarg = vol_sm[vi];
        uint32_t sender = vol_has_move(&ctx, v) ? log_move_sender(&ctx, v) : 0;
        int32_t si = sender ? u32_map_get(&ctx.sm_map, sender) : -1;
        for (uint32_t k = 0; k < v->nrep; k++) {
            int32_t mi = u32_map_get(&ctx.sm_map, v->rep[k].node);
            if (mi < 0)
                continue;
            log_holds[mi]++;
            if (rep_filling(&ctx, v, &v->rep[k])) {
                log_recv[mi]++;
                if (ym <= 0)
                    log_recv_urg[mi]++;
                if (si >= 0) {
                    log_send[si]++;
                    if (ym <= 0)
                        log_send_urg[si]++;
                }
            }
        }
        if (v->nstripe > 0) {
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                int32_t mi = u32_map_get(&ctx.sm_map, v->stripe[p]);
                if (mi < 0)
                    continue;
                stripe_holds[mi]++;
                if (v->stripe_pos[p].state == META_STRIPE_FILLING && !(whole_mask[vi] & (1u << p))) {
                    stripe_recv[mi]++;
                    if (smarg <= 0)
                        stripe_recv_urg[mi]++;
                }
            }
        }
    }

    /* 5. Collect candidate re-placement jobs (log moves and stripe fills). */
    for (uint32_t vi = 0; vi < nv; vi++) {
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        int ym = vol_ym[vi], smarg = vol_sm[vi];
        int32_t vsi = vsize_map.vals ? u32_map_get(&vsize_map, v->number) : -1;
        uint64_t vbytes = vsi >= 0 ? in->vol_sizes[vsi].bytes : 0;

        /* Log replica re-placement: at most one move per volume (never start while a learner/move or conversion runs). */
        if (!vol_has_move(&ctx, v) && v->conv.phase == META_CONV_NONE && v->nrep < META_REPLICAS_MAX) {
            int best_prio = 99; /* 1: OUT/DESTROYED, 2: fault, 3: replace intent, 4: DRAINING */
            uint32_t best_k = 0, best_forced = 0;
            for (uint32_t k = 0; k < v->nrep; k++) {
                uint32_t a = v->rep[k].node;
                int32_t ai = u32_map_get(&ctx.sm_map, a);
                const struct meta_member *mb = ai >= 0 ? &sm->members[ai] : NULL;
                uint32_t rtarget = ai >= 0 ? ctx.replace_target[ai] : replace_target_of(in, a);
                int prio = 99;
                if (rtarget) {
                    int32_t rti = u32_map_get(&ctx.sm_map, rtarget);
                    const struct meta_member *nt = rti >= 0 ? &sm->members[rti] : NULL;
                    if (nt && nt->state < META_OUT)
                        prio = (!mb || mb->state >= META_OUT) ? 1 : 3;
                    else if (!mb || mb->state >= META_OUT) {
                        rtarget = 0;
                        prio = 1;
                    }
                } else if (!mb || mb->state == META_OUT || mb->state == META_DESTROYED) {
                    prio = 1;
                } else if (ctx.lost_compute[ai]) {
                    prio = 1;
                } else if (nfaults > 0 && fault_req_has(faults, nfaults, v->number, a)) {
                    prio = 2;
                } else if (mb->state == META_DRAINING) {
                    prio = 4;
                }
                if (prio < best_prio) {
                    best_prio = prio;
                    best_k = k;
                    best_forced = rtarget;
                }
            }
            if (best_prio < 99) {
                if (njobs == cap_jobs) {
                    uint32_t nc = cap_jobs ? cap_jobs * 2 : 32;
                    struct place_job *nj = realloc(jobs, (size_t)nc * sizeof *nj);
                    if (!nj)
                        goto cleanup;
                    jobs = nj;
                    cap_jobs = nc;
                }
                jobs[njobs++] = (struct place_job){
                    .kind = JOB_LOG,
                    .vol_idx = vi,
                    .volume = v->number,
                    .pos = best_k,
                    .old_node = v->rep[best_k].node,
                    .forced_target = best_forced,
                    .margin = ym,
                    .is_drain = (uint8_t)(best_prio == 4),
                    .bytes = vbytes,
                };
            }
        }

        /* Stripe position re-placement for any volume holding stripes (including ec -> replicas during REENCODE and
         * mixed-geometry leftovers, so OUT/DESTROYED holders are still rebuilt while old objects remain readable).
         * Skip during RECORD/DROP; on retired positions, heal OUT/DESTROYED/explicit-replace only (skip drain/evict). */
        if (v->nstripe > 0 && v->conv.phase != META_CONV_RECORD && v->conv.phase != META_CONV_DROP) {
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                int retired = v->stripe_pos[p].retired_ver != 0;
                uint32_t a = v->stripe[p];
                int32_t ai = u32_map_get(&ctx.sm_map, a);
                const struct meta_member *mb = ai >= 0 ? &sm->members[ai] : NULL;
                uint32_t rtarget = ai >= 0 ? ctx.replace_target[ai] : replace_target_of(in, a);
                int need = 0, is_drain = 0;
                if (rtarget) {
                    int32_t rti = u32_map_get(&ctx.sm_map, rtarget);
                    const struct meta_member *nt = rti >= 0 ? &sm->members[rti] : NULL;
                    if (nt && nt->state < META_OUT) {
                        need = 1;
                    } else if (!mb || mb->state >= META_OUT) {
                        rtarget = 0;
                        need = 1;
                    }
                } else if (!mb || mb->state == META_OUT || mb->state == META_DESTROYED) {
                    need = 1;
                } else if (!retired && ctx.needs_stripe_evict[ai]) {
                    need = 1;
                } else if (!retired && mb->state == META_DRAINING) {
                    need = 1;
                    is_drain = 1;
                }
                if (!need)
                    continue;
                if (njobs == cap_jobs) {
                    uint32_t nc = cap_jobs ? cap_jobs * 2 : 32;
                    struct place_job *nj = realloc(jobs, (size_t)nc * sizeof *nj);
                    if (!nj)
                        goto cleanup;
                    jobs = nj;
                    cap_jobs = nc;
                }
                jobs[njobs++] = (struct place_job){
                    .kind = JOB_STRIPE,
                    .vol_idx = vi,
                    .volume = v->number,
                    .pos = p,
                    .old_node = a,
                    .forced_target = rtarget,
                    .margin = smarg,
                    .is_drain = (uint8_t)is_drain,
                    .bytes = vbytes,
                };
            }
        }
    }

    /* 6. Order jobs by E13 (smallest margin first, then non-drain, then larger bytes, then volume number).
     * Mutant PLACE_MUT_ORDER_FIFO leaves jobs in volume-number (FIFO) order. */
    if (njobs > 1 && in->mutant != PLACE_MUT_ORDER_FIFO)
        qsort(jobs, njobs, sizeof *jobs, job_cmp);

    uint32_t rebuild_max = sm->set.rebuild_max ? sm->set.rebuild_max : 2;
    uint32_t stripe_cap = in->set.rebuild_concurrency
                              ? in->set.rebuild_concurrency
                              : (sm->set.rebuild_concurrency ? sm->set.rebuild_concurrency : 4);

    /* 7. Emit proposals respecting concurrency limits (margin <= 0 preempts higher-margin jobs). */
    for (uint32_t ji = 0; ji < njobs; ji++) {
        const struct place_job *j = &jobs[ji];
        const struct meta_volume *v = &sm->volumes[j->vol_idx];
        int urgent = j->margin <= 0;

        if (j->kind == JOB_LOG) {
            if (vol_log_moved[j->vol_idx])
                continue;
            uint32_t sender = log_move_sender(&ctx, v);
            if (!sender)
                continue; /* no reachable ISR member to ship a snapshot/log from: wait instead of wedging move slot */
            int32_t si = u32_map_get(&ctx.sm_map, sender);
            if (si < 0)
                continue;
            uint32_t used_send = urgent ? log_send_urg[si] : log_send[si];
            if (used_send >= rebuild_max)
                continue;
            uint32_t target = 0;
            if (j->forced_target) {
                int32_t ti = u32_map_get(&ctx.sm_map, j->forced_target);
                if (ti >= 0 && !pend_gone[ti] && ctx.placeable[ti] && ctx.log_ok_0[ti] &&
                    plan_bad(&ctx, v, j->forced_target) != PLACE_BAD_PAUSED && /* no other: again after the pause */
                    (j->bytes == 0 ||
                     member_log_eval_pm(in, &sm->members[ti], ctx.pm_by_mi[ti], j->bytes, NULL, NULL, NULL)) &&
                    !vol_has_rep(v, j->forced_target)) {
                    uint32_t used_recv = urgent ? log_recv_urg[ti] : log_recv[ti];
                    if (used_recv < rebuild_max)
                        target = j->forced_target;
                }
            } else {
                target = pick_log_target(&ctx, v, j->pos, j->bytes, log_holds, log_recv, log_recv_urg, log_pairs,
                                         rebuild_max, urgent);
            }
            if (!target)
                continue;
            int32_t ti = u32_map_get(&ctx.sm_map, target);
            if (in->mutant == PLACE_MUT_MOVE_SHRINKS) {
                /* Planted mutant: drops old replica before replacement joins the ISR. */
                struct place_prop rem = {
                    .kind = PLACE_PROP_REPLICA_REMOVE,
                    .volume = v->number,
                    .node = j->old_node,
                    .epoch = v->epoch,
                    .margin = j->margin,
                };
                if (place_out_push(out, &rem) != 0)
                    goto cleanup;
                struct place_prop add = {
                    .kind = PLACE_PROP_REPLICA_ADD,
                    .volume = v->number,
                    .node = target,
                    .other_node = 0,
                    .epoch = v->epoch,
                    .margin = j->margin,
                };
                if (place_out_push(out, &add) != 0)
                    goto cleanup;
            } else {
                struct place_prop add = {
                    .kind = PLACE_PROP_REPLICA_ADD,
                    .volume = v->number,
                    .node = target,
                    .other_node = j->old_node,
                    .epoch = v->epoch,
                    .margin = j->margin,
                };
                if (place_out_push(out, &add) != 0)
                    goto cleanup;
            }
            vol_log_moved[j->vol_idx] = 1;
            if (ti >= 0) {
                log_holds[ti]++;
                log_recv[ti]++;
                if (urgent)
                    log_recv_urg[ti]++;
            }
            if (si >= 0) {
                log_send[si]++;
                if (urgent)
                    log_send_urg[si]++;
            }
        } else {
            if (vol_stripe_moved[j->vol_idx])
                continue;
            uint32_t target = 0;
            int is_rebuild = !j->is_drain;
            if (j->forced_target) {
                int32_t ti = u32_map_get(&ctx.sm_map, j->forced_target);
                const uint8_t *stripe_ok = is_rebuild ? ctx.stripe_ok_reb : ctx.stripe_ok_drn;
                if (ti >= 0 && !pend_gone[ti] && ctx.placeable[ti] && stripe_ok[ti] &&
                    !vol_has_stripe(v, j->forced_target)) {
                    uint32_t used_recv = urgent ? stripe_recv_urg[ti] : stripe_recv[ti];
                    if (used_recv < stripe_cap)
                        target = j->forced_target;
                }
            } else {
                target = pick_stripe_target(&ctx, v, j->pos, is_rebuild, stripe_holds, stripe_recv, stripe_recv_urg,
                                            stripe_pairs, stripe_cap, urgent);
            }
            if (!target)
                continue;
            int32_t ti = u32_map_get(&ctx.sm_map, target);
            uint32_t prev = j->old_node;
            if (v->stripe_pos[j->pos].state == META_STRIPE_FILLING && v->stripe_pos[j->pos].prev != 0 &&
                v->stripe_pos[j->pos].prev != target && u32_map_get(&ctx.sm_map, v->stripe_pos[j->pos].prev) >= 0)
                prev = v->stripe_pos[j->pos].prev;
            if (prev == target)
                prev = 0;
            struct place_prop prop = {
                .kind = PLACE_PROP_STRIPE_SET,
                .volume = v->number,
                .node = target,
                .other_node = prev,
                .pos = j->pos,
                .version = v->stripe_version,
                .reason = META_STRIPE_FILLING,
                .margin = j->margin,
            };
            if (place_out_push(out, &prop) != 0)
                goto cleanup;
            vol_stripe_moved[j->vol_idx] = 1;
            if (ti >= 0) {
                stripe_holds[ti]++;
                stripe_recv[ti]++;
                if (urgent)
                    stripe_recv_urg[ti]++;
            }
        }
    }

cleanup:
    u32_map_free(&vsize_map);
    u32_map_free(&ctx.sm_map);
    free(ctx.pm_by_mi);
    free(ctx.rack_id);
    free(ctx.replace_target);
    free(ctx.heard_fresh);
    free(ctx.placeable);
    free(ctx.chunk_cls);
    free(ctx.log_ok_0);
    free(ctx.log_fast_0);
    free(ctx.log_yppm_0);
    free(ctx.stripe_ok_reb);
    free(ctx.stripe_cppm_reb);
    free(ctx.stripe_ok_drn);
    free(ctx.stripe_cppm_drn);
    free(ctx.lost_compute);
    free(ctx.needs_stripe_evict);
    free(jobs);
    free(faults);
    free(stripe_pairs);
    free(log_pairs);
    free(vol_sm);
    free(vol_ym);
    free(whole_mask);
    free(vol_stripe_moved);
    free(vol_log_moved);
    free(stripe_recv_urg);
    free(stripe_recv);
    free(stripe_holds);
    free(log_send_urg);
    free(log_recv_urg);
    free(log_send);
    free(log_recv);
    free(log_holds);
    free(pend_gone);
}
