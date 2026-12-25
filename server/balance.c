/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * R9 pure cluster balancer (server/place.h; track r9-balance; R9 plan D19;
 * docs/design-cluster.md §3.2, docs/design-cluster-data.md §6.2, §6.3, E9, E51).
 *
 * Pure module (D7): NO I/O, NO clock reads, NO locks, NO globals mutated.
 *
 * Balances:
 *   1. Log replica lists (§3.2 rules 1-4): even replica counts across compute-capable UP members,
 *      preferred-leader (rep[0]) balance, pair spreading, E9 rack survivability never broken,
 *      and R13 capability/role/young_move_pct respected via place_member_log_ok().
 *   2. EC stripe positions (§6.2, E9, E51): chunk bytes per capacity (when meaningful byte-usage
 *      imbalance >= 5% is reported) and capacity-weighted position counts across storage-capable
 *      UP members of the same disk class, never worsening class mix, never breaking E9 rack rule,
 *      and never exceeding the chunk fill mark (place_member_stripe_ok()).
 *   3. Volume leaders (§3.2 rule 2): planned leader transfers (PLACE_PROP_VOLUME_TRANSFER) when
 *      leader_balance_s == 0 (when leader_balance_s > 0, R4's ctransfer.c owns preferred-leader
 *      restoration, and moving rep[0] in step 1 shifts leadership cleanly via cmove without ping-pong).
 *
 * Bounds & safety invariants:
 *   - NEVER runs while any rebuild, drain, OUT evacuation, node replace, replica fault, degraded
 *     ISR/stripe, or redundancy conversion is queued or active.
 *   - NEVER lowers any margin: log moves emit REPLICA_ADD(replaces=src) (add-before-drop), stripe
 *     moves emit STRIPE_SET(FILLING, prev=src) (copy from UP prev, whole before MK_GC release),
 *     and endangered volumes (margin <= 0) are never touched.
 *   - Concurrent bound: at most 5% of a group's positions moving at once (minimum 1), enforced both
 *     per volume and cluster-wide alongside rebuild_max and rebuild_concurrency.
 *   - Automatic plan cap: no automatic plan moves more than 25% of the cluster's positions
 *     (`max_plan = total_pos / 4`, intentionally 0 for tiny clusters with < 4 total positions so
 *     moving >= 1 of <= 3 positions requires operator `--apply`) — when exceeded it stops and logs;
 *     the operator runs `tsdb cluster balance --apply` (in->balance_apply = 1) to override the 25%
 *     cap (still respecting the 5% concurrent bound).
 *
 * Planted mutant:
 *   - `balanceunbounded` (PLACE_MUT_BALANCE_UNBOUNDED): ignores the 25% automatic plan cap.
 */
#include "place.h"
#include "pace.h"

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

/* 5% utilization gap threshold (50,000 ppm) for byte-driven EC stripe balancing. */
#define BAL_UTIL_GAP_PPM 50000ull

/* ------------------------------------------------------------------ pure helpers */

struct bal_u32_map {
    uint32_t *keys;
    int32_t *vals;
    uint32_t mask;
};

static inline uint32_t bal_u32_hash(uint32_t x)
{
    x ^= x >> 16;
    x *= 0x7feb352du;
    x ^= x >> 15;
    x *= 0x846ca68bu;
    x ^= x >> 16;
    return x;
}

static int bal_u32_map_init(struct bal_u32_map *m, uint32_t count)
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

static void bal_u32_map_free(struct bal_u32_map *m)
{
    free(m->keys);
    free(m->vals);
    m->keys = NULL;
    m->vals = NULL;
    m->mask = 0;
}

static void bal_u32_map_put(struct bal_u32_map *m, uint32_t key, int32_t val)
{
    if (!m->vals)
        return;
    uint32_t i = bal_u32_hash(key) & m->mask;
    while (m->vals[i] >= 0) {
        if (m->keys[i] == key)
            return;
        i = (i + 1) & m->mask;
    }
    m->keys[i] = key;
    m->vals[i] = val;
}

static inline int32_t bal_u32_map_get(const struct bal_u32_map *m, uint32_t key)
{
    if (!m->vals)
        return -1;
    uint32_t i = bal_u32_hash(key) & m->mask;
    while (m->vals[i] >= 0) {
        if (m->keys[i] == key)
            return m->vals[i];
        i = (i + 1) & m->mask;
    }
    return -1;
}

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
    *nracks_out = nr;
    return 0;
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

static uint32_t member_chunk_stores_pm(const struct place_in *in, const struct place_member *pm)
{
    if (!in->members && !in->nmembers)
        return 1;
    return pm ? pm->chunk_stores : 0;
}

static uint64_t sat_add_u64(uint64_t a, uint64_t b)
{
    return UINT64_MAX - a < b ? UINT64_MAX : a + b;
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

static void member_chunk_stats_pm(const struct meta_member *mb, const struct place_member *pm, uint64_t *cap_out,
                                  uint64_t *used_out, uint8_t *have_usage_out)
{
    uint64_t cap = 0, used = 0;
    uint32_t nup = 0, nusage = 0;
    for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
        const struct meta_disk *dk = &mb->disks[d];
        if (dk->state != META_STORE_UP || !(dk->uses & META_DISK_USE_CHUNK))
            continue;
        nup++;
        const struct place_disk_usage *du = find_disk_usage_hint(pm, dk->store_id, d);
        uint64_t sz = (du && du->size_bytes > 0) ? du->size_bytes : dk->size_bytes;
        cap = sat_add_u64(cap, sz);
        if (du && du->have_usage && sz > 0) {
            used = sat_add_u64(used, du->chunk_bytes);
            nusage++;
        }
    }
    *cap_out = cap;
    *used_out = used;
    *have_usage_out = (nup > 0 && nusage == nup && cap > 0) ? 1 : 0;
}

/* Compute cluster-wide chunk fill mark in O(N) from precomputed chunk_cap[] and rack_id[]. */
static uint64_t chunk_fill_mark_ppm_pre(const struct meta_state *sm, const uint64_t *chunk_cap, const int32_t *rack_id,
                                        uint32_t nracks)
{
    uint32_t nm = sm->nmembers;
    int all_racked = 1;
    uint64_t total_cap = 0, max_node = 0;
    uint32_t nstorage = 0;
    uint64_t *rack_cap = nracks ? calloc(nracks, sizeof *rack_cap) : NULL;
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0)
            continue;
        uint64_t mcap = chunk_cap[i];
        if (mcap == 0)
            continue;
        nstorage++;
        total_cap = sat_add_u64(total_cap, mcap);
        if (mcap > max_node)
            max_node = mcap;
        if (rack_id[i] < 0)
            all_racked = 0;
        else if (rack_cap)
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
        for (uint32_t i = 0; i < nm; i++) {
            const struct meta_member *mb = &sm->members[i];
            if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0 || chunk_cap[i] == 0)
                continue;
            int seen = 0;
            for (uint32_t j = 0; j < i; j++) {
                if (sm->members[j].state < META_OUT && sm->members[j].role != META_ROLE_COMPUTE &&
                    sm->members[j].ndisks > 0 && chunk_cap[j] > 0 && rack_id[j] == rack_id[i]) {
                    seen = 1;
                    break;
                }
            }
            if (seen)
                continue;
            uint64_t dcap = 0;
            for (uint32_t j = i; j < nm; j++) {
                if (sm->members[j].state < META_OUT && sm->members[j].role != META_ROLE_COMPUTE &&
                    sm->members[j].ndisks > 0 && rack_id[j] == rack_id[i])
                    dcap = sat_add_u64(dcap, chunk_cap[j]);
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

struct bal_live_ctx {
    const struct bal_u32_map *sm_map;
    const uint8_t *heard_fresh;
};

static int bal_member_live(const void *vctx, uint32_t node)
{
    const struct bal_live_ctx *ctx = vctx;
    int32_t mi = bal_u32_map_get(ctx->sm_map, node);
    if (mi < 0)
        return 0;
    return ctx->heard_fresh[mi];
}

/* Compute rack stats for `mis[0..n)` using pre-interned integer rack_id[] (zero strcmp, zero member_idx). */
static void compute_rack_stats(const int32_t *rack_id, const int32_t *mis, uint32_t n, uint8_t *all_racks_out,
                               uint32_t *max_out, uint32_t *max_cnt_out)
{
    uint8_t all_racks = (n > 0) ? 1 : 0;
    uint32_t mx = 0, mxcnt = 0;
    for (uint32_t i = 0; i < n; i++) {
        if (mis[i] < 0 || rack_id[mis[i]] < 0) {
            all_racks = 0;
            continue;
        }
        int32_t r = rack_id[mis[i]];
        int seen = 0;
        for (uint32_t j = 0; j < i; j++) {
            if (mis[j] >= 0 && rack_id[mis[j]] == r) {
                seen = 1;
                break;
            }
        }
        if (seen)
            continue;
        uint32_t c = 0;
        for (uint32_t j = i; j < n; j++)
            if (mis[j] >= 0 && rack_id[mis[j]] == r)
                c++;
        if (c > mx) {
            mx = c;
            mxcnt = 1;
        } else if (c == mx) {
            mxcnt++;
        }
    }
    *all_racks_out = all_racks;
    *max_out = mx;
    *max_cnt_out = mxcnt;
}

static int vol_log_surv_mi(const struct meta_volume *v, const int32_t *rack_id, const int32_t *mis, uint32_t n)
{
    if (n < 2)
        return 0;
    uint8_t all_r = 0;
    uint32_t mx = 0, mxc = 0;
    compute_rack_stats(rack_id, mis, n, &all_r, &mx, &mxc);
    if (!all_r)
        return 0;
    uint32_t floor_rep = v->min_isr ? v->min_isr : 1;
    return (mx < n && (n - mx) >= floor_rep) ? 1 : 0;
}

static int vol_stripe_geoms_surv_mi(const struct meta_volume *v, const int32_t *rack_id, const int32_t *mis,
                                    uint32_t ns)
{
    struct {
        uint32_t npos;
        uint8_t m;
    } geoms[2];
    int ngeoms = 0;
    if (v->redundancy == META_RED_EC) {
        uint32_t need = (uint32_t)v->ec_k + (uint32_t)v->ec_m;
        if (ns == 0 || ns > META_STRIPE_MAX || ns < need || need == 0)
            return 0;
        geoms[ngeoms].npos = need;
        geoms[ngeoms].m = v->ec_m;
        ngeoms++;
    }
    if (v->mixed_redundancy == META_RED_EC) {
        uint32_t need = (uint32_t)v->mixed_k + (uint32_t)v->mixed_m;
        if (need > 0 && ns >= need && ns <= META_STRIPE_MAX) {
            geoms[ngeoms].npos = need;
            geoms[ngeoms].m = v->mixed_m;
            ngeoms++;
        }
    }
    for (int g = 0; g < ngeoms; g++) {
        uint8_t all_r = 0;
        uint32_t mx = 0, mxc = 0;
        compute_rack_stats(rack_id, mis, geoms[g].npos, &all_r, &mx, &mxc);
        if (!all_r || mx > geoms[g].m)
            return 0;
    }
    return 1;
}

static int vol_orig_log_surv(const struct meta_volume *v, const struct bal_u32_map *sm_map, const int32_t *rack_id)
{
    int32_t mis[META_REPLICAS_MAX];
    uint32_t nfull = 0;
    for (uint32_t i = 0; i < v->nrep && i < META_REPLICAS_MAX; i++) {
        if (v->rep[i].learner)
            continue;
        int32_t mi = bal_u32_map_get(sm_map, v->rep[i].node);
        if (mi < 0 || rack_id[mi] < 0)
            return 0;
        mis[nfull++] = mi;
    }
    return vol_log_surv_mi(v, rack_id, mis, nfull);
}

static int vol_orig_stripe_surv(const struct meta_volume *v, const struct bal_u32_map *sm_map, const int32_t *rack_id)
{
    uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
    int32_t mis[META_STRIPE_MAX];
    for (uint32_t i = 0; i < ns; i++)
        mis[i] = bal_u32_map_get(sm_map, v->stripe[i]);
    return vol_stripe_geoms_surv_mi(v, rack_id, mis, ns);
}

static uint32_t log_move_sender_fast(const struct meta_state *sm, const struct bal_u32_map *sm_map,
                                     const uint8_t *heard_fresh, const struct meta_volume *v)
{
    if (v->leader) {
        int32_t li = bal_u32_map_get(sm_map, v->leader);
        if (li >= 0 && sm->members[li].state == META_UP && heard_fresh[li] && meta_volume_in_isr(v, v->leader))
            return v->leader;
    }
    for (uint32_t i = 0; i < v->nisr; i++) {
        int32_t mi = bal_u32_map_get(sm_map, v->isr[i]);
        if (mi >= 0 && sm->members[mi].state == META_UP && heard_fresh[mi])
            return v->isr[i];
    }
    return 0;
}

/* Strict Lyapunov check for weighted load (holds / cap): returns 1 if moving 1 unit from src to dst
 * strictly lowers max load and strictly reduces |load_src - load_dst| (guaranteed convergence, zero ping-pong). */
static int weighted_improves(uint64_t h_src, uint64_t c_src, uint64_t h_dst, uint64_t c_dst, uint64_t *score_out)
{
    if (h_src == 0 || c_src == 0 || c_dst == 0)
        return 0;
    __uint128_t bs = (__uint128_t)h_src * c_dst;
    __uint128_t bd = (__uint128_t)h_dst * c_src;
    if (bs <= bd)
        return 0;
    __uint128_t as = (__uint128_t)(h_src - 1) * c_dst;
    __uint128_t ad = (__uint128_t)(h_dst + 1) * c_src;
    if (ad > bs)
        return 0;
    __uint128_t diff_before = bs - bd;
    __uint128_t diff_after = as >= ad ? (as - ad) : (ad - as);
    if (diff_after >= diff_before)
        return 0;
    if (score_out) {
        /* Normalized reduction scaled to ppm: (diff_before - diff_after) / (c_src * c_dst). */
        __uint128_t red = diff_before - diff_after;
        /* Avoid 128-bit overflow on huge byte sizes by scaling caps down if needed. */
        uint64_t cs = c_src, cd = c_dst;
        while (cs > (1ull << 30) || cd > (1ull << 30)) {
            cs = (cs >> 10) ? (cs >> 10) : 1;
            cd = (cd >> 10) ? (cd >> 10) : 1;
        }
        __uint128_t bsn = (__uint128_t)h_src * cd;
        __uint128_t bdn = (__uint128_t)h_dst * cs;
        __uint128_t asn = (__uint128_t)(h_src - 1) * cd;
        __uint128_t adn = (__uint128_t)(h_dst + 1) * cs;
        __uint128_t db = bsn > bdn ? bsn - bdn : 0;
        __uint128_t da = asn >= adn ? asn - adn : adn - asn;
        __uint128_t r = db > da ? db - da : (red ? 1 : 0);
        __uint128_t denom = (__uint128_t)cs * cd;
        uint64_t sc = denom ? (uint64_t)((r * 1000000ull) / denom) : 1;
        *score_out = sc ? sc : 1;
    }
    return 1;
}

/* ------------------------------------------------------------------ per-member slot list (O(1) swap-remove) */

struct bal_slot {
    uint32_t vi;
    uint16_t slot;
};

struct bal_slot_vec {
    struct bal_slot *items;
    uint32_t n, cap;
};

static int slot_vec_push(struct bal_slot_vec *v, uint32_t vi, uint16_t slot, uint32_t *idx_out)
{
    if (v->n == v->cap) {
        uint32_t nc = v->cap ? v->cap * 2 : 16;
        struct bal_slot *ni = realloc(v->items, (size_t)nc * sizeof *ni);
        if (!ni)
            return -1;
        v->items = ni;
        v->cap = nc;
    }
    uint32_t idx = v->n++;
    v->items[idx] = (struct bal_slot){.vi = vi, .slot = slot};
    if (idx_out)
        *idx_out = idx;
    return 0;
}

/* ------------------------------------------------------------------ Stage B pair score cache */

struct bal_pair_sc {
    uint8_t ok;
    uint8_t by_bytes;
    uint64_t score;
};

static inline int pair_sc_gt(uint8_t bb_a, uint64_t sc_a, uint8_t bb_b, uint64_t sc_b)
{
    return (bb_a != bb_b) ? (bb_a > bb_b) : (sc_a > sc_b);
}

static inline struct bal_pair_sc eval_stripe_pair(const struct place_in *in, uint32_t smi, uint32_t dmi,
                                                  const uint8_t *elig_stripe, const uint8_t *chunk_cls,
                                                  const uint64_t *chunk_cap, const uint64_t *chunk_used,
                                                  const uint8_t *have_usage, const uint32_t *stripe_holds,
                                                  const int *cls_all_cap, uint64_t mark_ppm, uint32_t src_movable)
{
    struct bal_pair_sc r = {0, 0, 0};
    if (!elig_stripe[dmi] || dmi == smi || stripe_holds[smi] == 0 || src_movable == 0)
        return r;
    uint8_t scls = chunk_cls[smi];
    if (in->mutant != PLACE_MUT_MIX_STRIPE && chunk_cls[dmi] != scls)
        return r;
    uint64_t est_b = have_usage[smi] ? (chunk_used[smi] / stripe_holds[smi]) : 0;
    int by_bytes = 0;
    uint64_t score = 0;
    int both_usage = have_usage[smi] && have_usage[dmi] && chunk_cap[smi] > 0 && chunk_cap[dmi] > 0;
    if (both_usage && est_b > 0) {
        uint64_t us = (uint64_t)(((__uint128_t)chunk_used[smi] * 1000000ull) / chunk_cap[smi]);
        uint64_t ud = (uint64_t)(((__uint128_t)chunk_used[dmi] * 1000000ull) / chunk_cap[dmi]);
        uint64_t nu_d = (uint64_t)(((__uint128_t)sat_add_u64(chunk_used[dmi], est_b) * 1000000ull) / chunk_cap[dmi]);
        if (in->mutant != PLACE_MUT_PLACE_FULL && nu_d >= mark_ppm)
            return r;
        if (us > ud + BAL_UTIL_GAP_PPM) {
            uint64_t nu_s = (uint64_t)(((__uint128_t)(chunk_used[smi] - est_b) * 1000000ull) / chunk_cap[smi]);
            uint64_t diff_b = us - ud;
            uint64_t diff_a = nu_s >= nu_d ? (nu_s - nu_d) : (nu_d - nu_s);
            if (nu_d < us && diff_a < diff_b) {
                by_bytes = 1;
                score = diff_b - diff_a;
            }
        }
    }
    if (!by_bytes) {
        uint64_t cs = (scls <= META_DISK_CLASS_LAST && cls_all_cap[scls]) ? chunk_cap[smi] : 1ull;
        uint64_t cd = (scls <= META_DISK_CLASS_LAST && cls_all_cap[scls]) ? chunk_cap[dmi] : 1ull;
        if (!weighted_improves(stripe_holds[smi], cs, stripe_holds[dmi], cd, &score))
            return r;
        if (both_usage && est_b > 0) {
            uint64_t nu_s = (uint64_t)(((__uint128_t)(chunk_used[smi] - est_b) * 1000000ull) / chunk_cap[smi]);
            uint64_t nu_d = (uint64_t)(((__uint128_t)sat_add_u64(chunk_used[dmi], est_b) * 1000000ull) /
                                       chunk_cap[dmi]);
            if (nu_d > nu_s + BAL_UTIL_GAP_PPM)
                return r;
        }
    }
    r.ok = 1;
    r.by_bytes = (uint8_t)by_bytes;
    r.score = score;
    return r;
}

static void recompute_row_max(uint32_t smi, uint32_t nm, const struct bal_pair_sc *pair_sc, uint8_t *row_ok,
                              uint8_t *row_bb, uint64_t *row_sc, uint8_t *row_dirty)
{
    const struct bal_pair_sc *row = &pair_sc[(size_t)smi * nm];
    uint8_t ok = 0, bb = 0;
    uint64_t sc = 0;
    for (uint32_t d = 0; d < nm; d++) {
        if (!row[d].ok)
            continue;
        if (!ok || pair_sc_gt(row[d].by_bytes, row[d].score, bb, sc)) {
            ok = 1;
            bb = row[d].by_bytes;
            sc = row[d].score;
        }
    }
    row_ok[smi] = ok;
    row_bb[smi] = bb;
    row_sc[smi] = sc;
    row_dirty[smi] = 0;
}

/* ------------------------------------------------------------------ core planner */

struct bal_move {
    enum place_prop_kind kind; /* PLACE_PROP_REPLICA_ADD or PLACE_PROP_STRIPE_SET */
    uint32_t vol_idx;
    uint32_t volume;
    uint32_t pos; /* stripe pos (STRIPE_SET) or rep slot (REPLICA_ADD) */
    uint32_t src_mi;
    uint32_t dst_mi;
    uint32_t src_node;
    uint32_t dst_node;
    uint64_t epoch;
    uint64_t stripe_ver;
};

struct bal_xfer {
    uint32_t vol_idx;
    uint32_t volume;
    uint32_t src_mi;
    uint32_t dst_mi;
    uint32_t dst_node;
};

static int plan_push(struct bal_move **arr, uint32_t *n, uint32_t *cap, const struct bal_move *m)
{
    if (*n == *cap) {
        uint32_t nc = *cap ? *cap * 2 : 32;
        struct bal_move *na = realloc(*arr, (size_t)nc * sizeof *na);
        if (!na)
            return -1;
        *arr = na;
        *cap = nc;
    }
    (*arr)[(*n)++] = *m;
    return 0;
}

static int xfer_push(struct bal_xfer **arr, uint32_t *n, uint32_t *cap, const struct bal_xfer *x)
{
    if (*n == *cap) {
        uint32_t nc = *cap ? *cap * 2 : 16;
        struct bal_xfer *na = realloc(*arr, (size_t)nc * sizeof *na);
        if (!na)
            return -1;
        *arr = na;
        *cap = nc;
    }
    (*arr)[(*n)++] = *x;
    return 0;
}

struct bal_sorted_pair {
    uint64_t score;
    uint32_t s;
    uint32_t d;
    uint8_t by_bytes;
};

static int bal_sorted_pair_cmp(const void *a, const void *b)
{
    const struct bal_sorted_pair *x = a, *y = b;
    if (x->by_bytes != y->by_bytes)
        return x->by_bytes > y->by_bytes ? -1 : 1;
    if (x->score != y->score)
        return x->score > y->score ? -1 : 1;
    if (x->s != y->s)
        return x->s < y->s ? -1 : 1;
    return x->d < y->d ? -1 : (x->d > y->d ? 1 : 0);
}

static void sort_mi_desc_by(uint32_t *arr, uint32_t n, const uint32_t *key)
{
    for (uint32_t i = 1; i < n; i++) {
        uint32_t x = arr[i];
        uint32_t kx = key[x];
        uint32_t j = i;
        while (j > 0 && key[arr[j - 1]] < kx) {
            arr[j] = arr[j - 1];
            j--;
        }
        arr[j] = x;
    }
}

static void sort_mi_asc_by(uint32_t *arr, uint32_t n, const uint32_t *key)
{
    for (uint32_t i = 1; i < n; i++) {
        uint32_t x = arr[i];
        uint32_t kx = key[x];
        uint32_t j = i;
        while (j > 0 && key[arr[j - 1]] > kx) {
            arr[j] = arr[j - 1];
            j--;
        }
        arr[j] = x;
    }
}

/* 1 if a copy of `v` has failed on `node` (place.h, D-41): an even count of copies is not worth another one there */
static int bal_bad(const struct place_in *in, const struct meta_volume *v, uint32_t node)
{
    return in->mutant != PLACE_MUT_BALANCE_BAD &&
           place_bad_rank(in->bads, v->number, node, in->mono_ms) != PLACE_BAD_NONE;
}

static void balance_run(const struct place_in *in, struct place_out *out, struct balance_summary *sum)
{
    if (sum)
        memset(sum, 0, sizeof *sum);
    if (!in || !in->sm || !in->sm->initialised || in->sm->mode != META_MODE_REPLICATED)
        return;

    const struct meta_state *sm = in->sm;
    uint32_t nm = sm->nmembers, nv = sm->nvolumes;
    if (nm < 2 || nv == 0)
        return;

    /* When emitting proposals (out != NULL), respect balance setting and trigger gate unless --apply. */
    if (out && !in->balance_apply) {
        if (!sm->set.balance)
            return;
        if (in->balance_gate)
            return;
    }

    /* 1. Never run while pout_plan or place_plan emitted any state-drop or rebuild proposal this tick. */
    if (out) {
        for (uint32_t i = 0; i < out->nprops; i++) {
            const struct place_prop *p = &out->props[i];
            if (p->kind == PLACE_PROP_MEMBER_STATE && p->state >= META_DOWN) {
                if (sum)
                    sum->rebuild_busy = 1;
                return;
            }
            if (p->kind == PLACE_PROP_REPLICA_ADD || p->kind == PLACE_PROP_REPLICA_REMOVE ||
                p->kind == PLACE_PROP_STRIPE_SET || p->kind == PLACE_PROP_STRIPE_WHOLE ||
                p->kind == PLACE_PROP_MOVE_CANCEL || p->kind == PLACE_PROP_GC_RELEASE) {
                if (sum)
                    sum->rebuild_busy = 1;
                return;
            }
        }
    }

    /* 2. Build O(1) member/pm/rack indices and check member-level rebuild blockers. */
    struct bal_u32_map sm_map = {0};
    struct bal_u32_map vsize_map = {0};
    const struct place_member **pm_by_mi = calloc(nm, sizeof *pm_by_mi);
    int32_t *rack_id = malloc((size_t)nm * sizeof *rack_id);
    uint8_t *replace_old = calloc(nm, sizeof *replace_old);
    uint8_t *heard_fresh = calloc(nm, sizeof *heard_fresh);
    uint8_t *placeable = calloc(nm, sizeof *placeable);
    uint32_t nracks = 0;

    uint8_t *elig_log = NULL, *fast_log = NULL, *elig_stripe = NULL, *chunk_cls = NULL, *have_usage = NULL;
    uint64_t *chunk_cap = NULL, *chunk_used = NULL, *real_used_init = NULL, *real_used = NULL, *vol_bytes = NULL;
    uint32_t *log_holds = NULL, *rep0_holds = NULL, *leads = NULL, *stripe_holds = NULL, *real_stripe_holds = NULL;
    uint32_t *log_recv = NULL, *log_send = NULL, *stripe_recv = NULL;
    uint32_t *log_pairs = NULL, *stripe_pairs = NULL;
    int *vol_ym = NULL, *vol_sm = NULL;
    uint32_t *vol_inflight = NULL, *sim_nrep = NULL;
    uint8_t *vol_busy_log = NULL, *vol_busy_stripe = NULL;
    int32_t (*sim_rep)[META_REPLICAS_MAX] = NULL;
    int32_t (*sim_stripe)[META_STRIPE_MAX] = NULL;
    int32_t *vol_leader_mi = NULL;
    int32_t (*vol_isr_mi)[META_REPLICAS_MAX] = NULL;
    struct bal_move *plan = NULL;
    uint32_t nplan = 0, cap_plan = 0;
    struct bal_xfer *xfers = NULL;
    uint32_t nxfers = 0, cap_xfers = 0;

    if (!pm_by_mi || !rack_id || !replace_old || !heard_fresh || !placeable || bal_u32_map_init(&sm_map, nm) != 0 ||
        build_rack_ids(sm, rack_id, &nracks) != 0)
        goto cleanup;

    for (uint32_t i = 0; i < nm; i++)
        bal_u32_map_put(&sm_map, sm->members[i].id, (int32_t)i);
    if (in->members) {
        for (uint32_t i = 0; i < in->nmembers; i++) {
            int32_t mi = bal_u32_map_get(&sm_map, in->members[i].id);
            if (mi >= 0 && !pm_by_mi[mi])
                pm_by_mi[mi] = &in->members[i];
        }
    }
    if (in->replaces) {
        for (uint32_t i = 0; i < in->nreplaces; i++) {
            if (!in->replaces[i].new_node)
                continue;
            int32_t mi = bal_u32_map_get(&sm_map, in->replaces[i].old_node);
            if (mi >= 0)
                replace_old[mi] = 1;
        }
    }
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        if (mb->replaced_by != 0 || replace_old[i]) {
            if (sum)
                sum->rebuild_busy = 1;
            goto cleanup;
        }
        if (mb->state == META_UP && in->members) {
            const struct place_member *pm = pm_by_mi[i];
            if (pm && pm->nfaults > 0) {
                if (sum)
                    sum->rebuild_busy = 1;
                goto cleanup;
            }
        }
        heard_fresh[i] = (uint8_t)member_heard_fresh_pm(in, mb->id, pm_by_mi[i]);
        placeable[i] = (uint8_t)(mb->state == META_UP && (mb->flags & META_MF_VOLUMES_OK) && mb->replaced_by == 0 &&
                                 !replace_old[i] && sm->prepared_node != mb->id && heard_fresh[i]);
    }

    /* 3. Allocate scratch state for virtual greedy pass. */
    elig_log = calloc(nm, sizeof *elig_log);
    fast_log = calloc(nm, sizeof *fast_log);
    elig_stripe = calloc(nm, sizeof *elig_stripe);
    chunk_cls = calloc(nm, sizeof *chunk_cls);
    chunk_cap = calloc(nm, sizeof *chunk_cap);
    chunk_used = calloc(nm, sizeof *chunk_used);
    real_used_init = calloc(nm, sizeof *real_used_init);
    real_used = calloc(nm, sizeof *real_used);
    have_usage = calloc(nm, sizeof *have_usage);
    log_holds = calloc(nm, sizeof *log_holds);
    rep0_holds = calloc(nm, sizeof *rep0_holds);
    leads = calloc(nm, sizeof *leads);
    stripe_holds = calloc(nm, sizeof *stripe_holds);
    real_stripe_holds = calloc(nm, sizeof *real_stripe_holds);
    log_recv = calloc(nm, sizeof *log_recv);
    log_send = calloc(nm, sizeof *log_send);
    stripe_recv = calloc(nm, sizeof *stripe_recv);
    log_pairs = calloc((size_t)nm * nm, sizeof *log_pairs);
    stripe_pairs = calloc((size_t)nm * nm, sizeof *stripe_pairs);
    vol_ym = calloc(nv, sizeof *vol_ym);
    vol_sm = calloc(nv, sizeof *vol_sm);
    vol_bytes = calloc(nv, sizeof *vol_bytes);
    vol_inflight = calloc(nv, sizeof *vol_inflight);
    vol_busy_log = calloc(nv, sizeof *vol_busy_log);
    vol_busy_stripe = calloc(nv, sizeof *vol_busy_stripe);
    sim_nrep = calloc(nv, sizeof *sim_nrep);
    sim_rep = calloc(nv, sizeof *sim_rep);
    sim_stripe = calloc(nv, sizeof *sim_stripe);
    vol_leader_mi = malloc((size_t)nv * sizeof *vol_leader_mi);
    vol_isr_mi = malloc((size_t)nv * sizeof *vol_isr_mi);

    if (!elig_log || !fast_log || !elig_stripe || !chunk_cls || !chunk_cap || !chunk_used || !real_used_init ||
        !real_used || !have_usage || !log_holds || !rep0_holds || !leads || !stripe_holds || !real_stripe_holds ||
        !log_recv || !log_send || !stripe_recv || !log_pairs || !stripe_pairs || !vol_ym || !vol_sm || !vol_bytes ||
        !vol_inflight || !vol_busy_log || !vol_busy_stripe || !sim_nrep || !sim_rep || !sim_stripe || !vol_leader_mi ||
        !vol_isr_mi)
        goto cleanup;

    if (in->vol_sizes && in->nvol_sizes > 0) {
        if (bal_u32_map_init(&vsize_map, in->nvol_sizes) != 0)
            goto cleanup;
        for (uint32_t i = 0; i < in->nvol_sizes; i++)
            bal_u32_map_put(&vsize_map, in->vol_sizes[i].volume, (int32_t)i);
    }

    /* 4. Inspect every replicated volume: detect any queued/active rebuild, compute margins and total positions. */
    struct bal_live_ctx lctx = {.sm_map = &sm_map, .heard_fresh = heard_fresh};
    struct meta_liveness liveness = {.live = bal_member_live, .ctx = &lctx};
    uint32_t total_pos = 0;
    uint32_t inflight_bal = 0;
    int rebuild_busy = 0;

    for (uint32_t vi = 0; vi < nv; vi++) {
        vol_leader_mi[vi] = -1;
        const struct meta_volume *v = &sm->volumes[vi];
        if (v->kind != META_VOL_REPLICATED)
            continue;
        if (v->conv.phase != META_CONV_NONE) {
            rebuild_busy = 1;
            break;
        }
        if (vsize_map.vals) {
            int32_t vsi = bal_u32_map_get(&vsize_map, v->number);
            if (vsi >= 0)
                vol_bytes[vi] = in->vol_sizes[vsi].bytes;
        }
        meta_vol_margins(sm, v, &liveness, &vol_ym[vi], &vol_sm[vi]);

        uint32_t moving_node = 0, moving_replaces = 0;
        uint32_t full_nrep = 0;
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            const struct meta_replica *r = &v->rep[k];
            int32_t mi = bal_u32_map_get(&sm_map, r->node);
            if (mi < 0 || sm->members[mi].state != META_UP || !heard_fresh[mi]) {
                rebuild_busy = 1;
                break;
            }
            if (r->learner || r->replaces) {
                if (r->replaces == 0) {
                    rebuild_busy = 1; /* reset/catch-up rebuild */
                    break;
                }
                int32_t ri = bal_u32_map_get(&sm_map, r->replaces);
                if (ri < 0 || sm->members[ri].state != META_UP || !heard_fresh[ri]) {
                    rebuild_busy = 1; /* replacing a DOWN/DRAINING/OUT/DESTROYED member */
                    break;
                }
                moving_node = r->node;
                moving_replaces = r->replaces;
            }
            if (!r->replaces)
                full_nrep++;
        }
        if (rebuild_busy)
            break;
        if (v->nisr < full_nrep) {
            rebuild_busy = 1; /* degraded log group */
            break;
        }

        /* Build effective post-move log replica set for balance accounting. */
        uint32_t sn = 0;
        for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
            const struct meta_replica *r = &v->rep[k];
            if (moving_replaces && r->node == moving_replaces) {
                int32_t bi = bal_u32_map_get(&sm_map, moving_node);
                if (bi >= 0 && sn < META_REPLICAS_MAX)
                    sim_rep[vi][sn++] = bi;
            } else if (moving_replaces && r->node == moving_node && r->replaces == moving_replaces) {
                continue;
            } else {
                int32_t mi = bal_u32_map_get(&sm_map, r->node);
                if (mi >= 0 && sn < META_REPLICAS_MAX)
                    sim_rep[vi][sn++] = mi;
            }
        }
        sim_nrep[vi] = sn;
        total_pos += sn;

        for (uint32_t k = 0; k < sn; k++) {
            int32_t mi = sim_rep[vi][k];
            log_holds[mi]++;
            if (k == 0)
                rep0_holds[mi]++;
        }
        for (uint32_t a = 0; a < sn; a++)
            for (uint32_t b = a + 1; b < sn; b++) {
                log_pairs[(size_t)sim_rep[vi][a] * nm + (size_t)sim_rep[vi][b]]++;
                log_pairs[(size_t)sim_rep[vi][b] * nm + (size_t)sim_rep[vi][a]]++;
            }

        if (v->leader) {
            int32_t li = bal_u32_map_get(&sm_map, v->leader);
            vol_leader_mi[vi] = li;
            if (li >= 0)
                leads[li]++;
        }
        for (uint32_t j = 0; j < v->nisr && j < META_REPLICAS_MAX; j++)
            vol_isr_mi[vi][j] = bal_u32_map_get(&sm_map, v->isr[j]);

        if (moving_node) {
            vol_busy_log[vi] = 1;
            vol_inflight[vi]++;
            inflight_bal++;
            int32_t bi = bal_u32_map_get(&sm_map, moving_node);
            if (bi >= 0)
                log_recv[bi]++;
            uint32_t snd = log_move_sender_fast(sm, &sm_map, heard_fresh, v);
            int32_t si = snd ? bal_u32_map_get(&sm_map, snd) : -1;
            if (si >= 0)
                log_send[si]++;
        }

        if (v->redundancy == META_RED_EC) {
            uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
            total_pos += ns;
            for (uint32_t p = 0; p < ns; p++) {
                if (v->stripe_pos[p].retired_ver != 0) {
                    rebuild_busy = 1;
                    break;
                }
                int32_t hi = bal_u32_map_get(&sm_map, v->stripe[p]);
                if (hi < 0 || sm->members[hi].state != META_UP || !heard_fresh[hi] ||
                    member_chunk_stores_pm(in, pm_by_mi[hi]) == 0) {
                    rebuild_busy = 1;
                    break;
                }
                sim_stripe[vi][p] = hi;
                stripe_holds[hi]++;
                if (v->stripe_pos[p].state == META_STRIPE_FILLING) {
                    uint32_t pr = v->stripe_pos[p].prev;
                    int32_t pi = pr ? bal_u32_map_get(&sm_map, pr) : -1;
                    if (pi < 0 || sm->members[pi].state != META_UP || !heard_fresh[pi] ||
                        member_chunk_stores_pm(in, pm_by_mi[pi]) == 0 || vol_sm[vi] <= 0) {
                        rebuild_busy = 1;
                        break;
                    }
                    vol_busy_stripe[vi] = 1;
                    vol_inflight[vi]++;
                    inflight_bal++;
                    stripe_recv[hi]++;
                }
            }
            if (rebuild_busy)
                break;
            uint32_t vcap = ns / 20;
            if (vcap < 1)
                vcap = 1;
            if (vol_inflight[vi] > vcap) {
                rebuild_busy = 1; /* >5% in flight on one group must be an active rebuild/return wave */
                break;
            }
            for (uint32_t a = 0; a < ns; a++)
                for (uint32_t b = a + 1; b < ns; b++) {
                    stripe_pairs[(size_t)sim_stripe[vi][a] * nm + (size_t)sim_stripe[vi][b]]++;
                    stripe_pairs[(size_t)sim_stripe[vi][b] * nm + (size_t)sim_stripe[vi][a]]++;
                }
        }
    }

    if (rebuild_busy || total_pos == 0) {
        if (sum) {
            sum->total_pos = total_pos;
            sum->rebuild_busy = (uint8_t)rebuild_busy;
        }
        goto cleanup;
    }

    uint32_t max_plan = total_pos / 4;
    uint32_t max_conc = total_pos / 20;
    if (max_conc < 1)
        max_conc = 1;

    /* 5. Classify eligible UP members for log and EC stripe balancing using r13-place helpers (O(N * D)). */
    uint32_t n_log_elig = 0, n_fast_elig = 0, n_stripe_elig = 0;
    for (uint32_t i = 0; i < nm; i++) {
        const struct meta_member *mb = &sm->members[i];
        chunk_cls[i] = place_member_chunk_class(mb);
        member_chunk_stats_pm(mb, pm_by_mi[i], &chunk_cap[i], &chunk_used[i], &have_usage[i]);
        real_used_init[i] = chunk_used[i];
        real_used[i] = chunk_used[i];
        real_stripe_holds[i] = stripe_holds[i];
        fast_log[i] = (uint8_t)((mb->ndisks == 0) || meta_member_has_fast_disk(mb));
    }
    uint64_t mark_ppm = chunk_fill_mark_ppm_pre(sm, chunk_cap, rack_id, nracks);
    for (uint32_t i = 0; i < nm; i++) {
        if (!placeable[i])
            continue;
        const struct meta_member *mb = &sm->members[i];
        if (place_member_log_ok(in, mb, 0, NULL)) {
            elig_log[i] = 1;
            n_log_elig++;
            n_fast_elig += fast_log[i];
        }
        if (place_member_stripe_ok_mark(in, mb, 0, mark_ppm, NULL)) {
            elig_stripe[i] = 1;
            n_stripe_elig++;
        }
    }

    /* 6. Stage A: Greedy pass over log replica lists (§3.2 rules 1-4, E9, R13). */
    int stop_over_cap = (out != NULL && !in->balance_apply && in->mutant != PLACE_MUT_BALANCE_UNBOUNDED);
    uint32_t plan_log = 0;
    if (n_log_elig >= 2) {
        struct bal_slot_vec *log_pos = calloc(nm, sizeof *log_pos);
        uint32_t (*log_slot_idx)[META_REPLICAS_MAX] = calloc(nv, sizeof *log_slot_idx);
        uint8_t *rep_all_racks = calloc(nv, sizeof *rep_all_racks);
        uint32_t *rep_rack_max = calloc(nv, sizeof *rep_rack_max);
        uint32_t *rep_rack_max_cnt = calloc(nv, sizeof *rep_rack_max_cnt);
        uint8_t *rep_surv = calloc(nv, sizeof *rep_surv);
        uint8_t *orig_stripe_surv = calloc(nv, sizeof *orig_stripe_surv);
        uint32_t *src_ord = malloc((size_t)nm * sizeof *src_ord);
        uint32_t *dst_ord = malloc((size_t)nm * sizeof *dst_ord);
        uint32_t *fast_dsts = malloc((size_t)nm * sizeof *fast_dsts);
        int stage_a_ok = log_pos && log_slot_idx && rep_all_racks && rep_rack_max && rep_rack_max_cnt && rep_surv &&
                         orig_stripe_surv && src_ord && dst_ord && fast_dsts;

        if (stage_a_ok) {
            uint32_t n_fast_dsts = 0;
            for (uint32_t i = 0; i < nm; i++)
                if (elig_log[i] && fast_log[i])
                    fast_dsts[n_fast_dsts++] = i;

            for (uint32_t vi = 0; vi < nv; vi++) {
                const struct meta_volume *v = &sm->volumes[vi];
                if (v->kind != META_VOL_REPLICATED || vol_ym[vi] <= 0 || vol_busy_log[vi] || sim_nrep[vi] == 0)
                    continue;
                uint32_t sn = sim_nrep[vi];
                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                    compute_rack_stats(rack_id, sim_rep[vi], sn, &rep_all_racks[vi], &rep_rack_max[vi],
                                       &rep_rack_max_cnt[vi]);
                    orig_stripe_surv[vi] = (uint8_t)vol_orig_stripe_surv(v, &sm_map, rack_id);
                    rep_surv[vi] =
                        (uint8_t)(orig_stripe_surv[vi] && vol_log_surv_mi(v, rack_id, sim_rep[vi], sn));
                }
                for (uint32_t k = 0; k < sn; k++) {
                    uint32_t smi = (uint32_t)sim_rep[vi][k];
                    if (slot_vec_push(&log_pos[smi], vi, (uint16_t)k, &log_slot_idx[vi][k]) != 0) {
                        stage_a_ok = 0;
                        break;
                    }
                }
                if (!stage_a_ok)
                    break;
            }

            uint32_t max_iter = total_pos;
            for (uint32_t iter = 0; stage_a_ok && iter < max_iter; iter++) {
                if (stop_over_cap && (plan_log + inflight_bal) > max_plan)
                    break;
                int found = 0;
                uint32_t best_vi = 0, best_slot = 0, best_src = 0, best_dst = 0;
                int best_gap = 0;
                uint32_t best_src_h = 0, best_dst_h = UINT32_MAX;
                int best_rack_imp = 0;
                int best_rep0_score = -2;
                int64_t best_dpairs = INT64_MAX;

                /* Pass 1: HDD evacuation moves (hdd_evac == 1 always outranks hdd_evac == 0). */
                if (in->mutant != PLACE_MUT_LOG_HDD && n_fast_dsts > 0) {
                    for (uint32_t smi = 0; smi < nm; smi++) {
                        if (fast_log[smi] || log_pos[smi].n == 0)
                            continue;
                        const struct bal_slot *items = log_pos[smi].items;
                        uint32_t nitems = log_pos[smi].n;
                        for (uint32_t si = 0; si < nitems; si++) {
                            uint32_t vi = items[si].vi;
                            uint32_t k = items[si].slot;
                            uint32_t sn = sim_nrep[vi];
                            if (n_fast_elig < sn)
                                continue;
                            const struct meta_volume *v = &sm->volumes[vi];
                            uint64_t vbytes = vol_bytes[vi];
                            int32_t rs = rack_id[smi];
                            uint32_t c_src = 0;
                            if (in->mutant != PLACE_MUT_RACK_IGNORED && rep_all_racks[vi]) {
                                for (uint32_t j = 0; j < sn; j++)
                                    if (rack_id[sim_rep[vi][j]] == rs)
                                        c_src++;
                            }
                            for (uint32_t di = 0; di < n_fast_dsts; di++) {
                                uint32_t dmi = fast_dsts[di];
                                if (dmi == smi)
                                    continue;
                                int gap = (int)log_holds[smi] - (int)log_holds[dmi];
                                if (found && (gap < best_gap ||
                                              (gap == best_gap &&
                                               (log_holds[smi] < best_src_h ||
                                                (log_holds[smi] == best_src_h && log_holds[dmi] > best_dst_h)))))
                                    continue;
                                int dup = 0;
                                for (uint32_t j = 0; j < sn; j++)
                                    if (sim_rep[vi][j] == (int32_t)dmi) {
                                        dup = 1;
                                        break;
                                    }
                                if (dup)
                                    continue;
                                if (vbytes > 0 && !place_member_log_ok(in, &sm->members[dmi], vbytes, NULL))
                                    continue;
                                if (bal_bad(in, v, sm->members[dmi].id))
                                    continue;
                                int rack_imp = 0;
                                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                                    int32_t rd = rack_id[dmi];
                                    if (rep_surv[vi] && rd < 0)
                                        continue;
                                    if (rep_all_racks[vi] && rd >= 0 && rd != rs) {
                                        uint32_t c_dst = 0;
                                        for (uint32_t j = 0; j < sn; j++)
                                            if (rack_id[sim_rep[vi][j]] == rd)
                                                c_dst++;
                                        if (c_dst + 1 > rep_rack_max[vi])
                                            continue;
                                        if (c_src == rep_rack_max[vi] && rep_rack_max_cnt[vi] == 1 &&
                                            c_dst + 1 < rep_rack_max[vi])
                                            rack_imp = 1;
                                    }
                                }
                                int rep0_score = 0;
                                if (k == 0) {
                                    if (rep0_holds[smi] >= rep0_holds[dmi] + 2)
                                        rep0_score = 1;
                                    else if (rep0_holds[smi] <= rep0_holds[dmi])
                                        rep0_score = -1;
                                }
                                int64_t dpairs = 0;
                                for (uint32_t j = 0; j < sn; j++) {
                                    if (j == k)
                                        continue;
                                    uint32_t omi = (uint32_t)sim_rep[vi][j];
                                    dpairs += (int64_t)log_pairs[(size_t)dmi * nm + omi] -
                                              (int64_t)log_pairs[(size_t)smi * nm + omi];
                                }
                                int better = 0;
                                if (!found) {
                                    better = 1;
                                } else if (gap != best_gap) {
                                    better = gap > best_gap;
                                } else if (log_holds[smi] != best_src_h) {
                                    better = log_holds[smi] > best_src_h;
                                } else if (log_holds[dmi] != best_dst_h) {
                                    better = log_holds[dmi] < best_dst_h;
                                } else if (rack_imp != best_rack_imp) {
                                    better = rack_imp > best_rack_imp;
                                } else if (rep0_score != best_rep0_score) {
                                    better = rep0_score > best_rep0_score;
                                } else if (dpairs != best_dpairs) {
                                    better = dpairs < best_dpairs;
                                } else if (v->number != sm->volumes[best_vi].number) {
                                    better = v->number < sm->volumes[best_vi].number;
                                } else if (sm->members[dmi].id != sm->members[best_dst].id) {
                                    better = sm->members[dmi].id < sm->members[best_dst].id;
                                } else if (sm->members[smi].id != sm->members[best_src].id) {
                                    better = sm->members[smi].id > sm->members[best_src].id;
                                }
                                if (better) {
                                    found = 1;
                                    best_vi = vi;
                                    best_slot = k;
                                    best_src = smi;
                                    best_dst = dmi;
                                    best_gap = gap;
                                    best_src_h = log_holds[smi];
                                    best_dst_h = log_holds[dmi];
                                    best_rack_imp = rack_imp;
                                    best_rep0_score = rep0_score;
                                    best_dpairs = dpairs;
                                }
                            }
                        }
                    }
                }

                /* Pass 2: Standard gap >= 2 moves (ordered by src holds DESC and dst holds ASC for exact pruning). */
                if (!found) {
                    uint32_t nsrc = 0, ndst = 0;
                    for (uint32_t i = 0; i < nm; i++) {
                        if (log_pos[i].n > 0)
                            src_ord[nsrc++] = i;
                        if (elig_log[i])
                            dst_ord[ndst++] = i;
                    }
                    if (nsrc == 0 || ndst == 0)
                        break;
                    sort_mi_desc_by(src_ord, nsrc, log_holds);
                    sort_mi_asc_by(dst_ord, ndst, log_holds);
                    uint32_t min_dst_h = log_holds[dst_ord[0]];
                    if ((int)log_holds[src_ord[0]] - (int)min_dst_h < 2)
                        break;

                    for (uint32_t si_idx = 0; si_idx < nsrc; si_idx++) {
                        uint32_t smi = src_ord[si_idx];
                        int max_gap = (int)log_holds[smi] - (int)min_dst_h;
                        if (max_gap < 2)
                            break;
                        if (found && (max_gap < best_gap || (max_gap == best_gap && log_holds[smi] < best_src_h)))
                            break;

                        const struct bal_slot *items = log_pos[smi].items;
                        uint32_t nitems = log_pos[smi].n;
                        int32_t rs = rack_id[smi];

                        for (uint32_t di_idx = 0; di_idx < ndst; di_idx++) {
                            uint32_t dmi = dst_ord[di_idx];
                            int gap = (int)log_holds[smi] - (int)log_holds[dmi];
                            if (gap < 2)
                                break;
                            if (found &&
                                (gap < best_gap ||
                                 (gap == best_gap &&
                                  (log_holds[smi] < best_src_h ||
                                   (log_holds[smi] == best_src_h && log_holds[dmi] > best_dst_h)))))
                                break;
                            if (dmi == smi)
                                continue;
                            if (in->mutant != PLACE_MUT_LOG_HDD && fast_log[smi] && !fast_log[dmi])
                                continue;

                            int32_t rd = rack_id[dmi];
                            for (uint32_t p_idx = 0; p_idx < nitems; p_idx++) {
                                uint32_t vi = items[p_idx].vi;
                                uint32_t k = items[p_idx].slot;
                                uint32_t sn = sim_nrep[vi];
                                const struct meta_volume *v = &sm->volumes[vi];

                                int dup = 0;
                                for (uint32_t j = 0; j < sn; j++)
                                    if (sim_rep[vi][j] == (int32_t)dmi) {
                                        dup = 1;
                                        break;
                                    }
                                if (dup)
                                    continue;
                                uint64_t vbytes = vol_bytes[vi];
                                if (vbytes > 0 && !place_member_log_ok(in, &sm->members[dmi], vbytes, NULL))
                                    continue;
                                if (bal_bad(in, v, sm->members[dmi].id))
                                    continue;

                                int rack_imp = 0;
                                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                                    if (rep_surv[vi] && rd < 0)
                                        continue;
                                    if (rep_all_racks[vi] && rd >= 0 && rd != rs) {
                                        uint32_t c_src = 0, c_dst = 0;
                                        for (uint32_t j = 0; j < sn; j++) {
                                            int32_t rj = rack_id[sim_rep[vi][j]];
                                            if (rj == rs)
                                                c_src++;
                                            else if (rj == rd)
                                                c_dst++;
                                        }
                                        if (c_dst + 1 > rep_rack_max[vi])
                                            continue;
                                        if (c_src == rep_rack_max[vi] && rep_rack_max_cnt[vi] == 1 &&
                                            c_dst + 1 < rep_rack_max[vi])
                                            rack_imp = 1;
                                    }
                                }

                                int rep0_score = 0;
                                if (k == 0) {
                                    if (rep0_holds[smi] >= rep0_holds[dmi] + 2)
                                        rep0_score = 1;
                                    else if (rep0_holds[smi] <= rep0_holds[dmi])
                                        rep0_score = -1;
                                }

                                int64_t dpairs = 0;
                                for (uint32_t j = 0; j < sn; j++) {
                                    if (j == k)
                                        continue;
                                    uint32_t omi = (uint32_t)sim_rep[vi][j];
                                    dpairs += (int64_t)log_pairs[(size_t)dmi * nm + omi] -
                                              (int64_t)log_pairs[(size_t)smi * nm + omi];
                                }

                                int better = 0;
                                if (!found) {
                                    better = 1;
                                } else if (gap != best_gap) {
                                    better = gap > best_gap;
                                } else if (log_holds[smi] != best_src_h) {
                                    better = log_holds[smi] > best_src_h;
                                } else if (log_holds[dmi] != best_dst_h) {
                                    better = log_holds[dmi] < best_dst_h;
                                } else if (rack_imp != best_rack_imp) {
                                    better = rack_imp > best_rack_imp;
                                } else if (rep0_score != best_rep0_score) {
                                    better = rep0_score > best_rep0_score;
                                } else if (dpairs != best_dpairs) {
                                    better = dpairs < best_dpairs;
                                } else if (v->number != sm->volumes[best_vi].number) {
                                    better = v->number < sm->volumes[best_vi].number;
                                } else if (sm->members[dmi].id != sm->members[best_dst].id) {
                                    better = sm->members[dmi].id < sm->members[best_dst].id;
                                } else if (sm->members[smi].id != sm->members[best_src].id) {
                                    better = sm->members[smi].id > sm->members[best_src].id;
                                }
                                if (better) {
                                    found = 1;
                                    best_vi = vi;
                                    best_slot = k;
                                    best_src = smi;
                                    best_dst = dmi;
                                    best_gap = gap;
                                    best_src_h = log_holds[smi];
                                    best_dst_h = log_holds[dmi];
                                    best_rack_imp = rack_imp;
                                    best_rep0_score = rep0_score;
                                    best_dpairs = dpairs;
                                }
                            }
                        }
                    }
                }

                if (!found)
                    break;

                /* Record planned move and update virtual log state. */
                const struct meta_volume *bv = &sm->volumes[best_vi];
                struct bal_move mv = {
                    .kind = PLACE_PROP_REPLICA_ADD,
                    .vol_idx = best_vi,
                    .volume = bv->number,
                    .pos = best_slot,
                    .src_mi = best_src,
                    .dst_mi = best_dst,
                    .src_node = sm->members[best_src].id,
                    .dst_node = sm->members[best_dst].id,
                    .epoch = bv->epoch,
                };
                if (plan_push(&plan, &nplan, &cap_plan, &mv) != 0) {
                    stage_a_ok = 0;
                    break;
                }
                plan_log++;

                uint32_t sn = sim_nrep[best_vi];
                for (uint32_t j = 0; j < sn; j++) {
                    if (j == best_slot)
                        continue;
                    uint32_t omi = (uint32_t)sim_rep[best_vi][j];
                    if (log_pairs[(size_t)best_src * nm + omi] > 0)
                        log_pairs[(size_t)best_src * nm + omi]--;
                    if (log_pairs[(size_t)omi * nm + best_src] > 0)
                        log_pairs[(size_t)omi * nm + best_src]--;
                    log_pairs[(size_t)best_dst * nm + omi]++;
                    log_pairs[(size_t)omi * nm + best_dst]++;
                }
                sim_rep[best_vi][best_slot] = (int32_t)best_dst;
                log_holds[best_src]--;
                log_holds[best_dst]++;
                if (best_slot == 0) {
                    rep0_holds[best_src]--;
                    rep0_holds[best_dst]++;
                }

                /* O(1) swap-remove (best_vi, best_slot) from log_pos[best_src], append to log_pos[best_dst]. */
                uint32_t rem_idx = log_slot_idx[best_vi][best_slot];
                struct bal_slot_vec *sv = &log_pos[best_src];
                sv->n--;
                if (rem_idx < sv->n) {
                    struct bal_slot moved = sv->items[sv->n];
                    sv->items[rem_idx] = moved;
                    log_slot_idx[moved.vi][moved.slot] = rem_idx;
                }
                if (slot_vec_push(&log_pos[best_dst], best_vi, (uint16_t)best_slot,
                                  &log_slot_idx[best_vi][best_slot]) != 0) {
                    stage_a_ok = 0;
                    break;
                }

                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                    compute_rack_stats(rack_id, sim_rep[best_vi], sn, &rep_all_racks[best_vi], &rep_rack_max[best_vi],
                                       &rep_rack_max_cnt[best_vi]);
                    rep_surv[best_vi] =
                        (uint8_t)(orig_stripe_surv[best_vi] && vol_log_surv_mi(bv, rack_id, sim_rep[best_vi], sn));
                }
            }
        }

        if (log_pos) {
            for (uint32_t i = 0; i < nm; i++)
                free(log_pos[i].items);
            free(log_pos);
        }
        free(log_slot_idx);
        free(rep_all_racks);
        free(rep_rack_max);
        free(rep_rack_max_cnt);
        free(rep_surv);
        free(orig_stripe_surv);
        free(src_ord);
        free(dst_ord);
        free(fast_dsts);
        if (!stage_a_ok)
            goto cleanup;
    }

    /* 7. Stage B: Greedy pass over EC stripe positions (§6.2, E9, E51, R13). */
    uint32_t plan_stripe = 0;
    if (n_stripe_elig >= 2) {
        int cls_all_cap[META_DISK_CLASS_LAST + 1];
        for (int c = 0; c <= META_DISK_CLASS_LAST; c++)
            cls_all_cap[c] = 1;
        for (uint32_t i = 0; i < nm; i++) {
            if (!elig_stripe[i])
                continue;
            uint8_t c = chunk_cls[i];
            if (c <= META_DISK_CLASS_LAST && chunk_cap[i] == 0)
                cls_all_cap[c] = 0;
        }

        size_t bit_words = ((size_t)nm + 63u) / 64u;
        int use_rack_cnt = (nracks > 0 && (size_t)nv * nracks <= (4u << 20));
        int use_vps = ((size_t)nv * nm <= (8u << 20));
        struct bal_slot_vec *st_pos = calloc(nm, sizeof *st_pos);
        uint32_t (*st_slot_idx)[META_STRIPE_MAX] = calloc(nv, sizeof *st_slot_idx);
        struct bal_slot_vec *all_st_pos = use_vps ? calloc(nm, sizeof *all_st_pos) : NULL;
        uint32_t (*all_st_idx)[META_STRIPE_MAX] = use_vps ? calloc(nv, sizeof *all_st_idx) : NULL;
        uint32_t *vol_pair_sum = use_vps ? calloc((size_t)nv * nm, sizeof *vol_pair_sum) : NULL;
        uint64_t *st_has = calloc((size_t)nv * bit_words, sizeof *st_has);
        uint8_t *st_rack_cnt = use_rack_cnt ? calloc((size_t)nv * nracks, sizeof *st_rack_cnt) : NULL;
        uint8_t *st_all_racks = calloc(nv, sizeof *st_all_racks);
        uint32_t *st_rack_max = calloc(nv, sizeof *st_rack_max);
        uint32_t *st_rack_max_cnt = calloc(nv, sizeof *st_rack_max_cnt);
        uint8_t *st_surv = calloc(nv, sizeof *st_surv);
        uint8_t *st_mixed_geom = calloc(nv, sizeof *st_mixed_geom);
        uint8_t *orig_log_surv = calloc(nv, sizeof *orig_log_surv);
        struct bal_pair_sc *pair_sc = calloc((size_t)nm * nm, sizeof *pair_sc);
        uint8_t *row_ok = calloc(nm, sizeof *row_ok);
        uint8_t *row_bb = calloc(nm, sizeof *row_bb);
        uint64_t *row_sc = calloc(nm, sizeof *row_sc);
        uint8_t *row_dirty = calloc(nm, sizeof *row_dirty);
        uint32_t *top_srcs = malloc((size_t)nm * sizeof *top_srcs);
        uint8_t *in_top_src = calloc(nm, sizeof *in_top_src);
        uint32_t *top_dst_off = malloc(((size_t)nm + 1u) * sizeof *top_dst_off);
        uint32_t *top_dst_pool = malloc((size_t)nm * nm * sizeof *top_dst_pool);
        uint32_t *union_dsts = malloc((size_t)nm * sizeof *union_dsts);
        uint8_t *in_union_dst = calloc(nm, sizeof *in_union_dst);
        uint32_t *row_max_pair = calloc(nm, sizeof *row_max_pair);
        struct bal_sorted_pair *sorted_pairs = NULL;
        int stage_b_ok = st_pos && st_slot_idx && (!use_vps || (all_st_pos && all_st_idx && vol_pair_sum)) && st_has &&
                         (!use_rack_cnt || st_rack_cnt) && st_all_racks && st_rack_max && st_rack_max_cnt && st_surv &&
                         st_mixed_geom && orig_log_surv && pair_sc && row_ok && row_bb && row_sc && row_dirty &&
                         top_srcs && in_top_src && top_dst_off && top_dst_pool && union_dsts && in_union_dst &&
                         row_max_pair;

        if (stage_b_ok) {
            for (uint32_t vi = 0; vi < nv; vi++) {
                const struct meta_volume *v = &sm->volumes[vi];
                if (v->kind != META_VOL_REPLICATED || v->redundancy != META_RED_EC || vol_sm[vi] <= 0)
                    continue;
                uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
                if (ns == 0)
                    continue;
                uint64_t *bits = &st_has[(size_t)vi * bit_words];
                uint8_t *rcnt = st_rack_cnt ? &st_rack_cnt[(size_t)vi * nracks] : NULL;
                uint32_t *vprow = vol_pair_sum ? &vol_pair_sum[(size_t)vi * nm] : NULL;
                for (uint32_t p = 0; p < ns; p++) {
                    uint32_t smi = (uint32_t)sim_stripe[vi][p];
                    bits[smi >> 6] |= (1ull << (smi & 63));
                    if (rcnt && rack_id[smi] >= 0)
                        rcnt[rack_id[smi]]++;
                    if (vprow) {
                        const uint32_t *prow = &stripe_pairs[(size_t)smi * nm];
                        for (uint32_t m = 0; m < nm; m++)
                            vprow[m] += prow[m];
                        if (slot_vec_push(&all_st_pos[smi], vi, (uint16_t)p, &all_st_idx[vi][p]) != 0) {
                            stage_b_ok = 0;
                            break;
                        }
                    }
                    if (v->stripe_pos[p].state == META_STRIPE_WHOLE) {
                        if (slot_vec_push(&st_pos[smi], vi, (uint16_t)p, &st_slot_idx[vi][p]) != 0) {
                            stage_b_ok = 0;
                            break;
                        }
                    }
                }
                if (!stage_b_ok)
                    break;
                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                    compute_rack_stats(rack_id, sim_stripe[vi], ns, &st_all_racks[vi], &st_rack_max[vi],
                                       &st_rack_max_cnt[vi]);
                    orig_log_surv[vi] = (uint8_t)vol_orig_log_surv(v, &sm_map, rack_id);
                    st_surv[vi] =
                        (uint8_t)(orig_log_surv[vi] && vol_stripe_geoms_surv_mi(v, rack_id, sim_stripe[vi], ns));
                    st_mixed_geom[vi] =
                        (uint8_t)(v->mixed_redundancy == META_RED_EC || (uint32_t)v->ec_k + (uint32_t)v->ec_m != ns);
                }
            }

            /* Initial nm x nm pair score matrix (depends only on (smi, dmi), never on volume). */
            if (stage_b_ok) {
                for (uint32_t s = 0; s < nm; s++) {
                    uint32_t mp = 0;
                    const uint32_t *prow = &stripe_pairs[(size_t)s * nm];
                    for (uint32_t d = 0; d < nm; d++) {
                        if (prow[d] > mp)
                            mp = prow[d];
                        pair_sc[(size_t)s * nm + d] =
                            eval_stripe_pair(in, s, d, elig_stripe, chunk_cls, chunk_cap, chunk_used, have_usage,
                                             stripe_holds, cls_all_cap, mark_ppm, st_pos[s].n);
                    }
                    row_max_pair[s] = mp;
                    recompute_row_max(s, nm, pair_sc, row_ok, row_bb, row_sc, row_dirty);
                }
            }

            uint32_t max_iter = total_pos;
            for (uint32_t iter = 0; stage_b_ok && iter < max_iter; iter++) {
                if (stop_over_cap && (plan_log + plan_stripe + inflight_bal) > max_plan)
                    break;

                for (uint32_t r = 0; r < nm; r++)
                    if (row_dirty[r])
                        recompute_row_max(r, nm, pair_sc, row_ok, row_bb, row_sc, row_dirty);

                int found = 0;
                uint32_t best_vi = 0, best_pos = 0, best_src = 0, best_dst = 0;
                int best_rack_imp = -1;
                int64_t best_dpairs = INT64_MAX;
                uint64_t best_est_bytes = 0;

                int has_lim = 0;
                uint8_t lim_bb = 0;
                uint64_t lim_sc = 0;
                int sorted_ready = 0;
                size_t n_sorted = 0, sorted_pos = 0;

                for (;;) {
                    /* Collect all (smi, dmi) pairs in the highest (by_bytes, score) tier strictly below (lim_bb, lim_sc).
                     * Tier 0 uses an O(nm) row-max scan; if tier 0 yields no valid move, sort all remaining valid pairs
                     * once per iteration (O(nm^2 log nm)) and slice tiers linearly instead of O(nm^4) matrix rescans. */
                    uint8_t top_bb = 0;
                    uint64_t top_sc = 0;
                    uint32_t n_top_srcs = 0, pool_n = 0, n_union_dsts = 0;

                    if (!has_lim) {
                        int have_top = 0;
                        for (uint32_t s = 0; s < nm; s++) {
                            if (!row_ok[s])
                                continue;
                            if (!have_top || pair_sc_gt(row_bb[s], row_sc[s], top_bb, top_sc)) {
                                have_top = 1;
                                top_bb = row_bb[s];
                                top_sc = row_sc[s];
                            }
                        }
                        if (!have_top)
                            break;
                        for (uint32_t s = 0; s < nm; s++) {
                            if (!row_ok[s] || row_bb[s] != top_bb || row_sc[s] != top_sc)
                                continue;
                            uint32_t off = pool_n;
                            const struct bal_pair_sc *row = &pair_sc[(size_t)s * nm];
                            for (uint32_t d = 0; d < nm; d++) {
                                if (row[d].ok && row[d].by_bytes == top_bb && row[d].score == top_sc) {
                                    top_dst_pool[pool_n++] = d;
                                    if (!in_union_dst[d]) {
                                        in_union_dst[d] = 1;
                                        union_dsts[n_union_dsts++] = d;
                                    }
                                }
                            }
                            if (pool_n > off) {
                                top_dst_off[n_top_srcs] = off;
                                top_srcs[n_top_srcs++] = s;
                                in_top_src[s] = 1;
                            }
                        }
                        top_dst_off[n_top_srcs] = pool_n;
                    } else {
                        if (!sorted_ready) {
                            if (!sorted_pairs)
                                sorted_pairs = malloc((size_t)nm * nm * sizeof *sorted_pairs);
                            if (sorted_pairs) {
                                n_sorted = 0;
                                for (uint32_t s = 0; s < nm; s++) {
                                    if (!row_ok[s])
                                        continue;
                                    const struct bal_pair_sc *row = &pair_sc[(size_t)s * nm];
                                    for (uint32_t d = 0; d < nm; d++) {
                                        if (!row[d].ok)
                                            continue;
                                        if (!pair_sc_gt(lim_bb, lim_sc, row[d].by_bytes, row[d].score))
                                            continue;
                                        sorted_pairs[n_sorted++] = (struct bal_sorted_pair){
                                            .score = row[d].score, .s = s, .d = d, .by_bytes = row[d].by_bytes};
                                    }
                                }
                                if (n_sorted > 1)
                                    qsort(sorted_pairs, n_sorted, sizeof *sorted_pairs, bal_sorted_pair_cmp);
                                sorted_pos = 0;
                                sorted_ready = 1;
                            }
                        }
                        if (sorted_ready) {
                            if (sorted_pos >= n_sorted)
                                break;
                            top_bb = sorted_pairs[sorted_pos].by_bytes;
                            top_sc = sorted_pairs[sorted_pos].score;
                            while (sorted_pos < n_sorted && sorted_pairs[sorted_pos].by_bytes == top_bb &&
                                   sorted_pairs[sorted_pos].score == top_sc) {
                                uint32_t s = sorted_pairs[sorted_pos].s;
                                uint32_t off = pool_n;
                                while (sorted_pos < n_sorted && sorted_pairs[sorted_pos].by_bytes == top_bb &&
                                       sorted_pairs[sorted_pos].score == top_sc && sorted_pairs[sorted_pos].s == s) {
                                    uint32_t d = sorted_pairs[sorted_pos++].d;
                                    top_dst_pool[pool_n++] = d;
                                    if (!in_union_dst[d]) {
                                        in_union_dst[d] = 1;
                                        union_dsts[n_union_dsts++] = d;
                                    }
                                }
                                top_dst_off[n_top_srcs] = off;
                                top_srcs[n_top_srcs++] = s;
                                in_top_src[s] = 1;
                            }
                            top_dst_off[n_top_srcs] = pool_n;
                        } else {
                            /* OOM fallback: scan matrix for next tier. */
                            int have_top = 0;
                            for (uint32_t s = 0; s < nm; s++) {
                                if (!row_ok[s])
                                    continue;
                                const struct bal_pair_sc *row = &pair_sc[(size_t)s * nm];
                                for (uint32_t d = 0; d < nm; d++) {
                                    if (!row[d].ok || !pair_sc_gt(lim_bb, lim_sc, row[d].by_bytes, row[d].score))
                                        continue;
                                    if (!have_top || pair_sc_gt(row[d].by_bytes, row[d].score, top_bb, top_sc)) {
                                        have_top = 1;
                                        top_bb = row[d].by_bytes;
                                        top_sc = row[d].score;
                                    }
                                }
                            }
                            if (!have_top)
                                break;
                            for (uint32_t s = 0; s < nm; s++) {
                                if (!row_ok[s] || pair_sc_gt(top_bb, top_sc, row_bb[s], row_sc[s]))
                                    continue;
                                uint32_t off = pool_n;
                                const struct bal_pair_sc *row = &pair_sc[(size_t)s * nm];
                                for (uint32_t d = 0; d < nm; d++) {
                                    if (row[d].ok && row[d].by_bytes == top_bb && row[d].score == top_sc) {
                                        top_dst_pool[pool_n++] = d;
                                        if (!in_union_dst[d]) {
                                            in_union_dst[d] = 1;
                                            union_dsts[n_union_dsts++] = d;
                                        }
                                    }
                                }
                                if (pool_n > off) {
                                    top_dst_off[n_top_srcs] = off;
                                    top_srcs[n_top_srcs++] = s;
                                    in_top_src[s] = 1;
                                }
                            }
                            top_dst_off[n_top_srcs] = pool_n;
                        }
                    }

                    if (n_top_srcs <= nm / 4u + 1u) {
                        /* Member-indexed path: inspect only positions held by top_srcs. */
                        for (uint32_t si_i = 0; si_i < n_top_srcs; si_i++) {
                            uint32_t smi = top_srcs[si_i];
                            uint32_t doff = top_dst_off[si_i], dend = top_dst_off[si_i + 1];
                            const struct bal_slot *items = st_pos[smi].items;
                            uint32_t nitems = st_pos[smi].n;
                            int32_t rs = rack_id[smi];
                            const uint32_t *srow = &stripe_pairs[(size_t)smi * nm];
                            uint64_t est_b = have_usage[smi] ? (chunk_used[smi] / stripe_holds[smi]) : 0;

                            for (uint32_t idx = 0; idx < nitems; idx++) {
                                uint32_t vi = items[idx].vi;
                                uint32_t p = items[idx].slot;
                                const struct meta_volume *v = &sm->volumes[vi];
                                uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
                                const int32_t *sv = sim_stripe[vi];
                                const uint64_t *bits = &st_has[(size_t)vi * bit_words];
                                const uint8_t *rcnt = st_rack_cnt ? &st_rack_cnt[(size_t)vi * nracks] : NULL;

                                uint32_t c_src = 0;
                                int can_imp = 0;
                                if (in->mutant != PLACE_MUT_RACK_IGNORED && st_all_racks[vi]) {
                                    if (rcnt) {
                                        c_src = rcnt[rs];
                                    } else {
                                        for (uint32_t j = 0; j < ns; j++)
                                            if (rack_id[sv[j]] == rs)
                                                c_src++;
                                    }
                                    if (c_src == st_rack_max[vi] && st_rack_max_cnt[vi] == 1)
                                        can_imp = 1;
                                }
                                if (found && best_rack_imp > can_imp)
                                    continue;

                                int ssum_ready = 0;
                                int64_t ssum = 0;

                                for (uint32_t di = doff; di < dend; di++) {
                                    uint32_t dmi = top_dst_pool[di];
                                    if ((bits[dmi >> 6] & (1ull << (dmi & 63))) != 0)
                                        continue;

                                    int rack_imp = 0;
                                    if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                                        int32_t rd = rack_id[dmi];
                                        if (st_surv[vi] && rd < 0)
                                            continue;
                                        if (st_all_racks[vi] && rd >= 0 && rd != rs) {
                                            uint32_t c_dst = 0;
                                            if (rcnt) {
                                                c_dst = rcnt[rd];
                                            } else {
                                                for (uint32_t j = 0; j < ns; j++)
                                                    if (rack_id[sv[j]] == rd)
                                                        c_dst++;
                                            }
                                            if (c_dst + 1 > st_rack_max[vi])
                                                continue;
                                            if (can_imp && c_dst + 1 < st_rack_max[vi])
                                                rack_imp = 1;
                                        }
                                        if (st_surv[vi] && st_mixed_geom[vi]) {
                                            int32_t after[META_STRIPE_MAX];
                                            memcpy(after, sv, ns * sizeof(int32_t));
                                            after[p] = (int32_t)dmi;
                                            if (!vol_stripe_geoms_surv_mi(v, rack_id, after, ns))
                                                continue;
                                        }
                                    }
                                    if (found && rack_imp < best_rack_imp)
                                        continue;

                                    int64_t dpairs;
                                    if (vol_pair_sum) {
                                        const uint32_t *vprow = &vol_pair_sum[(size_t)vi * nm];
                                        dpairs = ((int64_t)vprow[dmi] - (int64_t)stripe_pairs[(size_t)dmi * nm + smi]) -
                                                 (int64_t)vprow[smi];
                                    } else {
                                        if (!ssum_ready) {
                                            int64_t s = 0;
                                            for (uint32_t j = 0; j < ns; j++)
                                                s += (int64_t)srow[sv[j]];
                                            ssum = s;
                                            ssum_ready = 1;
                                        }
                                        int64_t dsum = 0;
                                        if (stripe_holds[dmi] > 0) {
                                            const uint32_t *drow = &stripe_pairs[(size_t)dmi * nm];
                                            for (uint32_t j = 0; j < ns; j++)
                                                dsum += (int64_t)drow[sv[j]];
                                            dsum -= (int64_t)drow[smi];
                                        }
                                        dpairs = dsum - ssum;
                                    }

                                    int better = 0;
                                    if (!found) {
                                        better = 1;
                                    } else if (rack_imp != best_rack_imp) {
                                        better = rack_imp > best_rack_imp;
                                    } else if (dpairs != best_dpairs) {
                                        better = dpairs < best_dpairs;
                                    } else if (v->number != sm->volumes[best_vi].number) {
                                        better = v->number < sm->volumes[best_vi].number;
                                    } else if (p != best_pos) {
                                        better = p < best_pos;
                                    } else if (sm->members[dmi].id != sm->members[best_dst].id) {
                                        better = sm->members[dmi].id < sm->members[best_dst].id;
                                    } else if (sm->members[smi].id != sm->members[best_src].id) {
                                        better = sm->members[smi].id > sm->members[best_src].id;
                                    }
                                    if (better) {
                                        found = 1;
                                        best_vi = vi;
                                        best_pos = p;
                                        best_src = smi;
                                        best_dst = dmi;
                                        best_rack_imp = rack_imp;
                                        best_dpairs = dpairs;
                                        best_est_bytes = est_b;
                                    }
                                }
                            }
                        }
                    } else {
                        /* Volume-first path: share D(vi, dmi) across all matching slots p in volume vi. */
                        for (uint32_t vi = 0; vi < nv; vi++) {
                            const struct meta_volume *v = &sm->volumes[vi];
                            if (v->kind != META_VOL_REPLICATED || v->redundancy != META_RED_EC || vol_sm[vi] <= 0)
                                continue;
                            uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
                            if (ns == 0)
                                continue;
                            const int32_t *sv = sim_stripe[vi];
                            uint32_t mslots[META_STRIPE_MAX];
                            uint32_t mslot_smi[META_STRIPE_MAX];
                            int32_t mslot_rack[META_STRIPE_MAX];
                            uint32_t nms = 0;
                            for (uint32_t p = 0; p < ns; p++) {
                                uint32_t smi = (uint32_t)sv[p];
                                if (v->stripe_pos[p].state == META_STRIPE_WHOLE && in_top_src[smi]) {
                                    mslots[nms] = p;
                                    mslot_smi[nms] = smi;
                                    mslot_rack[nms] = rack_id[smi];
                                    nms++;
                                }
                            }
                            if (nms == 0)
                                continue;
                            const uint64_t *bits = &st_has[(size_t)vi * bit_words];
                            const uint8_t *rcnt = st_rack_cnt ? &st_rack_cnt[(size_t)vi * nracks] : NULL;
                            int s_ready[META_STRIPE_MAX] = {0};
                            int64_t s_val[META_STRIPE_MAX] = {0};
                            uint8_t s_can_imp[META_STRIPE_MAX] = {0};
                            int any_can_imp = 0;
                            if (in->mutant != PLACE_MUT_RACK_IGNORED && st_all_racks[vi] &&
                                st_rack_max_cnt[vi] == 1) {
                                for (uint32_t mi_i = 0; mi_i < nms; mi_i++) {
                                    int32_t rs = mslot_rack[mi_i];
                                    uint32_t c_src = 0;
                                    if (rcnt) {
                                        c_src = rcnt[rs];
                                    } else {
                                        for (uint32_t j = 0; j < ns; j++)
                                            if (rack_id[sv[j]] == rs)
                                                c_src++;
                                    }
                                    if (c_src == st_rack_max[vi]) {
                                        s_can_imp[mi_i] = 1;
                                        any_can_imp = 1;
                                    }
                                }
                            }
                            if (found && best_rack_imp > any_can_imp)
                                continue;

                            const uint32_t *vprow = vol_pair_sum ? &vol_pair_sum[(size_t)vi * nm] : NULL;
                            int64_t mslot_vps[META_STRIPE_MAX];
                            int64_t max_s_vps = 0;
                            if (vprow) {
                                for (uint32_t mi_i = 0; mi_i < nms; mi_i++) {
                                    int64_t vs = (int64_t)vprow[mslot_smi[mi_i]];
                                    mslot_vps[mi_i] = vs;
                                    if (vs > max_s_vps)
                                        max_s_vps = vs;
                                }
                            }

                            for (uint32_t udi = 0; udi < n_union_dsts; udi++) {
                                uint32_t dmi = union_dsts[udi];
                                if ((bits[dmi >> 6] & (1ull << (dmi & 63))) != 0)
                                    continue;
                                if (vprow && found && best_rack_imp == 0 && !any_can_imp) {
                                    int64_t lb = (int64_t)vprow[dmi] - (int64_t)row_max_pair[dmi] - max_s_vps;
                                    if (lb > best_dpairs)
                                        continue;
                                }
                                int32_t rd = rack_id[dmi];
                                if (in->mutant != PLACE_MUT_RACK_IGNORED && st_surv[vi] && rd < 0)
                                    continue;

                                uint32_t c_dst = 0;
                                int c_dst_valid = 0;
                                if (in->mutant != PLACE_MUT_RACK_IGNORED && st_all_racks[vi] && rd >= 0) {
                                    if (rcnt) {
                                        c_dst = rcnt[rd];
                                    } else {
                                        for (uint32_t j = 0; j < ns; j++)
                                            if (rack_id[sv[j]] == rd)
                                                c_dst++;
                                    }
                                    c_dst_valid = 1;
                                }
                                int must_same_rack = (c_dst_valid && c_dst + 1 > st_rack_max[vi]);

                                int dsum_ready = 0;
                                int64_t dsum_all = 0;
                                const uint32_t *drow = &stripe_pairs[(size_t)dmi * nm];
                                int64_t vd_vps = vprow ? (int64_t)vprow[dmi] : 0;

                                for (uint32_t mi_i = 0; mi_i < nms; mi_i++) {
                                    int32_t rs = mslot_rack[mi_i];
                                    if (must_same_rack && rd != rs)
                                        continue;
                                    uint32_t smi = mslot_smi[mi_i];
                                    const struct bal_pair_sc *ps = &pair_sc[(size_t)smi * nm + dmi];
                                    if (!ps->ok || ps->by_bytes != top_bb || ps->score != top_sc)
                                        continue;

                                    uint32_t p = mslots[mi_i];
                                    int rack_imp = 0;
                                    if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                                        if (c_dst_valid && rd != rs && s_can_imp[mi_i] && c_dst + 1 < st_rack_max[vi])
                                            rack_imp = 1;
                                        if (st_surv[vi] && st_mixed_geom[vi]) {
                                            int32_t after[META_STRIPE_MAX];
                                            memcpy(after, sv, ns * sizeof(int32_t));
                                            after[p] = (int32_t)dmi;
                                            if (!vol_stripe_geoms_surv_mi(v, rack_id, after, ns))
                                                continue;
                                        }
                                    }
                                    if (found && rack_imp < best_rack_imp)
                                        continue;

                                    int64_t dpairs;
                                    if (vprow) {
                                        dpairs = (vd_vps - (int64_t)drow[smi]) - mslot_vps[mi_i];
                                    } else {
                                        if (!dsum_ready) {
                                            if (stripe_holds[dmi] > 0) {
                                                int64_t ds = 0;
                                                for (uint32_t j = 0; j < ns; j++)
                                                    ds += (int64_t)drow[sv[j]];
                                                dsum_all = ds;
                                            }
                                            dsum_ready = 1;
                                        }
                                        if (!s_ready[mi_i]) {
                                            const uint32_t *srow = &stripe_pairs[(size_t)smi * nm];
                                            int64_t ss = 0;
                                            for (uint32_t j = 0; j < ns; j++)
                                                ss += (int64_t)srow[sv[j]];
                                            s_val[mi_i] = ss;
                                            s_ready[mi_i] = 1;
                                        }
                                        dpairs = (dsum_all - (int64_t)drow[smi]) - s_val[mi_i];
                                    }

                                    int better = 0;
                                    if (!found) {
                                        better = 1;
                                    } else if (rack_imp != best_rack_imp) {
                                        better = rack_imp > best_rack_imp;
                                    } else if (dpairs != best_dpairs) {
                                        better = dpairs < best_dpairs;
                                    } else if (v->number != sm->volumes[best_vi].number) {
                                        better = v->number < sm->volumes[best_vi].number;
                                    } else if (p != best_pos) {
                                        better = p < best_pos;
                                    } else if (sm->members[dmi].id != sm->members[best_dst].id) {
                                        better = sm->members[dmi].id < sm->members[best_dst].id;
                                    } else if (sm->members[smi].id != sm->members[best_src].id) {
                                        better = sm->members[smi].id > sm->members[best_src].id;
                                    }
                                    if (better) {
                                        found = 1;
                                        best_vi = vi;
                                        best_pos = p;
                                        best_src = smi;
                                        best_dst = dmi;
                                        best_rack_imp = rack_imp;
                                        best_dpairs = dpairs;
                                        best_est_bytes =
                                            have_usage[smi] ? (chunk_used[smi] / stripe_holds[smi]) : 0;
                                    }
                                }
                            }
                        }
                    }

                    for (uint32_t i = 0; i < n_top_srcs; i++)
                        in_top_src[top_srcs[i]] = 0;
                    for (uint32_t i = 0; i < n_union_dsts; i++)
                        in_union_dst[union_dsts[i]] = 0;

                    if (found)
                        break;
                    has_lim = 1;
                    lim_bb = top_bb;
                    lim_sc = top_sc;
                }

                if (!found)
                    break;

                const struct meta_volume *bv = &sm->volumes[best_vi];
                struct bal_move mv = {
                    .kind = PLACE_PROP_STRIPE_SET,
                    .vol_idx = best_vi,
                    .volume = bv->number,
                    .pos = best_pos,
                    .src_mi = best_src,
                    .dst_mi = best_dst,
                    .src_node = sm->members[best_src].id,
                    .dst_node = sm->members[best_dst].id,
                    .stripe_ver = bv->stripe_version,
                };
                if (plan_push(&plan, &nplan, &cap_plan, &mv) != 0) {
                    stage_b_ok = 0;
                    break;
                }
                plan_stripe++;

                uint32_t ns = bv->nstripe <= META_STRIPE_MAX ? bv->nstripe : META_STRIPE_MAX;
                uint32_t others[META_STRIPE_MAX];
                uint32_t nothers = 0;
                for (uint32_t j = 0; j < ns; j++) {
                    if (j == best_pos)
                        continue;
                    uint32_t omi = (uint32_t)sim_stripe[best_vi][j];
                    others[nothers++] = omi;
                    if (stripe_pairs[(size_t)best_src * nm + omi] > 0)
                        stripe_pairs[(size_t)best_src * nm + omi]--;
                    if (stripe_pairs[(size_t)omi * nm + best_src] > 0)
                        stripe_pairs[(size_t)omi * nm + best_src]--;
                    stripe_pairs[(size_t)best_dst * nm + omi]++;
                    stripe_pairs[(size_t)omi * nm + best_dst]++;
                    uint32_t nv_p = stripe_pairs[(size_t)best_dst * nm + omi];
                    if (nv_p > row_max_pair[best_dst])
                        row_max_pair[best_dst] = nv_p;
                    if (nv_p > row_max_pair[omi])
                        row_max_pair[omi] = nv_p;
                }
                {
                    uint32_t mp = 0;
                    const uint32_t *prow = &stripe_pairs[(size_t)best_src * nm];
                    for (uint32_t m = 0; m < nm; m++)
                        if (prow[m] > mp)
                            mp = prow[m];
                    row_max_pair[best_src] = mp;
                }
                sim_stripe[best_vi][best_pos] = (int32_t)best_dst;
                stripe_holds[best_src]--;
                stripe_holds[best_dst]++;
                if (best_est_bytes > 0) {
                    chunk_used[best_src] =
                        chunk_used[best_src] > best_est_bytes ? chunk_used[best_src] - best_est_bytes : 0;
                    chunk_used[best_dst] = sat_add_u64(chunk_used[best_dst], best_est_bytes);
                }

                /* Incrementally update vol_pair_sum for all affected volumes in O((k+m) * avg_holds). */
                if (vol_pair_sum) {
                    for (uint32_t oi = 0; oi < nothers; oi++) {
                        uint32_t omi = others[oi];
                        const struct bal_slot *alist = all_st_pos[omi].items;
                        uint32_t an = all_st_pos[omi].n;
                        for (uint32_t ai = 0; ai < an; ai++) {
                            uint32_t avi = alist[ai].vi;
                            if (avi == best_vi)
                                continue;
                            uint32_t *vprow = &vol_pair_sum[(size_t)avi * nm];
                            vprow[best_src]--;
                            vprow[best_dst]++;
                        }
                    }
                    {
                        const struct bal_slot *alist = all_st_pos[best_src].items;
                        uint32_t an = all_st_pos[best_src].n;
                        for (uint32_t ai = 0; ai < an; ai++) {
                            uint32_t avi = alist[ai].vi;
                            if (avi == best_vi)
                                continue;
                            uint32_t *vprow = &vol_pair_sum[(size_t)avi * nm];
                            for (uint32_t oi = 0; oi < nothers; oi++)
                                vprow[others[oi]]--;
                        }
                    }
                    {
                        const struct bal_slot *alist = all_st_pos[best_dst].items;
                        uint32_t an = all_st_pos[best_dst].n;
                        for (uint32_t ai = 0; ai < an; ai++) {
                            uint32_t avi = alist[ai].vi;
                            if (avi == best_vi)
                                continue;
                            uint32_t *vprow = &vol_pair_sum[(size_t)avi * nm];
                            for (uint32_t oi = 0; oi < nothers; oi++)
                                vprow[others[oi]]++;
                        }
                    }
                    uint32_t *brow = &vol_pair_sum[(size_t)best_vi * nm];
                    memset(brow, 0, (size_t)nm * sizeof *brow);
                    for (uint32_t j = 0; j < ns; j++) {
                        const uint32_t *prow = &stripe_pairs[(size_t)sim_stripe[best_vi][j] * nm];
                        for (uint32_t m = 0; m < nm; m++)
                            brow[m] += prow[m];
                    }
                    uint32_t arem = all_st_idx[best_vi][best_pos];
                    struct bal_slot_vec *asv = &all_st_pos[best_src];
                    asv->n--;
                    if (arem < asv->n) {
                        struct bal_slot moved = asv->items[asv->n];
                        asv->items[arem] = moved;
                        all_st_idx[moved.vi][moved.slot] = arem;
                    }
                    if (slot_vec_push(&all_st_pos[best_dst], best_vi, (uint16_t)best_pos,
                                      &all_st_idx[best_vi][best_pos]) != 0) {
                        stage_b_ok = 0;
                        break;
                    }
                }

                /* Update per-volume bitset, rack counts, rack stats, and per-member position list in O(ns). */
                uint64_t *bits = &st_has[(size_t)best_vi * bit_words];
                bits[best_src >> 6] &= ~(1ull << (best_src & 63));
                bits[best_dst >> 6] |= (1ull << (best_dst & 63));
                if (st_rack_cnt) {
                    uint8_t *rcnt = &st_rack_cnt[(size_t)best_vi * nracks];
                    if (rack_id[best_src] >= 0)
                        rcnt[rack_id[best_src]]--;
                    if (rack_id[best_dst] >= 0)
                        rcnt[rack_id[best_dst]]++;
                }
                if (in->mutant != PLACE_MUT_RACK_IGNORED) {
                    compute_rack_stats(rack_id, sim_stripe[best_vi], ns, &st_all_racks[best_vi], &st_rack_max[best_vi],
                                       &st_rack_max_cnt[best_vi]);
                    st_surv[best_vi] = (uint8_t)(orig_log_surv[best_vi] &&
                                                 vol_stripe_geoms_surv_mi(bv, rack_id, sim_stripe[best_vi], ns));
                }

                uint32_t rem_idx = st_slot_idx[best_vi][best_pos];
                struct bal_slot_vec *sv = &st_pos[best_src];
                sv->n--;
                if (rem_idx < sv->n) {
                    struct bal_slot moved = sv->items[sv->n];
                    sv->items[rem_idx] = moved;
                    st_slot_idx[moved.vi][moved.slot] = rem_idx;
                }
                if (slot_vec_push(&st_pos[best_dst], best_vi, (uint16_t)best_pos,
                                  &st_slot_idx[best_vi][best_pos]) != 0) {
                    stage_b_ok = 0;
                    break;
                }

                /* Incrementally update only the 2 rows and 2 columns affected by (best_src, best_dst). */
                uint32_t changed[2] = {best_src, best_dst};
                for (int ci = 0; ci < 2; ci++) {
                    uint32_t r = changed[ci];
                    for (uint32_t d = 0; d < nm; d++) {
                        pair_sc[(size_t)r * nm + d] =
                            eval_stripe_pair(in, r, d, elig_stripe, chunk_cls, chunk_cap, chunk_used, have_usage,
                                             stripe_holds, cls_all_cap, mark_ppm, st_pos[r].n);
                    }
                    recompute_row_max(r, nm, pair_sc, row_ok, row_bb, row_sc, row_dirty);
                }
                for (uint32_t s = 0; s < nm; s++) {
                    if (s == best_src || s == best_dst)
                        continue;
                    for (int ci = 0; ci < 2; ci++) {
                        uint32_t d = changed[ci];
                        struct bal_pair_sc old_p = pair_sc[(size_t)s * nm + d];
                        struct bal_pair_sc new_p =
                            eval_stripe_pair(in, s, d, elig_stripe, chunk_cls, chunk_cap, chunk_used, have_usage,
                                             stripe_holds, cls_all_cap, mark_ppm, st_pos[s].n);
                        pair_sc[(size_t)s * nm + d] = new_p;
                        if (row_dirty[s])
                            continue;
                        if (new_p.ok && (!row_ok[s] || pair_sc_gt(new_p.by_bytes, new_p.score, row_bb[s], row_sc[s]))) {
                            row_ok[s] = 1;
                            row_bb[s] = new_p.by_bytes;
                            row_sc[s] = new_p.score;
                        } else if (old_p.ok && row_ok[s] && old_p.by_bytes == row_bb[s] && old_p.score == row_sc[s] &&
                                   (!new_p.ok || pair_sc_gt(old_p.by_bytes, old_p.score, new_p.by_bytes, new_p.score))) {
                            row_dirty[s] = 1;
                        }
                    }
                }
            }
        }

        if (all_st_pos) {
            for (uint32_t i = 0; i < nm; i++)
                free(all_st_pos[i].items);
            free(all_st_pos);
        }
        free(all_st_idx);
        free(vol_pair_sum);
        if (st_pos) {
            for (uint32_t i = 0; i < nm; i++)
                free(st_pos[i].items);
            free(st_pos);
        }
        free(st_slot_idx);
        free(st_has);
        free(st_rack_cnt);
        free(st_all_racks);
        free(st_rack_max);
        free(st_rack_max_cnt);
        free(st_surv);
        free(st_mixed_geom);
        free(orig_log_surv);
        free(pair_sc);
        free(row_ok);
        free(row_bb);
        free(row_sc);
        free(row_dirty);
        free(top_srcs);
        free(in_top_src);
        free(top_dst_off);
        free(top_dst_pool);
        free(union_dsts);
        free(in_union_dst);
        free(row_max_pair);
        free(sorted_pairs);
        if (!stage_b_ok)
            goto cleanup;
    }

    /* 8. Stage C: Greedy leader balance (§3.2 rule 2, via R4 planned transfer) when leader_balance_s == 0. */
    if (sm->set.leader_balance_s == 0) {
        struct bal_slot_vec *lead_vols = calloc(nm, sizeof *lead_vols);
        uint32_t *lead_vol_idx = calloc(nv, sizeof *lead_vol_idx);
        uint32_t *lead_ord = malloc((size_t)nm * sizeof *lead_ord);
        int stage_c_ok = lead_vols && lead_vol_idx && lead_ord;

        if (stage_c_ok) {
            for (uint32_t vi = 0; vi < nv; vi++) {
                const struct meta_volume *v = &sm->volumes[vi];
                if (v->kind != META_VOL_REPLICATED || !v->leader || vol_busy_log[vi] || vol_leader_mi[vi] < 0)
                    continue;
                if (slot_vec_push(&lead_vols[vol_leader_mi[vi]], vi, 0, &lead_vol_idx[vi]) != 0) {
                    stage_c_ok = 0;
                    break;
                }
            }
            for (uint32_t iter = 0; stage_c_ok && iter < nv; iter++) {
                uint32_t nsrc = 0;
                uint32_t min_l = UINT32_MAX;
                for (uint32_t i = 0; i < nm; i++) {
                    if (lead_vols[i].n > 0)
                        lead_ord[nsrc++] = i;
                    if (placeable[i] && leads[i] < min_l)
                        min_l = leads[i];
                }
                if (nsrc == 0 || min_l == UINT32_MAX)
                    break;
                sort_mi_desc_by(lead_ord, nsrc, leads);
                if ((int)leads[lead_ord[0]] - (int)min_l < 2)
                    break;

                int found = 0;
                uint32_t best_vi = 0, best_src = 0, best_dst = 0;
                int best_gap = 0, best_pref = 0;
                uint32_t best_src_l = 0, best_dst_l = UINT32_MAX;

                for (uint32_t si = 0; si < nsrc; si++) {
                    uint32_t lmi = lead_ord[si];
                    int max_gap = (int)leads[lmi] - (int)min_l;
                    if (max_gap < 2)
                        break;
                    if (found && (max_gap < best_gap || (max_gap == best_gap && leads[lmi] < best_src_l)))
                        break;
                    const struct bal_slot *items = lead_vols[lmi].items;
                    uint32_t nitems = lead_vols[lmi].n;
                    for (uint32_t ii = 0; ii < nitems; ii++) {
                        uint32_t vi = items[ii].vi;
                        const struct meta_volume *v = &sm->volumes[vi];
                        for (uint32_t j = 0; j < v->nisr && j < META_REPLICAS_MAX; j++) {
                            uint32_t u = v->isr[j];
                            if (u == v->leader)
                                continue;
                            int32_t umi = vol_isr_mi[vi][j];
                            if (umi < 0 || !placeable[umi])
                                continue;
                            int gap = (int)leads[lmi] - (int)leads[umi];
                            if (gap < 2)
                                continue;
                            int pref = (v->nrep > 0 && v->rep[0].node == u) ? 1 : 0;
                            int better = 0;
                            if (!found) {
                                better = 1;
                            } else if (gap != best_gap) {
                                better = gap > best_gap;
                            } else if (leads[lmi] != best_src_l) {
                                better = leads[lmi] > best_src_l;
                            } else if (leads[umi] != best_dst_l) {
                                better = leads[umi] < best_dst_l;
                            } else if (pref != best_pref) {
                                better = pref > best_pref;
                            } else if (v->number != sm->volumes[best_vi].number) {
                                better = v->number < sm->volumes[best_vi].number;
                            } else {
                                better = u < sm->members[best_dst].id;
                            }
                            if (better) {
                                found = 1;
                                best_vi = vi;
                                best_src = lmi;
                                best_dst = (uint32_t)umi;
                                best_gap = gap;
                                best_src_l = leads[lmi];
                                best_dst_l = leads[umi];
                                best_pref = pref;
                            }
                        }
                    }
                }
                if (!found)
                    break;
                struct bal_xfer xf = {
                    .vol_idx = best_vi,
                    .volume = sm->volumes[best_vi].number,
                    .src_mi = best_src,
                    .dst_mi = best_dst,
                    .dst_node = sm->members[best_dst].id,
                };
                if (xfer_push(&xfers, &nxfers, &cap_xfers, &xf) != 0) {
                    stage_c_ok = 0;
                    break;
                }
                /* Remove best_vi from lead_vols[best_src] (at most one transfer per volume). */
                uint32_t rem_idx = lead_vol_idx[best_vi];
                struct bal_slot_vec *lv = &lead_vols[best_src];
                lv->n--;
                if (rem_idx < lv->n) {
                    struct bal_slot moved = lv->items[lv->n];
                    lv->items[rem_idx] = moved;
                    lead_vol_idx[moved.vi] = rem_idx;
                }
                leads[best_src]--;
                leads[best_dst]++;
            }
        }
        if (lead_vols) {
            for (uint32_t i = 0; i < nm; i++)
                free(lead_vols[i].items);
            free(lead_vols);
        }
        free(lead_vol_idx);
        free(lead_ord);
        if (!stage_c_ok)
            goto cleanup;
    }

    /* 9. Check 25% automatic plan cap and fill summary. */
    uint32_t total_data_moves = plan_log + plan_stripe;
    int over_cap = (total_data_moves + inflight_bal) > max_plan;
    if (sum) {
        sum->total_pos = total_pos;
        sum->max_plan = max_plan;
        sum->max_conc = max_conc;
        sum->inflight_bal = inflight_bal;
        sum->log_moves = plan_log;
        sum->stripe_moves = plan_stripe;
        sum->leader_moves = nxfers;
        sum->rebuild_busy = 0;
        sum->over_cap = (uint8_t)(over_cap != 0);
    }
    if (!out)
        goto cleanup;

    if (total_data_moves > 0 && over_cap && !in->balance_apply && in->mutant != PLACE_MUT_BALANCE_UNBOUNDED) {
        double pct = total_pos ? (100.0 * (double)(total_data_moves + inflight_bal) / (double)total_pos) : 0.0;
        (void)place_out_log(out,
                            "balance: plan moves %" PRIu32 " of %" PRIu32
                            " positions (%.1f%% > 25%% automatic cap); stopped — run 'tsdb cluster balance --apply' to proceed",
                            total_data_moves + inflight_bal, total_pos, pct);
        goto cleanup;
    }

    /* 10. Emit proposals bounded by 5% per-group concurrent cap (both per-volume and cluster-wide) and server caps. */
    uint32_t rebuild_max = sm->set.rebuild_max ? sm->set.rebuild_max : 2;
    uint32_t stripe_cap = in->set.rebuild_concurrency
                              ? in->set.rebuild_concurrency
                              : (sm->set.rebuild_concurrency ? sm->set.rebuild_concurrency : 4);
    uint32_t emitted_data = 0;
    uint8_t *vol_emitted_log = calloc(nv, sizeof *vol_emitted_log);
    uint8_t *vol_emitted_stripe = calloc(nv, sizeof *vol_emitted_stripe);
    if (!vol_emitted_log || !vol_emitted_stripe) {
        free(vol_emitted_log);
        free(vol_emitted_stripe);
        goto cleanup;
    }

    for (uint32_t i = 0; i < nplan; i++) {
        if (emitted_data + inflight_bal >= max_conc)
            break;
        const struct bal_move *m = &plan[i];
        const struct meta_volume *v = &sm->volumes[m->vol_idx];
        uint32_t grp = (v->redundancy == META_RED_EC) ? v->nstripe : sim_nrep[m->vol_idx];
        uint32_t vol_cap = grp / 20;
        if (vol_cap < 1)
            vol_cap = 1;
        if (vol_inflight[m->vol_idx] >= vol_cap)
            continue;

        if (m->kind == PLACE_PROP_REPLICA_ADD) {
            if (vol_emitted_log[m->vol_idx] || vol_busy_log[m->vol_idx])
                continue;
            if (!meta_replica(v, m->src_node) || meta_replica(v, m->dst_node))
                continue;
            if (in->mutant != PLACE_MUT_RACK_IGNORED &&
                vol_orig_log_surv(v, &sm_map, rack_id) && vol_orig_stripe_surv(v, &sm_map, rack_id)) {
                int32_t after[META_REPLICAS_MAX];
                uint32_t nf = 0;
                for (uint32_t k = 0; k < v->nrep && k < META_REPLICAS_MAX; k++) {
                    if (v->rep[k].learner)
                        continue;
                    after[nf++] = (v->rep[k].node == m->src_node) ? (int32_t)m->dst_mi
                                                                  : bal_u32_map_get(&sm_map, v->rep[k].node);
                }
                if (!vol_log_surv_mi(v, rack_id, after, nf))
                    continue;
            }
            uint32_t sender = log_move_sender_fast(sm, &sm_map, heard_fresh, v);
            int32_t si = sender ? bal_u32_map_get(&sm_map, sender) : -1;
            if (si < 0 || log_send[si] >= rebuild_max || log_recv[m->dst_mi] >= rebuild_max)
                continue;
            struct place_prop prop = {
                .kind = PLACE_PROP_REPLICA_ADD,
                .volume = m->volume,
                .node = m->dst_node,
                .other_node = m->src_node,
                .epoch = m->epoch,
                .is_balance = 1,
                .margin = PACE_MARGIN_BALANCE,
            };
            if (place_out_push(out, &prop) != 0)
                break;
            vol_emitted_log[m->vol_idx] = 1;
            vol_inflight[m->vol_idx]++;
            log_send[si]++;
            log_recv[m->dst_mi]++;
            emitted_data++;
        } else {
            if (vol_emitted_stripe[m->vol_idx])
                continue;
            if (m->pos >= v->nstripe || v->stripe[m->pos] != m->src_node ||
                v->stripe_pos[m->pos].state != META_STRIPE_WHOLE)
                continue;
            int dup = 0;
            for (uint32_t k = 0; k < v->nstripe && k < META_STRIPE_MAX; k++)
                if (v->stripe[k] == m->dst_node)
                    dup = 1;
            if (dup || stripe_recv[m->dst_mi] >= stripe_cap)
                continue;
            if (in->mutant != PLACE_MUT_RACK_IGNORED &&
                vol_orig_log_surv(v, &sm_map, rack_id) && vol_orig_stripe_surv(v, &sm_map, rack_id)) {
                uint32_t ns = v->nstripe <= META_STRIPE_MAX ? v->nstripe : META_STRIPE_MAX;
                int32_t after[META_STRIPE_MAX];
                for (uint32_t k = 0; k < ns; k++)
                    after[k] = (k == m->pos) ? (int32_t)m->dst_mi : bal_u32_map_get(&sm_map, v->stripe[k]);
                if (!vol_stripe_geoms_surv_mi(v, rack_id, after, ns))
                    continue;
            }
            uint64_t real_est_b = (have_usage[m->src_mi] && real_stripe_holds[m->src_mi] > 0)
                                      ? (real_used_init[m->src_mi] / real_stripe_holds[m->src_mi])
                                      : 0;
            if (in->mutant != PLACE_MUT_PLACE_FULL && have_usage[m->dst_mi] && chunk_cap[m->dst_mi] > 0 &&
                real_est_b > 0) {
                uint64_t nu_d = (uint64_t)(((__uint128_t)sat_add_u64(real_used[m->dst_mi], real_est_b) * 1000000ull) /
                                           chunk_cap[m->dst_mi]);
                if (nu_d >= mark_ppm)
                    continue;
            }
            struct place_prop prop = {
                .kind = PLACE_PROP_STRIPE_SET,
                .volume = m->volume,
                .node = m->dst_node,
                .other_node = m->src_node,
                .pos = m->pos,
                .version = v->stripe_version,
                .reason = META_STRIPE_FILLING,
                .is_balance = 1,
                .margin = PACE_MARGIN_BALANCE,
            };
            if (place_out_push(out, &prop) != 0)
                break;
            vol_emitted_stripe[m->vol_idx] = 1;
            vol_inflight[m->vol_idx]++;
            stripe_recv[m->dst_mi]++;
            if (real_est_b > 0)
                real_used[m->dst_mi] = sat_add_u64(real_used[m->dst_mi], real_est_b);
            emitted_data++;
        }
    }

    /* Emit at most one planned leader transfer per tick (gentle cadence; never on a volume with a log move). */
    for (uint32_t i = 0; i < nxfers; i++) {
        const struct bal_xfer *x = &xfers[i];
        if (vol_emitted_log[x->vol_idx] || vol_busy_log[x->vol_idx])
            continue;
        struct place_prop prop = {
            .kind = PLACE_PROP_VOLUME_TRANSFER,
            .volume = x->volume,
            .node = x->dst_node,
            .is_balance = 1,
            .margin = PACE_MARGIN_BALANCE,
        };
        (void)place_out_push(out, &prop);
        break;
    }

    free(vol_emitted_stripe);
    free(vol_emitted_log);

cleanup:
    bal_u32_map_free(&vsize_map);
    bal_u32_map_free(&sm_map);
    free(pm_by_mi);
    free(rack_id);
    free(replace_old);
    free(heard_fresh);
    free(placeable);
    free(xfers);
    free(plan);
    free(vol_isr_mi);
    free(vol_leader_mi);
    free(sim_stripe);
    free(sim_rep);
    free(sim_nrep);
    free(vol_busy_stripe);
    free(vol_busy_log);
    free(vol_inflight);
    free(vol_bytes);
    free(vol_sm);
    free(vol_ym);
    free(stripe_pairs);
    free(log_pairs);
    free(stripe_recv);
    free(log_send);
    free(log_recv);
    free(real_stripe_holds);
    free(stripe_holds);
    free(leads);
    free(rep0_holds);
    free(log_holds);
    free(have_usage);
    free(real_used);
    free(real_used_init);
    free(chunk_used);
    free(chunk_cap);
    free(chunk_cls);
    free(elig_stripe);
    free(fast_log);
    free(elig_log);
}

void balance_plan(const struct place_in *in, struct place_out *out)
{
    if (!in || !out)
        return;
    balance_run(in, out, NULL);
}

void balance_plan_ex(const struct place_in *in, struct place_out *out, struct balance_summary *sum)
{
    if (!in)
        return;
    balance_run(in, out, sum);
}

void balance_plan_summary(const struct place_in *in, struct balance_summary *sum)
{
    if (!sum)
        return;
    balance_run(in, NULL, sum);
}
