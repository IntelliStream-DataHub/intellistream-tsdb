/* SPDX-License-Identifier: AGPL-3.0-only */
/* Cluster Jepsen lossy compression workload (--workload meta,lossy; docs/design-lossy.md §9):
 *
 * - Dedicated 3-replica cluster volume `lossy` holding 4 float32 UNIQUE_TS series:
 *     * `lossy.0`..`lossy.2`: created via SERIES_CREATE_LOSSY with STEP10(2) (0.01 step, ±0.005), toggled mid-run
 *       between STEP10(1) and STEP10(2) via TSDBC set_lossy with `from_ts = TSDB_LOSSY_TS_NOW`.
 *     * `lossy.3`: created plain (lossless), verifying exact raw bits survive replication.
 * - Keys move forward ahead of the cluster clocks (`base_ts + k * 1000`, `base_ts = wall_ms + 10000`) with dynamic
 *   per-series write logs so long weekly runs never hit a fixed key cap.
 * - Writer/reader threads follow leadership (`view_get` + `TSDB_ERR_MOVED` retries) and check live reads on-the-fly.
 * - End checks (after final heal and full ISR recovery):
 *     1. Leader final read + LOSSY history: exact grid, tag match, STEP10(2) bound (kills `gennocheck`), zero lost
 *        acknowledged writes, lossless series retains exact raw bits.
 *     2. Offline `replicas_equal` across all 3 replica directories (`cvol_rows` + `memcmp` on raw float32 bytes),
 *        which catches any replica re-quantization divergence (`replicaquant`). */
#ifndef TSDB_JEPSEN_CLUSTER_LOSSY_H
#define TSDB_JEPSEN_CLUSTER_LOSSY_H

#define CL_NSERIES 4
#define CL_NREPS 3
#define CL_NWRITERS 4
#define CL_INIT_KEYS 8192
#define CL_MAX_TAG 40000

static inline uint32_t cl_f32_bits(float f)
{
    uint32_t u;
    memcpy(&u, &f, 4);
    return u;
}

static inline float cl_raw(uint32_t tag) { return (float)((double)tag * 0.1 + 0.023); }
static inline float cl_grid1(uint32_t tag) { return (float)((double)tag / 10.0); }
static inline float cl_grid2(uint32_t tag) { return (float)((double)(tag * 10u + 2u) / 100.0); }

static inline int cl_decode(float v, uint32_t *out_tag)
{
    if (!isfinite(v))
        return -1;
    int64_t k = llround((double)v * 10.0);
    if (k < 1 || k > CL_MAX_TAG)
        return -1;
    uint32_t tag = (uint32_t)k;
    uint32_t b = cl_f32_bits(v);
    if (out_tag)
        *out_tag = tag;
    if (b == cl_f32_bits(cl_grid1(tag)))
        return 1;
    if (b == cl_f32_bits(cl_grid2(tag)))
        return 2;
    if (b == cl_f32_bits(cl_raw(tag)))
        return 0;
    return -1;
}

struct cl_write_rec {
    int64_t ts;
    uint32_t tag;
    uint8_t state; /* 0 = unused, 1 = in-flight/indeterminate, 2 = ok, 3 = failed */
};

static uint32_t cl_vol_number;
static int cl_nodes[CL_NREPS];
static char cl_dirs[CL_NREPS][PATH_MAX + 32];
static _Atomic int cl_leader = -1;
static tsdb_sid cl_sids[CL_NSERIES];
static int64_t cl_base_ts;
static _Atomic int cl_run;
static _Atomic uint32_t cl_next_k[CL_NSERIES];
static _Atomic uint32_t cl_tag_seq[CL_NSERIES];
static struct cl_write_rec *cl_recs[CL_NSERIES];
static size_t cl_rec_cap[CL_NSERIES];
static pthread_mutex_t cl_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic uint64_t cl_ok_writes, cl_info_writes, cl_fail_writes, cl_ok_reads;
static _Atomic uint64_t cl_ok_finer, cl_ok_coarser, cl_live_viol;
static pthread_t cl_changer_th, cl_writer_th[CL_NWRITERS];

static int64_t cl_wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + (int64_t)ts.tv_nsec / 1000000;
}

static bool cl_ensure_rec_locked(int s, uint32_t k)
{
    size_t need = (size_t)k + 1;
    if (need <= cl_rec_cap[s])
        return true;
    size_t ncap = cl_rec_cap[s] ? cl_rec_cap[s] : CL_INIT_KEYS;
    while (ncap < need) {
        if (ncap > SIZE_MAX / 2 / sizeof(struct cl_write_rec))
            return false;
        ncap *= 2;
    }
    struct cl_write_rec *np = realloc(cl_recs[s], ncap * sizeof *np);
    if (!np)
        return false;
    memset(np + cl_rec_cap[s], 0, (ncap - cl_rec_cap[s]) * sizeof *np);
    cl_recs[s] = np;
    cl_rec_cap[s] = ncap;
    return true;
}

static int cl_leader_refresh(void)
{
    uint64_t best_ep = 0;
    int best_lead = -1;
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        struct view v;
        if (pid <= 0 || node_paused(i) || view_get(i, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (strcmp(mv->name, "lossy") || !mv->leader)
                continue;
            if (best_lead >= 0 && mv->epoch <= best_ep)
                continue;
            for (int j = 0; j < nn; j++) {
                if (atomic_load(&nodes[j].id) == mv->leader) {
                    best_ep = mv->epoch;
                    best_lead = j;
                }
            }
        }
        view_free(&v);
    }
    if (best_lead >= 0) {
        atomic_store(&cl_leader, best_lead);
        return best_lead;
    }
    return atomic_load(&cl_leader);
}

static int cl_isr_mask(void)
{
    int mask = -1;
    uint64_t ver = 0;
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        struct view v;
        if (pid <= 0 || node_paused(i) || view_get(i, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (mv->number != cl_vol_number || (mask >= 0 && mv->isr_version <= ver))
                continue;
            ver = mv->isr_version;
            mask = 0;
            for (int r = 0; r < CL_NREPS; r++)
                for (uint32_t j = 0; j < mv->nisr; j++)
                    if (mv->isr[j] == atomic_load(&nodes[cl_nodes[r]].id))
                        mask |= 1 << r;
        }
        view_free(&v);
    }
    return mask < 0 ? 0 : mask;
}

static void cl_bump_k_past(int s, int64_t ts)
{
    if (ts < cl_base_ts)
        return;
    int64_t diff = (ts - cl_base_ts) / 1000 + 2;
    if (diff <= 0 || diff >= (int64_t)UINT32_MAX)
        return;
    uint32_t want = (uint32_t)diff;
    uint32_t cur = atomic_load(&cl_next_k[s]);
    while (cur < want && !atomic_compare_exchange_weak(&cl_next_k[s], &cur, want))
        ;
}

static void cl_setup(void)
{
    if (nn < CL_NREPS)
        die(2, "jepsen-cluster: workload lossy needs at least %d nodes (got %d)", CL_NREPS, nn);
    uint8_t req[META_NAME_MAX + 8];
    size_t rl = cluster_volume_add_encode("lossy", CL_NREPS, req);
    int rc = admin_real(0, CLUSTER_OP_VOLUME_ADD, req, rl, 1, 15000);
    if (rc != 0)
        die(1, "volume add lossy: %s", cluster_strerror(rc));
    int lead = -1;
    for (int64_t t0 = now_ms(); lead < 0; usleep(200000)) {
        struct view v;
        if (now_ms() - t0 > 60000)
            die(1, "lossy: volume was not opened on %d replicas with a leader within 60 s", CL_NREPS);
        if (view_get(0, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (strcmp(mv->name, "lossy") || mv->nrep != CL_NREPS || !mv->leader)
                continue;
            int ok = 1, l = -1;
            for (int r = 0; r < CL_NREPS; r++) {
                cl_nodes[r] = -1;
                for (int i = 0; i < nn; i++)
                    if (atomic_load(&nodes[i].id) == mv->rep[r].node)
                        cl_nodes[r] = i;
                ok &= cl_nodes[r] >= 0 && mv->rep[r].open_gen >= 1;
                if (cl_nodes[r] >= 0 && mv->rep[r].node == mv->leader)
                    l = cl_nodes[r];
            }
            if (ok && l >= 0) {
                cl_vol_number = mv->number;
                lead = l;
            }
        }
        view_free(&v);
    }
    atomic_store(&cl_leader, lead);
    for (int r = 0; r < CL_NREPS; r++)
        node_vol_dir(cl_nodes[r], cl_vol_number, cl_dirs[r], sizeof cl_dirs[r]);

    cl_base_ts = cl_wall_ms() + 10000;
    pthread_mutex_lock(&cl_mu);
    for (int s = 0; s < CL_NSERIES; s++) {
        free(cl_recs[s]);
        cl_recs[s] = calloc(CL_INIT_KEYS, sizeof(struct cl_write_rec));
        cl_rec_cap[s] = cl_recs[s] ? CL_INIT_KEYS : 0;
        atomic_store(&cl_next_k[s], 0);
        atomic_store(&cl_tag_seq[s], 0);
    }
    pthread_mutex_unlock(&cl_mu);
    atomic_store(&cl_ok_writes, 0);
    atomic_store(&cl_info_writes, 0);
    atomic_store(&cl_fail_writes, 0);
    atomic_store(&cl_ok_reads, 0);
    atomic_store(&cl_ok_finer, 0);
    atomic_store(&cl_ok_coarser, 0);
    atomic_store(&cl_live_viol, 0);

    tsdb_lossy init_cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    for (int s = 0; s < CL_NSERIES; s++) {
        char name[32];
        snprintf(name, sizeof name, "lossy.%d", s);
        for (int64_t t1 = now_ms();; usleep(100000)) {
            tsdbc *c = NULL;
            tsdb_sid sid = 0;
            int node = atomic_load(&cl_leader);
            rc = connect_node(node, 1, &c);
            if (rc == 0) {
                if (s < CL_NSERIES - 1)
                    rc = tsdbc_series_create_lossy(c, name, TSDB_FLOAT32, "lossy", TSDB_SERIES_UNIQUE_TS, &init_cfg,
                                                   &sid);
                else
                    rc = tsdbc_series_create_ex(c, name, TSDB_FLOAT32, "lossy", TSDB_SERIES_UNIQUE_TS, &sid);
            }
            if (c)
                tsdbc_close(c);
            if (rc == 0) {
                cl_sids[s] = sid;
                break;
            }
            if ((rc != TSDB_ERR_UNAVAILABLE && rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_MOVED) || now_ms() - t1 > 30000)
                die(2, "lossy setup: cannot create %s on node %d: %s", name, node, tsdbc_strerror(rc));
            cl_leader_refresh();
        }
    }
}

static void *cl_changer(void *arg)
{
    (void)arg;
    tsdbc *c = NULL;
    int cur_node = -1;
    int cur_exp[CL_NSERIES] = {2, 2, 2, 0};
    int64_t last_eff[CL_NSERIES] = {TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL};
    bool full[CL_NSERIES] = {false, false, false, true};
    useconds_t pace_us = seconds > 15 ? (useconds_t)((double)seconds * 1e6 / 150.0) : 100000;
    uint32_t round = 0;
    while (atomic_load(&cl_run)) {
        int node = atomic_load(&cl_leader);
        if (!c || cur_node != node) {
            if (c) {
                tsdbc_close(c);
                c = NULL;
            }
            if (connect_node(node, 1, &c) != 0) {
                cl_leader_refresh();
                usleep(50000);
                continue;
            }
            cur_node = node;
        }
        int s = -1;
        for (int off = 0; off < CL_NSERIES - 1; off++) {
            int cand = (int)((round + (uint32_t)off) % (CL_NSERIES - 1));
            if (!full[cand]) {
                s = cand;
                break;
            }
        }
        if (s < 0) {
            usleep(100000);
            continue;
        }
        int next_exp = (cur_exp[s] == 2) ? 1 : 2;
        int64_t req_from = TSDB_LOSSY_TS_NOW;
        if (next_exp == 1) {
            int64_t frontier = cl_base_ts + ((int64_t)atomic_load(&cl_next_k[s]) + 1) * 1000;
            if (last_eff[s] != TSDB_LOSSY_TS_ALL && frontier <= last_eff[s])
                frontier = last_eff[s] + 1000;
            req_from = frontier;
        }
        tsdb_lossy cfg = {.mode = TSDB_LOSSY_STEP10, .exp = (int8_t)next_exp, .from_ts = req_from};
        int64_t eff = 0;
        int rc = tsdbc_series_set_lossy(c, cl_sids[s], &cfg, &eff);
        if (rc == 0) {
            cur_exp[s] = next_exp;
            last_eff[s] = eff;
            if (next_exp == 2) {
                atomic_fetch_add(&cl_ok_finer, 1);
                cl_bump_k_past(s, eff);
            } else {
                atomic_fetch_add(&cl_ok_coarser, 1);
            }
            round++;
            usleep(pace_us);
        } else if (rc == TSDB_ERR_INVALID) {
            tsdb_lossy tmp[TSDB_LOSSY_HISTORY_MAX];
            size_t nh = 0;
            if (tsdbc_series_lossy_history(c, cl_sids[s], tmp, TSDB_LOSSY_HISTORY_MAX, &nh) == 0) {
                if (nh >= TSDB_LOSSY_HISTORY_MAX) {
                    full[s] = true;
                    round++;
                } else if (nh > 0) {
                    last_eff[s] = tmp[nh - 1].from_ts;
                    cur_exp[s] = tmp[nh - 1].mode == TSDB_LOSSY_STEP10 ? tmp[nh - 1].exp : 2;
                    usleep(50000);
                } else {
                    usleep(50000);
                }
            } else {
                usleep(50000);
            }
        } else if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED) {
            cl_leader_refresh();
            usleep(30000);
        } else {
            tsdbc_close(c);
            c = NULL;
            cl_leader_refresh();
            usleep(30000);
        }
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

static void *cl_writer(void *arg)
{
    int id = (int)(intptr_t)arg;
    uint64_t rng = mix(seed * 0x9e3779b97f4a7c15ULL ^ (uint64_t)(id + 17) * 0xbf58476d1ce4e5b9ULL);
    tsdbc *c = NULL;
    int cur_node = -1;
    while (atomic_load(&cl_run)) {
        int node = atomic_load(&cl_leader);
        if (!c || cur_node != node) {
            if (c) {
                tsdbc_close(c);
                c = NULL;
            }
            if (connect_node(node, 1, &c) != 0) {
                cl_leader_refresh();
                usleep(30000);
                continue;
            }
            cur_node = node;
        }
        rng = mix(rng + 1);
        int s = (int)(rng % CL_NSERIES);
        if ((rng >> 8) % 100 < 75) {
            uint32_t k = atomic_fetch_add(&cl_next_k[s], 1);
            uint32_t seq = atomic_fetch_add(&cl_tag_seq[s], 1);
            uint32_t tag = (seq % CL_MAX_TAG) + 1;
            int64_t ts = cl_base_ts + (int64_t)k * 1000;
            float v = cl_raw(tag);
            pthread_mutex_lock(&cl_mu);
            bool have = cl_ensure_rec_locked(s, k);
            if (have) {
                cl_recs[s][k].ts = ts;
                cl_recs[s][k].tag = tag;
                cl_recs[s][k].state = 1;
            }
            pthread_mutex_unlock(&cl_mu);
            if (!have) {
                usleep(10000);
                continue;
            }
            int rc = tsdbc_insert_series(c, cl_sids[s], &ts, &v, 1);
            bool def_fail = rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED || rc == TSDB_ERR_INVALID ||
                            rc == TSDB_ERR_DROPPED || rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_DENIED;
            pthread_mutex_lock(&cl_mu);
            if (rc == 0)
                cl_recs[s][k].state = 2;
            else if (def_fail)
                cl_recs[s][k].state = 3;
            else
                cl_recs[s][k].state = 1;
            pthread_mutex_unlock(&cl_mu);
            if (rc == 0) {
                atomic_fetch_add(&cl_ok_writes, 1);
            } else if (!def_fail) {
                atomic_fetch_add(&cl_info_writes, 1);
                tsdbc_close(c);
                c = NULL;
                cl_leader_refresh();
            } else {
                atomic_fetch_add(&cl_fail_writes, 1);
                if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED)
                    cl_leader_refresh();
                usleep(5000);
            }
        } else {
            uint32_t hi_k = atomic_load(&cl_next_k[s]);
            if (hi_k == 0) {
                usleep(5000);
                continue;
            }
            uint32_t lo_k = hi_k > 64 ? hi_k - 64 : 0;
            tsdb_points p = {0};
            int rc = tsdbc_query_points(c, cl_sids[s], cl_base_ts + (int64_t)lo_k * 1000,
                                        cl_base_ts + (int64_t)hi_k * 1000 + 1, &p);
            if (rc == 0) {
                atomic_fetch_add(&cl_ok_reads, 1);
                for (size_t i = 0; i < p.n; i++) {
                    uint32_t tag = 0;
                    int st = cl_decode(p.values[i], &tag);
                    if (s < CL_NSERIES - 1) {
                        if (st != 1 && st != 2) {
                            if (atomic_fetch_add(&cl_live_viol, 1) < 10)
                                fprintf(stderr,
                                        "jepsen-cluster: FAIL: lossy live: series %d ts %" PRId64
                                        " off-grid/raw %.6f (bits 0x%08x, decoded %d)\n",
                                        s, p.ts[i], (double)p.values[i], cl_f32_bits(p.values[i]), st);
                        }
                    } else if (st != 0) {
                        if (atomic_fetch_add(&cl_live_viol, 1) < 10)
                            fprintf(stderr,
                                    "jepsen-cluster: FAIL: lossless live: series %d ts %" PRId64
                                    " rounded (val %.6f, decoded %d)\n",
                                    s, p.ts[i], (double)p.values[i], st);
                    }
                }
                free(p.ts);
                free(p.values);
            } else if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED) {
                cl_leader_refresh();
                usleep(5000);
            } else {
                tsdbc_close(c);
                c = NULL;
                cl_leader_refresh();
            }
        }
        usleep(2000);
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

static void cl_start(void)
{
    atomic_store(&cl_run, 1);
    pthread_create(&cl_changer_th, NULL, cl_changer, NULL);
    for (int i = 0; i < CL_NWRITERS; i++)
        pthread_create(&cl_writer_th[i], NULL, cl_writer, (void *)(intptr_t)i);
}

static int cl_hist_exp_at(const tsdb_lossy *hist, size_t nhist, int64_t ts)
{
    int exp = 0;
    for (size_t i = 0; i < nhist; i++) {
        if (hist[i].from_ts <= ts)
            exp = hist[i].mode == TSDB_LOSSY_STEP10 ? hist[i].exp : 0;
        else
            break;
    }
    return exp;
}

static void cl_free_recs(void)
{
    for (int s = 0; s < CL_NSERIES; s++) {
        free(cl_recs[s]);
        cl_recs[s] = NULL;
        cl_rec_cap[s] = 0;
    }
}

static int cl_stop_and_check(void)
{
    atomic_store(&cl_run, 0);
    pthread_join(cl_changer_th, NULL);
    for (int i = 0; i < CL_NWRITERS; i++)
        pthread_join(cl_writer_th[i], NULL);
    usleep(2000 * 1000);

    int full_mask = (1 << CL_NREPS) - 1;
    int64_t t0 = now_ms();
    int m = cl_isr_mask();
    while (m != full_mask && now_ms() - t0 < 90000) {
        usleep(200000);
        m = cl_isr_mask();
    }
    if (m != full_mask) {
        fprintf(stderr, "jepsen-cluster: FAIL: lossy ISR not whole 90 s after last heal (mask %d, want %d)\n", m,
                full_mask);
        cl_free_recs();
        return 1;
    }

    int bad = (int)atomic_load(&cl_live_viol);
    tsdbc *c = NULL;
    for (int64_t tw = now_ms(); !c; usleep(100000)) {
        if (now_ms() - tw > 30000) {
            fprintf(stderr, "jepsen-cluster: FAIL: lossy final read cannot connect to leader\n");
            cl_free_recs();
            return bad + 1;
        }
        int lead = cl_leader_refresh();
        if (connect_node(lead, 1, &c) != 0)
            c = NULL;
    }

    int grid_errs = 0, step_errs = 0, tag_errs = 0, lost_errs = 0;
    for (int s = 0; s < CL_NSERIES; s++) {
        tsdb_points p = {0};
        tsdb_lossy hist[TSDB_LOSSY_HISTORY_MAX];
        size_t nhist = 0;
        int rc = TSDB_ERR_IO;
        for (int64_t tw = now_ms(); now_ms() - tw < 30000; usleep(100000)) {
            if (!c) {
                int lead = cl_leader_refresh();
                if (connect_node(lead, 1, &c) != 0) {
                    c = NULL;
                    continue;
                }
            }
            free(p.ts);
            free(p.values);
            memset(&p, 0, sizeof p);
            rc = tsdbc_query_points(c, cl_sids[s], TSDB_TS_MIN, TSDB_TS_MAX, &p);
            if (rc == 0)
                rc = tsdbc_series_lossy_history(c, cl_sids[s], hist, TSDB_LOSSY_HISTORY_MAX, &nhist);
            if (rc == 0)
                break;
            tsdbc_close(c);
            c = NULL;
        }
        if (rc != 0) {
            fprintf(stderr, "jepsen-cluster: FAIL: lossy final read series %d after 30 s: %s\n", s,
                    tsdbc_strerror(rc));
            free(p.ts);
            free(p.values);
            bad++;
            continue;
        }
        size_t lim = cl_rec_cap[s];
        uint32_t nk = atomic_load(&cl_next_k[s]);
        if (nk < lim)
            lim = nk;
        uint8_t *seen = lim ? calloc(lim, 1) : NULL;
        if (lim && !seen) {
            free(p.ts);
            free(p.values);
            if (c)
                tsdbc_close(c);
            cl_free_recs();
            die(2, "jepsen-cluster: out of memory allocating lossy seen bitmap (%zu)", lim);
        }
        for (size_t i = 0; i < p.n; i++) {
            int64_t ts = p.ts[i];
            int64_t diff = ts - cl_base_ts;
            if (diff < 0 || diff % 1000 != 0 || (uint64_t)(diff / 1000) >= cl_rec_cap[s]) {
                if (tag_errs++ < 5)
                    fprintf(stderr, "jepsen-cluster: FAIL: lossy series %d stray timestamp %" PRId64 "\n", s, ts);
                bad++;
                continue;
            }
            size_t k = (size_t)(diff / 1000);
            if (seen && k < lim)
                seen[k] = 1;
            const struct cl_write_rec *wr = &cl_recs[s][k];
            uint32_t got_tag = 0;
            int got_step = cl_decode(p.values[i], &got_tag);
            if (s < CL_NSERIES - 1) {
                if (got_step != 1 && got_step != 2) {
                    if (grid_errs++ < 5)
                        fprintf(stderr,
                                "jepsen-cluster: FAIL: lossy series %d ts %" PRId64
                                " off-grid/raw %.6f (bits 0x%08x, decoded %d)\n",
                                s, ts, (double)p.values[i], cl_f32_bits(p.values[i]), got_step);
                    bad++;
                    continue;
                }
                if (wr->state == 0 || wr->state == 3 || wr->tag != got_tag) {
                    if (tag_errs++ < 5)
                        fprintf(stderr,
                                "jepsen-cluster: FAIL: lossy series %d k=%zu tag/state mismatch (got %u want %u, state %u)\n",
                                s, k, got_tag, wr->tag, wr->state);
                    bad++;
                }
                int doc_exp = cl_hist_exp_at(hist, nhist, ts);
                if (doc_exp == 2 && got_step != 2) {
                    if (step_errs++ < 5)
                        fprintf(stderr,
                                "jepsen-cluster: FAIL: lossy series %d ts %" PRId64
                                " documented STEP10(2) but stored STEP10(%d) (val %.6f)\n",
                                s, ts, got_step, (double)p.values[i]);
                    bad++;
                }
            } else {
                if (got_step != 0 || wr->state == 0 || wr->state == 3 || wr->tag != got_tag) {
                    if (grid_errs++ < 5)
                        fprintf(stderr,
                                "jepsen-cluster: FAIL: lossless series %d ts %" PRId64
                                " expected raw tag %u (state %u) got step=%d tag=%u\n",
                                s, ts, wr->tag, wr->state, got_step, got_tag);
                    bad++;
                }
            }
        }
        if (seen) {
            for (size_t k = 0; k < lim; k++) {
                if (cl_recs[s][k].state == 2 && !seen[k]) {
                    if (lost_errs++ < 5)
                        fprintf(stderr,
                                "jepsen-cluster: FAIL: lossy series %d lost acknowledged write k=%zu ts=%" PRId64
                                " tag=%u\n",
                                s, k, cl_recs[s][k].ts, cl_recs[s][k].tag);
                    bad++;
                }
            }
            free(seen);
        }
        free(p.ts);
        free(p.values);
    }
    if (c)
        tsdbc_close(c);

    cl_free_recs();

    uint64_t ok = atomic_load(&cl_ok_writes);
    uint64_t rok = atomic_load(&cl_ok_reads);
    uint64_t nf = atomic_load(&cl_ok_finer);
    uint64_t nc = atomic_load(&cl_ok_coarser);
    if (ok < 20 || rok < 1 || nf < 1 || nc < 1) {
        fprintf(stderr,
                "jepsen-cluster: FAIL: lossy coverage too low: %" PRIu64 " ok writes, %" PRIu64 " reads, %" PRIu64
                " finer / %" PRIu64 " coarser\n",
                ok, rok, nf, nc);
        bad++;
    }
    return bad;
}

static int cl_replicas_equal(void)
{
    const char *dirs[CL_NREPS];
    for (int r = 0; r < CL_NREPS; r++)
        dirs[r] = cl_dirs[r];
    int d = replicas_equal(dirs, CL_NREPS, 1);
    if (d)
        fprintf(stderr, "jepsen-cluster: FAIL: %d difference(s) between the replicas of lossy\n", d);
    return d;
}

static void cl_summary(void)
{
    if (!want_lossy)
        return;
    printf("lossy: %" PRIu64 " writes acknowledged, %" PRIu64 " refused, %" PRIu64 " indeterminate, %" PRIu64
           " reads, set_lossy %" PRIu64 " finer / %" PRIu64 " coarser, live violations %" PRIu64 "\n",
           (uint64_t)atomic_load(&cl_ok_writes), (uint64_t)atomic_load(&cl_fail_writes),
           (uint64_t)atomic_load(&cl_info_writes), (uint64_t)atomic_load(&cl_ok_reads),
           (uint64_t)atomic_load(&cl_ok_finer), (uint64_t)atomic_load(&cl_ok_coarser),
           (uint64_t)atomic_load(&cl_live_viol));
}

#endif
