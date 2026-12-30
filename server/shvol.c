/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's shared NFS mode HA volume manager (docs/design-ha-modes.md §5.4–§6, N2–N7).
 */
#define _GNU_SOURCE
#include "shvol.h"
#include "../src/cvol.h"
#include "../src/feed.h"
#include "../src/internal.h"
#include "../src/shlock.h"
#include "tsdb_protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum shv_state {
    SHV_NONE      = 0,
    SHV_PROMOTING = 1,
    SHV_OWNER     = 2,
    SHV_FENCED    = 3,
    SHV_RELEASING = 4,
};

struct shvol_slot {
    uint32_t number;
    char name[META_NAME_MAX];
    uint8_t uuid[16];
    struct meta_storage st;
    uint32_t rec_leader;
    uint64_t rec_epoch;
    uint64_t rec_highest_seen;
    uint32_t rec_series_res;
    uint32_t rec_states_res;
    uint64_t rec_wm_gen;
    int64_t rec_dropped_before;
    struct shlock_pos rec_pos;
    uint8_t dom_state; /* enum meta_domain_state */
    uint32_t lease_s;
    uint8_t read_barrier;
    uint64_t applied;
    uint8_t copy_stale;

    int state; /* enum shv_state */
    uint64_t owned_epoch;
    bool self_claimed;     /* claimed at reserved E+1 (M18): needs VOLUME_SELF once group answers */
    uint64_t next_self_ns; /* periodic retry timer for CL_VMSG_SH_SELF (MUST-FIX 3) */
    bool diverged;
    bool have_mem_pos;
    struct shlock_pos mem_pos;
    uint32_t lock_refusals;
    uint64_t claim_poll_ctr;
    bool claim_written;
    uint64_t next_poll_ns;
    uint64_t next_hb_ns;
    struct shlock_grant *grant;
};

static struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
    int started;
    int stop;
    int stopped;
    int dirty;
    pthread_cond_t done_cv;
    union {
        atomic_int active;
        uint64_t active_word_;
    };
    union {
        atomic_int detached;
        uint64_t detached_word_;
    };
    int read_barrier_off;
    tsdb *t;
    char state_dir[4096];
    shvol_dom_health_fn dom_fn;
    uint32_t self;
    char self_addr[128];
    struct shvol_slot vols[CLUSTER_REPORT_VOLS];
    uint32_t nvols;
} S = {.mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER, .done_cv = PTHREAD_COND_INITIALIZER};

static uint64_t shv_now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static struct shvol_slot *shv_find_locked(uint32_t number)
{
    for (uint32_t i = 0; i < S.nvols; i++)
        if (S.vols[i].number == number)
            return &S.vols[i];
    return NULL;
}

struct shv_close_ctx {
    struct shlock_grant *g;
    bool clean;
};

static int shv_close_engine_cb(void *ctx, struct eng **old, struct eng **neu)
{
    struct shv_close_ctx *c = ctx;
    if (old && *old) {
        if (!c->clean) {
            /* L1(a)/F5/D7 abort rule: halt & fail-stop engine, join background threads, poison ALL engine fds
             * FIRST, then release <vol>/LOCK LAST inside eng_shlock_abandon()! eng_hands_off is true so
             * eng_close() skips flush, MANIFEST rewrite, and graveyard unlink. */
            eng_shlock_abandon(*old, c->g);
        }
        /* Keep db->shlock attached during eng_close() so a clean close keeps F1 WAL OFD locking, F4 ack-gate
         * verification, and SHLED_FLUSHED ledger recording; c->g stays alive until shv_close_volume_unlocked
         * finishes after tsdb_cvol_replace() returns. */
        eng_close(*old);
        *old = NULL;
    }
    if (neu)
        *neu = NULL;
    return 0;
}

static void shv_close_volume_unlocked(uint32_t number, struct shlock_grant *g, bool clean, uint32_t handoff_to)
{
    if (!clean && g) {
        /* Mark fenced immediately (blocking new reads/writes) WITHOUT releasing <vol>/LOCK until AFTER
         * tsdb_cvol_replace() drains clients, stops engine threads, and poisons all engine fds (L1(a), G1)! */
        atomic_store_explicit(&g->fenced, true, memory_order_release);
        atomic_fetch_add_explicit(&g->fence_gen, 1, memory_order_acq_rel);
    }
    if (S.t && tsdb_cvol_role(S.t, number) != CVOL_NONE) {
        struct eng *e = tsdb_cvol_ref(S.t, number);
        if (e) {
            if (clean) {
                (void)eng_flush(e);
            } else {
                atomic_store(&e->halted, true);
                eng_fail(e, "shared-mode volume fenced", EIO);
            }
            tsdb_cvol_unref(&e);
        }
        struct shv_close_ctx cctx = {.g = g, .clean = clean};
        (void)tsdb_cvol_replace(S.t, number, shv_close_engine_cb, &cctx, CVOL_NONE);
    }
    if (g) {
        if (clean)
            (void)shlock_release_clean(g, handoff_to);
        else
            shlock_abandon(g);
        shlock_put(g);
    }
}

static void shv_withdraw_claim(const struct shvol_slot *v)
{
    if (!v->claim_written || !v->st.path[0])
        return;
    struct shlock_claim_rec cr;
    memset(&cr, 0, sizeof cr);
    memcpy(cr.uuid, v->uuid, 16);
    cr.granted_epoch = v->rec_epoch;
    cr.node_id = S.self;
    cr.meta_index = v->applied;
    cr.poll_ctr = v->claim_poll_ctr + 1;
    cr.withdrawn = 1;
    (void)shlock_claim_write(v->st.path, &cr);
}

static void shv_send_vmsg(uint8_t kind, uint32_t vol, uint64_t epoch, uint64_t durable, uint64_t last_epoch,
                          uint64_t rid)
{
    struct cluster_vmsg m;
    memset(&m, 0, sizeof m);
    m.kind = kind;
    m.volume = vol;
    m.epoch = epoch;
    m.durable = durable;
    m.last_epoch = last_epoch;
    m.rid = rid;
    cluster_vol_msg(&m);
}

static void on_shared_watch(void *arg, uint32_t self, const struct cluster_shared_vol_rec *recs, uint32_t n)
{
    (void)arg;
    pthread_mutex_lock(&S.mu);
    S.self = self;
    atomic_store_explicit(&S.active, 1, memory_order_release);

    struct cluster_self cs;
    if (cluster_self(&cs) == 0 && cs.advertise[0])
        snprintf(S.self_addr, sizeof S.self_addr, "%s", cs.advertise);

    /* Mark existing volumes absent if removed from watch. */
    for (uint32_t i = 0; i < S.nvols; i++) {
        bool found = false;
        for (uint32_t j = 0; j < n; j++) {
            if (recs[j].number == S.vols[i].number) {
                found = true;
                break;
            }
        }
        if (!found) {
            S.vols[i].rec_leader = 0;
            S.vols[i].rec_epoch = 0;
        }
    }

    for (uint32_t j = 0; j < n; j++) {
        const struct cluster_shared_vol_rec *r = &recs[j];
        struct shvol_slot *v = shv_find_locked(r->number);
        if (!v) {
            if (S.nvols >= CLUSTER_REPORT_VOLS)
                continue;
            v = &S.vols[S.nvols++];
            memset(v, 0, sizeof *v);
            v->number = r->number;
            v->rec_dropped_before = INT64_MIN;
        }
        snprintf(v->name, sizeof v->name, "%s", r->name);
        memcpy(v->uuid, r->uuid, 16);
        v->st = r->st;
        v->rec_leader = r->leader;
        v->rec_epoch = r->epoch;
        v->rec_highest_seen = r->highest_seen;
        v->rec_series_res = r->series_reserved;
        v->rec_states_res = r->states_reserved;
        v->rec_wm_gen = r->wm_gen;
        v->rec_dropped_before = r->dropped_before;
        v->rec_pos.wal_seg = r->pos.wal_seg;
        v->rec_pos.wal_off = r->pos.wal_off;
        v->rec_pos.ledger_gen = r->pos.ledger_gen;
        v->rec_pos.ledger_off = r->pos.ledger_off;
        v->rec_pos.series_len = r->pos.series_len;
        v->rec_pos.states_len = r->pos.states_len;
        v->rec_pos.classes_len = r->pos.classes_len;
        v->rec_pos.retention_len = r->pos.retention_len;
        uint8_t prev_dom = v->dom_state;
        v->dom_state = r->dom_state;
        /* Only transition INTO ROLLED_BACK sets diverged; clearing diverged happens ONLY per-volume via
         * shvol_ack_divergence (CL_VMSG_SH_ACK_DIV) so acking one volume never clears another volume in D! */
        if (prev_dom != META_DOM_ROLLED_BACK && r->dom_state == META_DOM_ROLLED_BACK)
            v->diverged = true;
        v->lease_s = r->lease_s ? r->lease_s : 10;
        v->read_barrier = r->read_barrier;
        v->applied = r->applied;
        v->copy_stale = r->copy_stale;
        /* If VOLUME_SELF committed, clear self_claimed so normal ownership continues. */
        if (v->state == SHV_OWNER && v->self_claimed && r->leader == self && r->epoch == v->owned_epoch) {
            v->self_claimed = false;
            v->next_self_ns = 0;
        }
    }
    S.dirty = 1;
    pthread_cond_signal(&S.cv);
    pthread_mutex_unlock(&S.mu);
}

static void shv_try_claim_one(uint32_t idx, uint64_t now)
{
    /* Snapshot slot parameters under S.mu before doing storage I/O. */
    pthread_mutex_lock(&S.mu);
    if (idx >= S.nvols) {
        pthread_mutex_unlock(&S.mu);
        return;
    }
    struct shvol_slot snap = S.vols[idx];
    uint32_t self = S.self;
    char adv[128];
    snprintf(adv, sizeof adv, "%s", S.self_addr);
    pthread_mutex_unlock(&S.mu);

    /* Ensure declared in tsdb handle before opening. */
    if (S.t && snap.name[0])
        (void)tsdb_cvol_declare(S.t, snap.number, snap.name);

    /* Target epoch: either granted epoch (fresh copy) or reserved E+1 for M18 self-claim after FENCED/restart. */
    bool is_self_claim = (snap.state == SHV_FENCED) || (snap.copy_stale && snap.rec_leader == self);
    uint64_t target_epoch = is_self_claim ? snap.rec_epoch + 1 : snap.rec_epoch;
    if (target_epoch == 0 || target_epoch >= SHLOCK_EPOCH_LIMIT)
        return;

    /* Check domain health before polling storage (don't block if domain is DOWN). */
    if (S.dom_fn && snap.st.path[0]) {
        int dst = S.dom_fn(snap.st.path, NULL, 0);
        if (dst == CL_DOM_FAULT)
            return;
    }

    struct shlock_grant *g = NULL;
    int rc = shlock_try_acquire(snap.st.path, snap.uuid, &g);
    if ((rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_CORRUPT) && snap.rec_epoch == 1 && !is_self_claim) {
        /* Initial volume creation or standalone DB adoption (which has a 0-byte standalone LOCK): prepare
         * directory (META + FNO + LOCK) on this candidate's shvol_main worker thread (never on the Raft event
         * loop, so witness leaders work and NFS hangs never stall Raft). shlock_create refuses non-empty foreign LOCKs. */
        uint8_t cuuid[16] = {0};
        uint32_t cid_tmp = 0;
        if (cluster_self_id(cuuid, &cid_tmp)) {
            int prc = shlock_prepare_vol_dir(snap.st.path, snap.number, snap.uuid, cuuid);
            if (prc == 0)
                rc = shlock_try_acquire(snap.st.path, snap.uuid, &g);
            else
                rc = prc;
        }
    }
    if (rc == TSDB_ERR_LOCKED) {
        /* Lock held by old owner: after 2 refusals write CLAIM with advancing poll_ctr (M5, §5.5). */
        pthread_mutex_lock(&S.mu);
        struct shvol_slot *v = shv_find_locked(snap.number);
        if (v) {
            v->state = SHV_PROMOTING;
            v->lock_refusals++;
            v->next_poll_ns = now + 250000000ULL;
            if (v->lock_refusals >= 2 && !v->copy_stale) {
                v->claim_poll_ctr++;
                struct shlock_claim_rec cr;
                memset(&cr, 0, sizeof cr);
                memcpy(cr.uuid, v->uuid, 16);
                cr.granted_epoch = target_epoch;
                cr.node_id = self;
                cr.meta_index = v->applied;
                cr.poll_ctr = v->claim_poll_ctr;
                cr.withdrawn = 0;
                v->claim_written = true;
                pthread_mutex_unlock(&S.mu);
                (void)shlock_claim_write(snap.st.path, &cr);
                return;
            }
        }
        pthread_mutex_unlock(&S.mu);
        return;
    }
    if (rc != 0) {
        /* Local/storage error (missing mount, corrupt LOCK): report CLAIM_FAILED (M4, §5.4). */
        fprintf(stderr, "tsdbd: shared volume %u (%s): acquire failed: %s\n", snap.number, snap.st.path,
                tsdb_strerror(rc));
        cluster_set_claim_ok(0);
        shv_send_vmsg(CL_VMSG_SH_CLAIM_FAILED, snap.number, snap.rec_epoch, 0, 0, 1);
        pthread_mutex_lock(&S.mu);
        struct shvol_slot *v = shv_find_locked(snap.number);
        if (v)
            v->next_poll_ns = now + 1000000000ULL;
        pthread_mutex_unlock(&S.mu);
        return;
    }

    /* Check local volumes.cache (M4) and execute G2 claim under the held OFD lock. */
    uint64_t vcache_ep = 0;
    (void)shlock_vcache_get(S.state_dir, snap.number, &vcache_ep);
    uint64_t highest_seen = 0;
    bool diverged = false;
    const struct shlock_pos *exp = snap.have_mem_pos ? &snap.mem_pos : &snap.rec_pos;
    rc = shlock_claim(g, target_epoch, self, adv, vcache_ep, snap.rec_series_res, snap.rec_states_res, snap.rec_wm_gen,
                      snap.rec_dropped_before, exp, &highest_seen, &diverged);
    if (rc == SHLOCK_ERR_STALE_EPOCH && !is_self_claim && highest_seen == snap.rec_epoch &&
        snap.rec_leader == self && snap.rec_epoch + 1 < SHLOCK_EPOCH_LIMIT) {
        /* M18 owner restart while Raft quorum is up: we already claimed snap.rec_epoch before restarting,
         * so claim our reserved self-claim epoch (E + 1) and propose VOLUME_SELF instead of losing ownership! */
        is_self_claim = true;
        target_epoch = snap.rec_epoch + 1;
        highest_seen = 0;
        diverged = false;
        rc = shlock_claim(g, target_epoch, self, adv, vcache_ep, snap.rec_series_res, snap.rec_states_res,
                          snap.rec_wm_gen, snap.rec_dropped_before, exp, &highest_seen, &diverged);
    }
    if (rc == SHLOCK_ERR_STALE_EPOCH) {
        /* G2 refused: release lock and report CLAIM_REFUSED so leader grants above highest_seen. */
        fprintf(stderr,
                "tsdbd: shared volume %u: G2 refused epoch %" PRIu64 " (highest seen %" PRIu64 "); reporting CLAIM_REFUSED\n",
                snap.number, target_epoch, highest_seen);
        shlock_put(g);
        shv_send_vmsg(CL_VMSG_SH_CLAIM_REFUSED, snap.number, snap.rec_epoch, 0, highest_seen, 0);
        pthread_mutex_lock(&S.mu);
        struct shvol_slot *v = shv_find_locked(snap.number);
        if (v)
            v->next_poll_ns = now + 500000000ULL;
        pthread_mutex_unlock(&S.mu);
        return;
    }
    if (rc != 0) {
        shlock_abandon(g);
        shlock_put(g);
        cluster_set_claim_ok(0);
        shv_send_vmsg(CL_VMSG_SH_CLAIM_FAILED, snap.number, snap.rec_epoch, 0, 0, 2);
        pthread_mutex_lock(&S.mu);
        struct shvol_slot *v = shv_find_locked(snap.number);
        if (v)
            v->next_poll_ns = now + 1000000000ULL;
        pthread_mutex_unlock(&S.mu);
        return;
    }

    g->lease_ms = (snap.lease_s ? snap.lease_s : 10) * 1000u;

    /* Persist highest epoch in local volumes.cache (M4). */
    (void)shlock_vcache_raise(S.state_dir, snap.number, snap.uuid, target_epoch);

    /* Open engine at st.path with nfs-ha allowed and grant handed directly into eng_open_sched so
     * eng_shlock_attach() OFD-locks engine fds BEFORE any background flusher/walsync/merger threads start! */
    meta_nfsha_open_allow(true);
    meta_nfsha_open_grant(g);
    int orc = S.t ? tsdb_cvol_open(S.t, snap.number, snap.st.path, false, 0) : 0;
    meta_nfsha_open_allow(false);
    if (orc != 0) {
        fprintf(stderr, "tsdbd: shared volume %u (%s): engine open failed: %s\n", snap.number, snap.st.path,
                tsdb_strerror(orc));
        shlock_abandon(g);
        shlock_put(g);
        cluster_set_claim_ok(0);
        shv_send_vmsg(CL_VMSG_SH_CLAIM_FAILED, snap.number, snap.rec_epoch, 0, 0, 3);
        pthread_mutex_lock(&S.mu);
        struct shvol_slot *v = shv_find_locked(snap.number);
        if (v)
            v->next_poll_ns = now + 1000000000ULL;
        pthread_mutex_unlock(&S.mu);
        return;
    }

    /* Remove stale CLAIM file now that ownership succeeded (SHOULD-FIX 3). */
    if (snap.claim_written && snap.st.path[0]) {
        char cpath[4096];
        snprintf(cpath, sizeof cpath, "%s/CLAIM", snap.st.path);
        (void)unlink(cpath);
    }
    cluster_set_claim_ok(1);
    uint64_t hb_iv_ns = (uint64_t)(snap.lease_s ? snap.lease_s : 10) * 200000000ULL; /* lease/5 */
    if (hb_iv_ns < 200000000ULL)
        hb_iv_ns = 200000000ULL;
    if (hb_iv_ns > 2000000000ULL)
        hb_iv_ns = 2000000000ULL;

    pthread_mutex_lock(&S.mu);
    struct shvol_slot *v = shv_find_locked(snap.number);
    if (v && v->rec_leader == self && (v->rec_epoch == target_epoch || (is_self_claim && v->rec_epoch + 1 == target_epoch))) {
        v->grant = g;
        v->state = SHV_OWNER;
        v->owned_epoch = target_epoch;
        v->self_claimed = is_self_claim;
        v->next_self_ns = 0;
        if (diverged) {
            v->diverged = true;
            fprintf(stderr, "tsdbd: shared volume %u: DIVERGED (storage rollback detected on claim)\n", snap.number);
        }
        v->lock_refusals = 0;
        v->claim_written = false;
        v->next_hb_ns = now + hb_iv_ns;
        pthread_mutex_unlock(&S.mu);
        if (is_self_claim && !snap.copy_stale) {
            shv_send_vmsg(CL_VMSG_SH_SELF, snap.number, target_epoch, 0, 0, 0);
            pthread_mutex_lock(&S.mu);
            v = shv_find_locked(snap.number);
            if (v)
                v->next_self_ns = now + 500000000ULL;
            pthread_mutex_unlock(&S.mu);
        }
        cluster_beat_now();
        fprintf(stderr, "tsdbd: shared volume %u (%s): OWNER at epoch %" PRIu64 "%s\n", snap.number, snap.st.path,
                target_epoch, is_self_claim ? " (reserved self-claim)" : "");
        return;
    }
    /* Superseded while opening: release cleanly right away. */
    pthread_mutex_unlock(&S.mu);
    shv_close_volume_unlocked(snap.number, g, true, 0);
}

static void *shvol_main(void *arg)
{
    (void)arg;
    while (1) {
        pthread_mutex_lock(&S.mu);
        if (S.stop) {
            pthread_mutex_unlock(&S.mu);
            break;
        }
        if (!S.dirty) {
            struct timespec dl;
            clock_gettime(CLOCK_REALTIME, &dl);
            dl.tv_nsec += 100000000L; /* 100 ms tick */
            if (dl.tv_nsec >= 1000000000L) {
                dl.tv_sec += 1;
                dl.tv_nsec -= 1000000000L;
            }
            (void)pthread_cond_timedwait(&S.cv, &S.mu, &dl);
        }
        S.dirty = 0;
        if (S.stop) {
            pthread_mutex_unlock(&S.mu);
            break;
        }
        uint32_t nv = S.nvols;
        uint32_t self = S.self;
        pthread_mutex_unlock(&S.mu);

        uint64_t now = shv_now_ns();
        for (uint32_t i = 0; i < nv; i++) {
            pthread_mutex_lock(&S.mu);
            if (S.stop || i >= S.nvols) {
                pthread_mutex_unlock(&S.mu);
                break;
            }
            struct shvol_slot *v = &S.vols[i];
            int st = v->state;
            uint32_t num = v->number;
            uint32_t leader = v->rec_leader;
            uint64_t rec_ep = v->rec_epoch;
            uint64_t own_ep = v->owned_epoch;
            uint64_t next_poll = v->next_poll_ns;
            uint64_t next_hb = v->next_hb_ns;
            uint32_t lease_s = v->lease_s ? v->lease_s : 10;
            bool stale = v->copy_stale != 0;
            bool self_claimed = v->self_claimed;
            uint64_t next_self = v->next_self_ns;
            struct shlock_grant *g = v->grant;
            char path[META_PATH_MAX];
            snprintf(path, sizeof path, "%s", v->st.path);

            /* Case 1: We own the volume, but metadata deposed us (another leader or higher epoch). */
            bool deposed = (st == SHV_OWNER) && ((leader != self) || (rec_ep > own_ep));
            if (deposed) {
                v->state = SHV_RELEASING;
                v->grant = NULL;
                v->owned_epoch = 0;
                v->self_claimed = false;
                v->next_self_ns = 0;
                pthread_mutex_unlock(&S.mu);
                fprintf(stderr, "tsdbd: shared volume %u: deposed (new leader %u epoch %" PRIu64 "), releasing cleanly\n",
                        num, leader, rec_ep);
                shv_close_volume_unlocked(num, g, true, leader != self ? leader : 0);
                pthread_mutex_lock(&S.mu);
                v = shv_find_locked(num);
                if (v)
                    v->state = SHV_NONE;
                pthread_mutex_unlock(&S.mu);
                continue;
            }

            /* Case 2: We were polling/promoting, but superseded or copy went stale -> withdraw CLAIM. */
            if (st == SHV_PROMOTING && (leader != self || stale)) {
                struct shvol_slot snap = *v;
                v->state = SHV_NONE;
                v->lock_refusals = 0;
                v->claim_written = false;
                pthread_mutex_unlock(&S.mu);
                shv_withdraw_claim(&snap);
                continue;
            }

            /* Case 3: We own the volume -> check domain DOWN / engine failure (M17: FENCED, never resume) & recheck/hb. */
            if (st == SHV_OWNER && g) {
                bool dom_down = (S.dom_fn && path[0] && S.dom_fn(path, NULL, 0) == CL_DOM_FAULT);
                char ferr[8] = {0};
                bool eng_bad = S.t && tsdb_volume_failed(S.t, num, ferr, sizeof ferr) == TSDB_ERR_IO;
                bool is_fenced = dom_down || eng_bad || atomic_load_explicit(&g->fenced, memory_order_acquire);
                if (is_fenced) {
                    /* M17: capture exact in-memory positions before abandoning so self-claim detects rollbacks. */
                    shlock_get_pos(g, &v->mem_pos);
                    v->have_mem_pos = true;
                    v->state = SHV_FENCED;
                    v->grant = NULL;
                    v->owned_epoch = 0;
                    v->next_poll_ns = now + 250000000ULL;
                    pthread_mutex_unlock(&S.mu);
                    fprintf(stderr, "tsdbd: shared volume %u: FENCED (%s); abandoning for reserved-epoch cold reopen\n",
                            num, dom_down ? "storage domain DOWN" : eng_bad ? "engine I/O error" : "lock fenced");
                    shv_close_volume_unlocked(num, g, false, 0);
                    continue;
                }
                if (self_claimed && !stale && now >= next_self) {
                    /* Periodically retry CL_VMSG_SH_SELF until VOLUME_SELF commits (MUST-FIX 3). */
                    v->next_self_ns = now + 500000000ULL;
                    pthread_mutex_unlock(&S.mu);
                    shv_send_vmsg(CL_VMSG_SH_SELF, num, own_ep, 0, 0, 0);
                    continue;
                }
                if (now >= next_hb) {
                    uint64_t hb_iv_ns = (uint64_t)lease_s * 200000000ULL;
                    if (hb_iv_ns < 200000000ULL)
                        hb_iv_ns = 200000000ULL;
                    if (hb_iv_ns > 2000000000ULL)
                        hb_iv_ns = 2000000000ULL;
                    v->next_hb_ns = now + hb_iv_ns;
                    pthread_mutex_unlock(&S.mu);

                    /* Run RECHECK BEFORE heartbeat so a paused owner detects higher epoch / rollback
                     * on storage BEFORE writing a heartbeat slot (F4/F6). */
                    bool should_rel = false;
                    struct shlock_claim_rec cr;
                    int rrc = shlock_recheck(g, &should_rel, &cr);
                    if (rrc == 0 && !should_rel)
                        rrc = shlock_heartbeat(g);
                    if (rrc != 0) {
                        /* Fenced or rollback detected during recheck -> M17 FENCED. */
                        pthread_mutex_lock(&S.mu);
                        v = shv_find_locked(num);
                        if (v && v->grant == g) {
                            shlock_get_pos(g, &v->mem_pos);
                            v->have_mem_pos = true;
                            v->state = SHV_FENCED;
                            v->grant = NULL;
                            v->owned_epoch = 0;
                            v->next_poll_ns = now + 250000000ULL;
                            pthread_mutex_unlock(&S.mu);
                            shv_close_volume_unlocked(num, g, false, 0);
                        } else {
                            pthread_mutex_unlock(&S.mu);
                        }
                    } else if (should_rel) {
                        /* M5: actively polling higher-epoch claimant in CLAIM -> release cleanly! */
                        pthread_mutex_lock(&S.mu);
                        v = shv_find_locked(num);
                        if (v && v->grant == g) {
                            v->state = SHV_RELEASING;
                            v->grant = NULL;
                            v->owned_epoch = 0;
                            pthread_mutex_unlock(&S.mu);
                            fprintf(stderr,
                                    "tsdbd: shared volume %u: CLAIM file shows active claimant node %u at epoch %" PRIu64
                                    "; releasing cleanly\n",
                                    num, cr.node_id, cr.granted_epoch);
                            shv_close_volume_unlocked(num, g, true, cr.node_id);
                            pthread_mutex_lock(&S.mu);
                            v = shv_find_locked(num);
                            if (v)
                                v->state = SHV_NONE;
                            pthread_mutex_unlock(&S.mu);
                        } else {
                            pthread_mutex_unlock(&S.mu);
                        }
                    }
                    continue;
                }
                pthread_mutex_unlock(&S.mu);
                continue;
            }

            /* Case 4: We are named leader (or FENCED self-claiming our reserved epoch) and not yet OWNER -> poll! */
            bool want_claim = (leader == self && rec_ep > 0) &&
                              (st == SHV_NONE || st == SHV_PROMOTING || st == SHV_FENCED) &&
                              (now >= next_poll);
            pthread_mutex_unlock(&S.mu);
            if (want_claim)
                shv_try_claim_one(i, now);
        }
    }

    /* Shutdown: release volumes cleanly if their domain is UP; abandon immediately without NFS I/O if DOWN (MUST-FIX 2). */
    while (1) {
        uint32_t num = 0;
        struct shlock_grant *g = NULL;
        char path[META_PATH_MAX] = {0};
        pthread_mutex_lock(&S.mu);
        for (uint32_t i = 0; i < S.nvols; i++) {
            if (S.vols[i].grant) {
                num = S.vols[i].number;
                g = S.vols[i].grant;
                snprintf(path, sizeof path, "%s", S.vols[i].st.path);
                S.vols[i].grant = NULL;
                S.vols[i].state = SHV_NONE;
                S.vols[i].owned_epoch = 0;
                break;
            }
        }
        pthread_mutex_unlock(&S.mu);
        if (!g)
            break;
        bool dom_ok = !(S.dom_fn && path[0] && S.dom_fn(path, NULL, 0) != CL_DOM_OK);
        shv_close_volume_unlocked(num, g, dom_ok, 0);
    }
    pthread_mutex_lock(&S.mu);
    S.stopped = 1;
    pthread_cond_broadcast(&S.done_cv);
    pthread_mutex_unlock(&S.mu);
    return NULL;
}

int shvol_start(tsdb *t, const char *state_dir, int read_barrier_off, shvol_dom_health_fn dom_fn)
{
    pthread_mutex_lock(&S.mu);
    if (S.started) {
        pthread_mutex_unlock(&S.mu);
        return 0;
    }
    memset(&S.vols, 0, sizeof S.vols);
    S.nvols = 0;
    S.t = t;
    snprintf(S.state_dir, sizeof S.state_dir, "%s", state_dir ? state_dir : ".");
    S.read_barrier_off = read_barrier_off;
    S.dom_fn = dom_fn;
    S.stop = 0;
    S.stopped = 0;
    S.dirty = 0;
    atomic_store_explicit(&S.active, 0, memory_order_release);
    atomic_store_explicit(&S.detached, 0, memory_order_release);
    cluster_set_shared_watch(on_shared_watch, NULL);
    if (pthread_create(&S.th, NULL, shvol_main, NULL) != 0) {
        pthread_mutex_unlock(&S.mu);
        return -1;
    }
    S.started = 1;
    pthread_mutex_unlock(&S.mu);
    return 0;
}

void shvol_stop(void)
{
    pthread_mutex_lock(&S.mu);
    if (!S.started) {
        pthread_mutex_unlock(&S.mu);
        return;
    }
    S.stop = 1;
    pthread_cond_broadcast(&S.cv);
    /* Bound SIGTERM wait to 2 s in case shvol_main is stuck in an uninterruptible NFS syscall (MUST-FIX 2). */
    struct timespec dl;
    clock_gettime(CLOCK_REALTIME, &dl);
    dl.tv_sec += 2;
    while (!S.stopped) {
        if (pthread_cond_timedwait(&S.done_cv, &S.mu, &dl) == ETIMEDOUT)
            break;
    }
    int done = S.stopped;
    if (!done) {
        atomic_store_explicit(&S.detached, 1, memory_order_release);
        pthread_detach(S.th);
    }
    S.started = 0;
    atomic_store_explicit(&S.active, 0, memory_order_release);
    pthread_mutex_unlock(&S.mu);
    if (done)
        pthread_join(S.th, NULL);
}

int shvol_active(void)
{
    return atomic_load_explicit(&S.active, memory_order_acquire);
}

int shvol_why(uint32_t v)
{
    if (!shvol_active())
        return -1;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    int why = -1;
    if (s) {
        if (s->diverged)
            why = TSDB_WHY_DIVERGED;
        else if (s->dom_state == META_DOM_MAINTENANCE)
            why = TSDB_WHY_MAINTENANCE;
        else if (s->state == SHV_PROMOTING)
            why = TSDB_WHY_PROMOTING;
        else if (s->state != SHV_OWNER || !s->grant || atomic_load_explicit(&s->grant->fenced, memory_order_acquire))
            why = TSDB_WHY_FENCED;
    }
    pthread_mutex_unlock(&S.mu);
    return why;
}

int shvol_why_write(uint32_t v)
{
    return shvol_why(v);
}

int shvol_self_claimed(uint32_t v)
{
    if (!shvol_active())
        return 0;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    int sc = (s && s->self_claimed) ? 1 : 0;
    pthread_mutex_unlock(&S.mu);
    return sc;
}

int shvol_any_self_claimed(void)
{
    if (!shvol_active())
        return 0;
    pthread_mutex_lock(&S.mu);
    int sc = 0;
    for (uint32_t i = 0; i < S.nvols; i++) {
        if (S.vols[i].self_claimed) {
            sc = 1;
            break;
        }
    }
    pthread_mutex_unlock(&S.mu);
    return sc;
}

int shvol_was_detached(void)
{
    return atomic_load_explicit(&S.detached, memory_order_acquire);
}

int shvol_led(uint32_t v)
{
    if (!shvol_active())
        return 0;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    int led = (s && s->state == SHV_OWNER && s->grant && !s->diverged &&
               s->dom_state != META_DOM_MAINTENANCE &&
               !atomic_load_explicit(&s->grant->fenced, memory_order_acquire))
                  ? 1
                  : 0;
    pthread_mutex_unlock(&S.mu);
    return led;
}

int shvol_lead(uint32_t v, uint64_t *epoch)
{
    if (!shvol_active())
        return 0;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    int led = (s && s->state == SHV_OWNER && s->grant && !s->diverged &&
               s->dom_state != META_DOM_MAINTENANCE &&
               !atomic_load_explicit(&s->grant->fenced, memory_order_acquire))
                  ? 1
                  : 0;
    if (led && epoch)
        *epoch = s->owned_epoch;
    pthread_mutex_unlock(&S.mu);
    return led;
}

int shvol_diverged(uint32_t v)
{
    if (!shvol_active())
        return 0;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    int d = (s && s->diverged) ? 1 : 0;
    pthread_mutex_unlock(&S.mu);
    return d;
}

void shvol_ack_divergence(uint32_t v)
{
    int cleared = 0;
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    if (s) {
        s->diverged = false;
        cleared = 1;
    }
    pthread_mutex_unlock(&S.mu);
    if (cleared)
        cluster_beat_now();
}

int shvol_read_barrier(uint32_t v)
{
    if (!shvol_active())
        return 0;
    uint64_t arrived = shv_now_ns();
    pthread_mutex_lock(&S.mu);
    struct shvol_slot *s = shv_find_locked(v);
    if (!s) {
        pthread_mutex_unlock(&S.mu);
        return 0;
    }
    if (s->diverged || s->dom_state == META_DOM_MAINTENANCE || s->state != SHV_OWNER || !s->grant) {
        pthread_mutex_unlock(&S.mu);
        return TSDB_ERR_UNAVAILABLE;
    }
    bool barrier_on = !S.read_barrier_off && s->read_barrier;
    uint32_t lease_ms = (s->lease_s ? s->lease_s : 10) * 1000u;
    struct shlock_grant *g = s->grant;
    /* MUST-FIX 2: refcount grant and RELEASE S.mu BEFORE any blocking NFS pwrite/fdatasync! */
    shlock_get(g);
    pthread_mutex_unlock(&S.mu);

    int rc = 0;
    if (!barrier_on) {
        /* MUST-FIX 3 / M24: --read-barrier off falls back to clock gate (last fenced write < lease - margin). */
        rc = shlock_clock_gate_ok(g, lease_ms) ? 0 : TSDB_ERR_UNAVAILABLE;
    } else {
        /* M16: fast-path passes ONLY if a single fenced write issued AFTER arrived completed fdatasync + ack-gate. */
        uint64_t comp_send = atomic_load_explicit(&g->last_completed_send_ns, memory_order_acquire);
        if (comp_send > arrived && !atomic_load_explicit(&g->fenced, memory_order_acquire))
            rc = 0;
        else
            rc = shlock_read_barrier(g, arrived) == 0 ? 0 : TSDB_ERR_UNAVAILABLE;
    }
    shlock_put(g);
    return rc;
}

void shvol_fill_report(struct cluster_report *out)
{
    if (!out || !shvol_active())
        return;
    uint64_t now = shv_now_ns();
    pthread_mutex_lock(&S.mu);
    for (uint32_t i = 0; i < S.nvols && out->nvols < CLUSTER_REPORT_VOLS; i++) {
        struct shvol_slot *v = &S.vols[i];
        struct cluster_vol_report *r = &out->vols[out->nvols++];
        memset(r, 0, sizeof *r);
        r->volume = v->number;
        r->epoch = v->state == SHV_OWNER ? v->owned_epoch : v->rec_epoch;
        r->role = v->state == SHV_OWNER       ? CL_ROLE_OWNER
                  : v->state == SHV_PROMOTING ? CL_ROLE_PROMOTING
                  : v->state == SHV_RELEASING ? CL_ROLE_RELEASING
                                              : CL_ROLE_NONE;
        char dname[META_DOMAIN_MAX] = {0};
        int dstate = CL_DOM_OK;
        if (S.dom_fn && v->st.path[0])
            dstate = S.dom_fn(v->st.path, dname, sizeof dname);
        if (dname[0])
            snprintf(r->domain, sizeof r->domain, "%s", dname);
        else if (v->st.group[0])
            snprintf(r->domain, sizeof r->domain, "%s", v->st.group);
        else
            snprintf(r->domain, sizeof r->domain, "%s", v->st.path);
        r->health = dstate == CL_DOM_FAULT ? CL_HEALTH_DOMAIN_FAULT
                    : v->diverged          ? CL_HEALTH_LOCAL_FAULT
                                           : CL_HEALTH_OK;
        if (v->grant) {
            struct shlock_pos pos;
            shlock_get_pos(v->grant, &pos);
            r->series_len = pos.series_len;
            r->states_len = pos.states_len;
            r->wal_seg = pos.wal_seg;
            r->wal_off = pos.wal_off;
            uint64_t inf = shlock_oldest_inflight_ns(v->grant);
            r->fenced_age_ms = (inf && now > inf) ? (now - inf) / 1000000ULL : 0;
        }
        /* Record unique domain state in out->doms[]. */
        if (r->domain[0] && out->ndoms < CLUSTER_REPORT_DOMS) {
            bool dup = false;
            for (uint32_t d = 0; d < out->ndoms; d++) {
                if (strcmp(out->doms[d].name, r->domain) == 0) {
                    if ((uint8_t)dstate > out->doms[d].state)
                        out->doms[d].state = (uint8_t)dstate;
                    dup = true;
                    break;
                }
            }
            if (!dup) {
                snprintf(out->doms[out->ndoms].name, sizeof out->doms[out->ndoms].name, "%s", r->domain);
                out->doms[out->ndoms].state = (uint8_t)dstate;
                out->ndoms++;
            }
        }
    }
    pthread_mutex_unlock(&S.mu);
}

int shvol_prepare_dir(const char *path, uint32_t number, const uint8_t uuid[16], const uint8_t cluster_uuid[16])
{
    return shlock_prepare_vol_dir(path, number, uuid, cluster_uuid);
}
