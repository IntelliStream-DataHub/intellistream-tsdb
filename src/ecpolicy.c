/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * When a part settles (R7, r7-settle; design-cluster-data.md E5, §2.4; the plan's D11). The settle thread
 * (src/settle.c) asks ecpolicy_pick_locked once per engine and round; it names one key and the parts of it to settle.
 *
 *  - Class 0 (one base partition, a day by default): the key settles whole once its end (partition_range's hi) is
 *    age-eligible by eng_now_ms (tier_after_s — 604,800 s by default — for a tier opened from TIERS per R15 D6/§15.7,
 *    or grace_s — 3,600 s — for TSDB_TEST_TIER) and no merge of it is selectable: the parts of a day at rest are merged
 *    into as few as the merge policy makes (an idle partition is merged whole, merge_idle_s), so the settle encodes
 *    final parts and never an input that a merge would rewrite a minute later (merges skip settled parts: src/ecskip.h).
 *    "Selectable" is what the merge threads will do: with merge_threads = 0 nothing is (D11: no merges never stops
 *    settling), and with merge_idle_s < 0 only a merge in flight is (no part is rewritten alone and no pair merged
 *    as idle; a pair that the size and age rule takes some day is not waited for: the key may settle as two objects
 *    where a merge would have made one).
 *  - Classes 1-3 (7, 28 or 364 base partitions): such a key takes rows for weeks, so it settles part by part, each
 *    once its newest row is tier_after_s (for TIERS) or grace_s old, and at most once per coarse_s, counted from the
 *    settle time in the newest .ec record of the key (the record is on disk: the pace survives a restart; never mtime).
 *  - Fill pressure (R15 D6, §15.7; single-server TIERS volumes with tier_high_pct > 0, non-eager): when the volume
 *    filesystem's used % (sampled by the settle thread via fstatvfs at most 1/s, never on the append path) is at or
 *    above tier_high_pct (80% by default), finished keys (phi <= now) settle earlier, oldest key first, still only
 *    keys merges leave alone; if none qualify, falls through to the normal age walk so fill pressure never settles
 *    less than the age rule.
 *  - Eager (tier eager=1, jepsen's): a part settles once its newest row is grace_s old, but only after a merge round
 *    has run on it (level > 0) or above ECPOLICY_EAGER_MIN_BYTES, and at most ECPOLICY_EAGER_PER_MIN settles a minute
 *    per engine, so that a jepsen run settles often without settling every flush.
 * Never: a key a drop is retiring (drop_pending: partition_dropping), a key with a settling or damaged part, a key
 * whose settle failed in the last hour (ECPOLICY_BACKOFF_MS; STOPPED is not a failure) or was refused for now a moment
 * ago (a transient refusal, ecpolicy_transient: ECPOLICY_RETRY_MS doubling up to ECPOLICY_RETRY_MAX_MS), or a part that
 * is merging or has no granules.
 *
 * Memtable rows do not block a settle on one server: a row that arrives for a settled key later is flushed into a
 * new .part above the .ec parts (block numbers grow, and the .ec part keeps its source's: D2), and last write wins
 * as before; nothing in the object has to change. A cluster (R8) settles the leader's parts while the replicas may
 * still hold memtable rows of the key that only a later flush lists, and it needs settle_force_s (a bound after which
 * the key is settled anyway) to keep a key that never quiets down from never settling.
 *
 * On the leader of a cluster ec volume (R8, D21, r8g-cut; src/eccold.c the settle): whole keys only, of any class, once
 * the key's end is grace_s old by eng_now_ms (the leader's clock, which its NOW markers carry: E5) and no merge of it
 * is selectable; no per-part, coarse or eager settle; never an insert-written part (level 0, D18: it is rewritten alone
 * first); never a key some row of which expires within keep_s + repl_retain_s + 1 h (a replica lagging up to
 * repl_retain_s must not cross the expiry; repl_retain_s is the leader's keep cap, eng_leader_keep_cap, else 1800 s);
 * never on a diverged engine; and while the memtable may still hold rows of the key, not before the key's end is
 * grace_s + force_s old (the gate then flushes it). A settle refused for now (a position not UP, the ISR below
 * min_isr, the epoch moved, deposed) is no fault of the key: it is tried again after seconds, then minutes
 * (ecpolicy_settle_refused); one that failed for good (a check, CORRUPT, IO, a full store) waits an hour. A refusal or
 * failure is a log line with the key and the code (src/settle.c settle_engine; a refusal that goes on is said up to the
 * cap of its wait). A re-encode refused or failed follows the same rules on a list of its own
 * (ecpolicy_reencode_refused): the key stays readable and settles its new parts meanwhile, but every settle adds an .ec
 * part (an open file and an object of k' + m chunks) that only the re-encode takes away, so a server away for seconds
 * must not cost it an hour. Asking often is cheap: eccold_reencode asks the stripe group and the driver before it reads
 * anything.
 */
#include "settle.h"
#include "chunk.h"
#include "eccold.h"
#include "eckeep.h"
#include "ecpart.h"
#include "ecskip.h"
#include "marker.h"
#include "tier.h"

#include <stdio.h>
#include <stdlib.h>
#include <time.h>

atomic_uint ecpolicy_objects_max = ECPOLICY_OBJECTS_MAX_DEFAULT;

static bool failed_recently(const ecpolicy_fails *fl, int64_t key, int64_t now)
{
    for (size_t i = 0; i < fl->n; i++)
        if (fl->e[i].key == key && now - fl->e[i].at_ms < fl->e[i].wait_ms)
            return true;
    return false;
}

bool ecpolicy_transient(int rc)
{
    switch (rc) {
    case TSDB_ERR_UNAVAILABLE:   /* the ISR below min_isr (admit), a store or stripe position not UP, the epoch moved */
    case TSDB_ERR_INDETERMINATE: /* deposed: a new leader decides */
    case TSDB_ERR_MOVED:
    case CHUNK_ERR_FENCED:       /* a newer epoch fenced the put: the leadership moved */
    case CHUNK_ERR_EPOCH_UNSURE: /* until the metadata group's epoch is seen */
        return true;
    /* not CHUNK_ERR_FULL: a full store refuses after some positions took their chunks, and those orphans wait for an
     * MK_GC; a retry every few minutes would pile more on the stores that are not full (a single server's store cap
     * is settle_mark_store_full's) */
    default:
        return false;
    }
}

/* under pmu: the entry of key, made (the oldest forgotten when the table is full) */
static size_t fail_slot_locked(ecpolicy_fails *fl, int64_t key, bool *found)
{
    size_t i = 0;
    while (i < fl->n && fl->e[i].key != key)
        i++;
    *found = i < fl->n;
    if (i == fl->n) {
        if (fl->n == ECPOLICY_FAILS) { /* forget the oldest */
            size_t o = 0;
            for (size_t j = 1; j < fl->n; j++)
                if (fl->e[j].at_ms < fl->e[o].at_ms)
                    o = j;
            i = o;
        } else {
            fl->n++;
        }
    }
    return i;
}

/* key failed (transient: was refused for now) at now_ms, in the list of the settles or of the re-encodes. Returns how
 * long it is left alone. */
static int64_t note_fail(eng *db, bool reencode, int64_t key, int64_t now_ms, bool transient, bool *again)
{
    if (again)
        *again = false;
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return 0;
    ecpolicy_fails *fl = reencode ? &ps->rfail : &ps->fail;
    pthread_mutex_lock(&ps->pmu);
    bool found;
    size_t i = fail_slot_locked(fl, key, &found);
    int64_t wait = ECPOLICY_BACKOFF_MS;
    if (transient) { /* refused again in a row: wait twice as long, up to the cap */
        int64_t prev = found ? fl->e[i].wait_ms : 0;
        if (again)
            *again = prev == ECPOLICY_RETRY_MAX_MS;
        wait = prev >= ECPOLICY_RETRY_MS && prev < ECPOLICY_BACKOFF_MS ? prev * 2 : ECPOLICY_RETRY_MS;
        if (wait > ECPOLICY_RETRY_MAX_MS)
            wait = ECPOLICY_RETRY_MAX_MS;
    }
    fl->e[i].key = key;
    fl->e[i].at_ms = now_ms;
    fl->e[i].wait_ms = wait;
    pthread_mutex_unlock(&ps->pmu);
    return wait;
}

static void drop_fail(eng *db, bool reencode, int64_t key)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    ecpolicy_fails *fl = reencode ? &ps->rfail : &ps->fail;
    pthread_mutex_lock(&ps->pmu);
    for (size_t i = 0; i < fl->n; i++)
        if (fl->e[i].key == key) {
            fl->e[i] = fl->e[--fl->n];
            break;
        }
    pthread_mutex_unlock(&ps->pmu);
}

void ecpolicy_failed(eng *db, int64_t key, int64_t now_ms)
{
    note_fail(db, false, key, now_ms, false, NULL);
}

int64_t ecpolicy_settle_refused(eng *db, int64_t key, int64_t now_ms, int rc, bool *again)
{
    return note_fail(db, false, key, now_ms, ecpolicy_transient(rc), again);
}

void ecpolicy_forget(eng *db, int64_t key)
{
    drop_fail(db, false, key);
}

void ecpolicy_reencode_failed(eng *db, int64_t key, int64_t now_ms)
{
    note_fail(db, true, key, now_ms, false, NULL);
}

int64_t ecpolicy_reencode_refused(eng *db, int64_t key, int64_t now_ms, int rc, bool *again)
{
    return note_fail(db, true, key, now_ms, ecpolicy_transient(rc), again);
}

void ecpolicy_reencode_forget(eng *db, int64_t key)
{
    drop_fail(db, true, key);
}

bool ecpolicy_reencode_backed_off(eng *db, int64_t key, int64_t now_ms)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return false;
    pthread_mutex_lock(&ps->pmu);
    bool b = failed_recently(&ps->rfail, key, now_ms);
    pthread_mutex_unlock(&ps->pmu);
    return b;
}

void ecpolicy_settled(eng *db, int64_t now_ms)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    pthread_mutex_lock(&ps->pmu);
    if (now_ms - ps->eager_win_ms >= 60000 || now_ms < ps->eager_win_ms) {
        ps->eager_win_ms = now_ms;
        ps->eager_n = 0;
    }
    ps->eager_n++;
    pthread_mutex_unlock(&ps->pmu);
}

bool ecpolicy_eager_reserve(eng *db, int64_t now_ms)
{
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    if (!cfg || db->ec_cluster || !cfg->eager)
        return true;
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return true;
    pthread_mutex_lock(&ps->pmu);
    if (now_ms - ps->eager_win_ms >= 60000 || now_ms < ps->eager_win_ms) {
        ps->eager_win_ms = now_ms;
        ps->eager_n = 0;
    }
    bool ok = ps->eager_n + ps->eager_inflight < ECPOLICY_EAGER_PER_MIN;
    if (ok)
        ps->eager_inflight++;
    pthread_mutex_unlock(&ps->pmu);
    return ok;
}

void ecpolicy_eager_done(eng *db, int64_t now_ms, bool settled)
{
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    pthread_mutex_lock(&ps->pmu);
    if (cfg && !db->ec_cluster && cfg->eager && ps->eager_inflight > 0)
        ps->eager_inflight--;
    if (settled) {
        if (now_ms - ps->eager_win_ms >= 60000 || now_ms < ps->eager_win_ms) {
            ps->eager_win_ms = now_ms;
            ps->eager_n = 0;
        }
        ps->eager_n++;
    }
    pthread_mutex_unlock(&ps->pmu);
}

void ecpolicy_reencoded(eng *db, int64_t now_ms)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    pthread_mutex_lock(&ps->pmu);
    if (now_ms - ps->eager_rwin_ms >= 60000 || now_ms < ps->eager_rwin_ms) {
        ps->eager_rwin_ms = now_ms;
        ps->eager_rn = 0;
    }
    ps->eager_rn++;
    pthread_mutex_unlock(&ps->pmu);
}

bool ecpolicy_eager_reencode_reserve(eng *db, int64_t now_ms)
{
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    if (!cfg || db->ec_cluster || !cfg->eager)
        return true;
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return true;
    pthread_mutex_lock(&ps->pmu);
    if (now_ms - ps->eager_rwin_ms >= 60000 || now_ms < ps->eager_rwin_ms) {
        ps->eager_rwin_ms = now_ms;
        ps->eager_rn = 0;
    }
    bool ok = ps->eager_rn + ps->eager_rinflight < ECPOLICY_EAGER_REENCODE_PER_MIN;
    if (ok)
        ps->eager_rinflight++;
    pthread_mutex_unlock(&ps->pmu);
    return ok;
}

void ecpolicy_eager_reencode_done(eng *db, int64_t now_ms, bool reencoded)
{
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    pthread_mutex_lock(&ps->pmu);
    if (cfg && !db->ec_cluster && cfg->eager && ps->eager_rinflight > 0)
        ps->eager_rinflight--;
    if (reencoded) {
        if (now_ms - ps->eager_rwin_ms >= 60000 || now_ms < ps->eager_rwin_ms) {
            ps->eager_rwin_ms = now_ms;
            ps->eager_rn = 0;
        }
        ps->eager_rn++;
    }
    pthread_mutex_unlock(&ps->pmu);
}

/* a part a settle may take (what eng_settle pins) */
static bool settleable(const part *p)
{
    return !p->merging && !p->settling && !p->dropped && !part_is_ec(p) && !atomic_load(&p->damaged) && p->ng > 0 &&
           !p->pending;
}

/* A cluster leader's settle (R8, D21; eccold.c). Whether some row of parts[a, b) expires within margin of now (MK_NOW's
 * clock: eng_now_ms on a leader is what its NOW markers carry): a replica lagging up to repl_retain_s must not see the
 * key's rows expire while it still applies the settle. */
static bool expires_within(eng *db, size_t a, size_t b, int64_t now, int64_t margin)
{
    if (!atomic_load_explicit(&db->has_retention, memory_order_relaxed))
        return false;
    uint32_t gen = atomic_load(&db->ret_gen);
    for (size_t i = a; i < b; i++) {
        part *p = db->parts[i];
        if (p->ttl_gen != gen)
            ttl_compute_locked(db, p, gen);
        if (p->ttl_any != INT64_MAX && p->ttl_any - margin <= now)
            return true;
    }
    return false;
}

/* whether the memtable may still hold rows of [lo, hi] (db->lock held): a flush pending, or the active one's span */
static bool mt_holds_locked(eng *db, int64_t lo, int64_t hi)
{
    pthread_mutex_lock(&db->buf_lock);
    const memtable *m = db->active;
    bool any = db->nflushing > 0 || (m && m->rows > 0 && m->min_ts <= hi && m->max_ts >= lo);
    pthread_mutex_unlock(&db->buf_lock);
    return any;
}

static bool mergeable(const part *p)
{
    return !p->merging && !atomic_load(&p->damaged) && !part_merge_barrier(p);
}

/* Whether the merge thread may still select something in parts[a, b) (select_merge_locked's rules, idle: a merge in
 * flight, a part it rewrites alone, or two neighbours it may merge) */
static bool merge_selectable(const eng *db, size_t a, size_t b)
{
    if (db->opt.merge_threads <= 0) /* no merge thread: nothing will be merged, and a merge in flight is a call's */
        return false;
    bool idle = db->opt.merge_idle_s >= 0; /* else select_merge_locked never rewrites alone nor merges as idle */
    for (size_t i = a; i < b; i++) {
        const part *p = db->parts[i];
        if (p->merging)
            return true;
        if (!idle)
            continue;
        bool alone = p->level == 0 && p->ng > 0;
        if (alone && !part_no_rewrite(p) && !atomic_load(&p->damaged))
            return true;
        if (i + 1 < b && mergeable(p) && mergeable(db->parts[i + 1]) &&
            (double)p->map_len + (double)db->parts[i + 1]->map_len <= (double)db->opt.max_part_bytes)
            return true;
    }
    return false;
}

bool ecpolicy_test_cap_hit;

static inline int settle_mut(void)
{
#ifdef TSDB_TEST_HOOKS
    return settle_mutant;
#else
    return 0;
#endif
}

static inline int64_t sec_to_ms_sat(uint64_t s)
{
    return s > (uint64_t)(INT64_MAX / 1000) ? INT64_MAX : (int64_t)s * 1000;
}

static inline bool age_reached(int64_t ref_ms, int64_t now_ms, int64_t age_ms)
{
    if (age_ms <= 0)
        return now_ms >= ref_ms;
    if (now_ms < ref_ms)
        return false;
    return (uint64_t)now_ms - (uint64_t)ref_ms >= (uint64_t)age_ms;
}

size_t ecpolicy_pick_locked(eng *db, int64_t now, int64_t *key, part **sel, size_t cap)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    if (!ps || !cfg || !cap)
        return 0;
    /* R8: a cluster ec volume settles on its leader only (settle_engine asks), never on a diverged engine (item 9) */
    bool cluster = db->ec_cluster;
    if (cluster) {
        if (atomic_load(&db->diverged))
            return 0;
        int ck = 0, cm = 0;
        tier_settings_get_km(cfg, &ck, &cm);
        if (ck <= 0 || cm <= 0)
            return 0; /* R10: redundancy is replicas (e.g. converting ec -> replicas=3): do not settle new parts */
    }
    /* R15 (D6, E55): a single-server tier opened from TIERS settles after tier_after_s (604,800 s by default, or
     * per-volume TIERS SETTINGS; TSDB_TEST_TIER grace_s= overrides tier_after_s in tier.c). */
    int64_t grace;
    if (!cluster && cfg->from_tiers) {
        if (settle_mut() == SETTLE_MUT_AFTERIGNORED) {
            /* Planted bug: ignore tier_after_s and use grace_s (falling back to TIER_GRACE_S_DEFAULT because
             * tier.c copies tier_after_s into grace_s when opening from TIERS). */
            int64_t g = cfg->grace_s != (int64_t)cfg->tier_after_s ? cfg->grace_s : (int64_t)TIER_GRACE_S_DEFAULT;
            grace = g * 1000;
        } else {
            grace = sec_to_ms_sat(cfg->tier_after_s);
        }
    } else {
        grace = cfg->grace_s * 1000;
    }
    int64_t coarse = cfg->coarse_s * 1000;
    pthread_mutex_lock(&ps->pmu);
    ecpolicy_state snap = *ps; /* the fail list and the eager count (pmu is a leaf: not held across the walk) */
    pthread_mutex_unlock(&ps->pmu);
    int64_t force = (cfg->force_s > 0 ? cfg->force_s : ECCOLD_FORCE_S_DEFAULT) * 1000;
    uint64_t cap_ms = atomic_load(&db->lead_cap_ms);
    int64_t retain = cap_ms ? (int64_t)cap_ms : ECCOLD_RETAIN_S_DEFAULT * 1000LL;
    int64_t margin = cfg->keep_s * 1000 + retain + 3600 * 1000LL;
    if (!cluster && cfg->eager && now - snap.eager_win_ms < 60000 && now >= snap.eager_win_ms &&
        snap.eager_n + snap.eager_inflight >= ECPOLICY_EAGER_PER_MIN)
        return 0;

    /* R15 (D6, §15.7): above tier_high_pct of the volume's filesystem, settle finished keys earlier, oldest key first,
     * still only keys merges leave alone. If no key is eligible here (e.g., an active coarse key with a fresh level-0
     * part alongside an aged level-1 part), fall through to the normal age walk so fill pressure never settles less
     * than the age rule. */
    bool high_fill = !cluster && !cfg->eager && cfg->from_tiers && cfg->tier_high_pct > 0 &&
                     ecpolicy_fill_pct(db) >= cfg->tier_high_pct;
    if (high_fill) {
        bool have = false;
        int64_t best_k = 0, best_plo = 0, best_phi = 0;
        size_t best_lo = 0, best_hi = 0;
        bool pick_newest = settle_mut() == SETTLE_MUT_HIGHNOTOLDEST;
        for (size_t a = 0; a < db->nparts;) {
            size_t b = a + 1;
            int64_t k = db->parts[a]->partition;
            while (b < db->nparts && db->parts[b]->partition == k)
                b++;
            size_t lo_i = a, hi_i = b;
            a = b;
            if (partition_dropping(db, k) || failed_recently(&snap.fail, k, now))
                continue;
            int64_t plo, phi;
            partition_range(db, k, &plo, &phi);
            if (phi == INT64_MAX || phi > now) /* do not churn keys still taking current-window writes */
                continue;
            bool blocked = false, any_settle = false;
            for (size_t i = lo_i; i < hi_i; i++) {
                const part *p = db->parts[i];
                blocked |= p->settling || atomic_load(&p->damaged);
                any_settle |= settleable(p);
            }
            if (blocked || !any_settle)
                continue;
            if (merge_selectable(db, lo_i, hi_i) && settle_mut() != SETTLE_MUT_BUSY)
                continue;
            bool better;
            if (!have)
                better = true;
            else if (pick_newest)
                better = phi > best_phi || (phi == best_phi && (plo > best_plo || (plo == best_plo && k > best_k)));
            else
                better = phi < best_phi || (phi == best_phi && (plo < best_plo || (plo == best_plo && k < best_k)));
            if (better) {
                have = true;
                best_k = k;
                best_plo = plo;
                best_phi = phi;
                best_lo = lo_i;
                best_hi = hi_i;
            }
        }
        if (have) {
            size_t n = 0;
            for (size_t i = best_lo; i < best_hi && n < cap; i++)
                if (settleable(db->parts[i]))
                    sel[n++] = db->parts[i];
            for (size_t i = 0; i < n; i++)
                part_ref(sel[i]);
            *key = best_k;
            return n;
        }
    }

    for (size_t a = 0; a < db->nparts;) {
        size_t b = a + 1;
        int64_t k = db->parts[a]->partition;
        while (b < db->nparts && db->parts[b]->partition == k)
            b++;
        size_t lo_i = a, hi_i = b;
        a = b;
        if (partition_dropping(db, k) || failed_recently(&snap.fail, k, now))
            continue;
        bool blocked = false;
        int64_t newest_settle = INT64_MIN;
        for (size_t i = lo_i; i < hi_i; i++) {
            const part *p = db->parts[i];
            blocked |= p->settling || atomic_load(&p->damaged);
            struct ecpart *e = atomic_load_explicit(&((part *)p)->ec, memory_order_acquire);
            if (e && !e->test_mark)
                newest_settle = MAX(newest_settle, e->rec.settle_ms);
        }
        if (blocked)
            continue;
        int cls = partition_class(db, k);
        int64_t plo, phi;
        partition_range(db, k, &plo, &phi);
        size_t n = 0;
        if (cluster) { /* D21: whole keys of any class, no per-part, coarse or eager settle */
            if (phi == INT64_MAX || !age_reached(phi, now, grace))
                continue;
            /* E53: when disk_full holds non-shrinking merges, ignore held merges and allow settling level-0 parts
             * so finished keys can drain into the chunk tier and free the full disk out of FULL. */
            bool merges_held = atomic_load_explicit(&db->disk_full, memory_order_acquire) && !eng_disk_fill_merge_on();
            if (!merges_held && merge_selectable(db, lo_i, hi_i) && settle_mut() != SETTLE_MUT_BUSY)
                continue;
            if (expires_within(db, lo_i, hi_i, now, margin))
                continue;
            /* the natural flush: the gate flushes the memtable only once force_s has passed */
            if (now - phi < grace + force && mt_holds_locked(db, plo, phi - 1))
                continue;
            /* the whole key or nothing: the parts it settles (I) and the rest of it (Y) must fit one marker; a key that
             * does not is said once and tried an hour later (the merges may make it smaller), never settled in part.
             * Replicas renumber all new .ec parts (I) ABOVE existing .ec parts and all Y parts ABOVE I (src/ecapply.c),
             * so:
             *  - If any .ec part sits above a young part (legacy disordered layout), skip the key so settle does not
             *    enter an encode/put/GC loop against take_y_locked().
             *  - Stop taking into I at the first non-settleable young part (e.g. a tombstone-only ng==0 part under
             *    merges_held, or a level-0 part with no merge selectable when merges are not held) so it and everything
             *    above it stay in Y in the exact same order. */
            size_t ni = 0, nall = 0;
            bool saw_young = false, y_started = false, ec_above_young = false;
            for (size_t i = lo_i; i < hi_i; i++) {
                const part *p = db->parts[i];
                if (part_is_ec(p)) {
                    if (saw_young) {
                        ec_above_young = true;
                        break;
                    }
                    continue;
                }
                saw_young = true;
                nall++;
                if (!y_started && settleable(p) && (p->level > 0 || merges_held))
                    ni++;
                else
                    y_started = true;
            }
            if (ec_above_young)
                continue;
            if (ni > cap || nall > MK_FILES_MAX || ecpolicy_test_cap_hit) {
                if (ni) {
                    fprintf(stderr, "tsdb: %s: settle: key %lld has %zu parts to settle and %zu in all, more than one "
                                    "marker names (%zu, %d): tried again in an hour\n",
                            db->dir, (long long)k, ni, nall, cap, MK_FILES_MAX);
                    ecpolicy_failed(db, k, now);
                }
                continue;
            }
            for (size_t i = lo_i; i < hi_i; i++) {
                part *p = db->parts[i];
                if (part_is_ec(p))
                    continue;
                if (!settleable(p) || (p->level == 0 && !merges_held))
                    break;
                sel[n++] = p;
            }
        } else if (cfg->eager) {
            for (size_t i = lo_i; i < hi_i && n < cap; i++) {
                part *p = db->parts[i];
                if (settleable(p) && age_reached(p->max_ts, now, grace) &&
                    (p->level > 0 || p->map_len > ECPOLICY_EAGER_MIN_BYTES))
                    sel[n++] = p;
            }
        } else if (cls == 0) {
            if (phi == INT64_MAX || !age_reached(phi, now, grace))
                continue;
            if (merge_selectable(db, lo_i, hi_i) && settle_mut() != SETTLE_MUT_BUSY)
                continue;
            for (size_t i = lo_i; i < hi_i && n < cap; i++)
                if (settleable(db->parts[i]))
                    sel[n++] = db->parts[i];
        } else {
            if (newest_settle != INT64_MIN && now - newest_settle < coarse)
                continue;
            for (size_t i = lo_i; i < hi_i && n < cap; i++) {
                part *p = db->parts[i];
                if (settleable(p) && (age_reached(p->max_ts, now, grace) || settle_mut() == SETTLE_MUT_COARSEWHOLE))
                    sel[n++] = p;
            }
        }
        if (!n)
            continue;
        for (size_t i = 0; i < n; i++)
            part_ref(sel[i]);
        *key = k;
        return n;
    }
    return 0;
}

static int64_t backlog_mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int seen_cmp(const void *a, const void *b)
{
    int64_t x = ((const struct ecpolicy_seen *)a)->key, y = ((const struct ecpolicy_seen *)b)->key;
    return x < y ? -1 : x > y;
}

/* A pass that does not run (not the leader, diverged) forgets when the keys were first seen: a later one starts over.
 * The settle thread does not get here while its engine is not the leader (settle_engine returns first) and a deposed
 * leader's engine is closed, so this is the backstop for a caller that asks anyway. */
static void backlog_forget(eng *db)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    if (!ps)
        return;
    pthread_mutex_lock(&ps->pmu);
    free(ps->seen);
    ps->seen = NULL;
    ps->nseen = 0;
    pthread_mutex_unlock(&ps->pmu);
}

/* When this pass first saw key waiting (now_mono for a key new to the list); ps->pmu held. */
static int64_t backlog_first_seen(const ecpolicy_state *ps, int64_t key, int64_t now_mono)
{
    size_t lo = 0, hi = ps->nseen;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (ps->seen[mid].key < key)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < ps->nseen && ps->seen[lo].key == key && ps->seen[lo].first_ms <= now_mono)
        return ps->seen[lo].first_ms;
    return now_mono;
}

/* The keys waiting to settle and the longest wait. A key is waiting once its partition is past its end plus the grace
 * and it holds young parts; but how long it has WAITED counts from the first pass that found it waiting at most: rows
 * written late into an old day (a backfill) are past that bound at once and settle in their turn, and the age of
 * the partition would call every one of them a stalled settle. A leader change or restart starts the count over, which
 * delays the alert by at most its own limit. */
void ecpolicy_backlog(eng *db, uint32_t *keys_waiting, uint64_t *oldest_wait_s)
{
    if (keys_waiting)
        *keys_waiting = 0;
    if (oldest_wait_s)
        *oldest_wait_s = 0;
    if (!db || !db->tier || !ecpolicy_of(db))
        return;
    if (db->cluster_req && !eccold_leader(db)) {
        backlog_forget(db);
        return;
    }
    bool cluster = db->ec_cluster;
    if (cluster && atomic_load(&db->diverged)) {
        backlog_forget(db);
        return;
    }
    const tier_settings *cfg = tier_eng_settings(db);
    if (!cfg)
        return;
    int64_t now = eng_now_ms(db);
    int64_t grace = (!cluster && cfg->from_tiers) ? sec_to_ms_sat(cfg->tier_after_s) : cfg->grace_s * 1000;
    uint64_t cap_ms = atomic_load(&db->lead_cap_ms);
    int64_t retain = cap_ms ? (int64_t)cap_ms : ECCOLD_RETAIN_S_DEFAULT * 1000LL;
    int64_t margin = cfg->keep_s * 1000 + retain + 3600 * 1000LL;

    uint32_t keys = 0;
    uint64_t oldest_s = 0;
    ecpolicy_state *ps = ecpolicy_of(db);
    int64_t now_mono = backlog_mono_ms();
    struct ecpolicy_seen *next = NULL; /* the keys found waiting in this pass, in the order of the part list */
    size_t nnext = 0, capnext = 0;
    pthread_mutex_lock(&db->lock);
    pthread_mutex_lock(&ps->pmu); /* a leaf, as in ecpolicy_pick_locked: never held across I/O */
    for (size_t a = 0; a < db->nparts;) {
        size_t b = a + 1;
        int64_t k = db->parts[a]->partition;
        while (b < db->nparts && db->parts[b]->partition == k)
            b++;
        size_t lo_i = a, hi_i = b;
        a = b;
        if (partition_dropping(db, k))
            continue;
        bool damaged = false;
        for (size_t i = lo_i; i < hi_i; i++) {
            if (atomic_load(&db->parts[i]->damaged)) {
                damaged = true;
                break;
            }
        }
        if (damaged)
            continue;
        int64_t plo, phi;
        partition_range(db, k, &plo, &phi);
        bool waiting = false;
        uint64_t wait_ms = 0;
        if (cluster) {
            if (phi == INT64_MAX || !age_reached(phi, now, grace))
                continue;
            if (expires_within(db, lo_i, hi_i, now, margin))
                continue;
            bool merges_held = atomic_load_explicit(&db->disk_full, memory_order_acquire) && !eng_disk_fill_merge_on();
            bool any_young = false;
            for (size_t i = lo_i; i < hi_i; i++) {
                const part *p = db->parts[i];
                if (!p->dropped && !part_is_ec(p) && p->ng > 0 && !p->pending &&
                    (p->level > 0 || merges_held)) {
                    any_young = true;
                    break;
                }
            }
            if (any_young) {
                waiting = true;
                uint64_t elapsed = now > phi ? (uint64_t)now - (uint64_t)phi : 0;
                uint64_t g = grace > 0 ? (uint64_t)grace : 0;
                wait_ms = elapsed > g ? elapsed - g : 0;
            }
        } else if (cfg->eager || partition_class(db, k) != 0) {
            for (size_t i = lo_i; i < hi_i; i++) {
                const part *p = db->parts[i];
                if (!p->dropped && !part_is_ec(p) && p->ng > 0 && !p->pending &&
                    age_reached(p->max_ts, now, grace)) {
                    waiting = true;
                    uint64_t elapsed = now > p->max_ts ? (uint64_t)now - (uint64_t)p->max_ts : 0;
                    uint64_t g = grace > 0 ? (uint64_t)grace : 0;
                    uint64_t w = elapsed > g ? elapsed - g : 0;
                    if (w > wait_ms)
                        wait_ms = w;
                }
            }
        } else {
            if (phi == INT64_MAX || !age_reached(phi, now, grace))
                continue;
            bool any_young = false;
            for (size_t i = lo_i; i < hi_i; i++) {
                const part *p = db->parts[i];
                if (!p->dropped && !part_is_ec(p) && p->ng > 0 && !p->pending) {
                    any_young = true;
                    break;
                }
            }
            if (any_young) {
                waiting = true;
                uint64_t elapsed = now > phi ? (uint64_t)now - (uint64_t)phi : 0;
                uint64_t g = grace > 0 ? (uint64_t)grace : 0;
                wait_ms = elapsed > g ? elapsed - g : 0;
            }
        }
        if (waiting) {
            int64_t first = backlog_first_seen(ps, k, now_mono);
            if (nnext == capnext) {
                size_t ncap = capnext ? capnext * 2 : 64;
                struct ecpolicy_seen *g = realloc(next, ncap * sizeof *next);
                if (g) {
                    next = g;
                    capnext = ncap;
                }
            }
            if (nnext < capnext) { /* no room: the key is not remembered and starts over at the next pass, counting 0 */
                next[nnext].key = k;
                next[nnext].first_ms = first;
                nnext++;
            }
            uint64_t seen_ms = (uint64_t)(now_mono - first);
            if (seen_ms < wait_ms)
                wait_ms = seen_ms;
            keys++;
            uint64_t ws = wait_ms / 1000ull;
            if (ws > oldest_s)
                oldest_s = ws;
        }
    }
    if (nnext > 1)
        qsort(next, nnext, sizeof *next, seen_cmp);
    free(ps->seen);
    ps->seen = next;
    ps->nseen = nnext;
    pthread_mutex_unlock(&ps->pmu);
    pthread_mutex_unlock(&db->lock);
    if (keys_waiting)
        *keys_waiting = keys;
    if (oldest_wait_s)
        *oldest_wait_s = oldest_s;
}

/* ------------------------------------------------------------ R10 re-encode policy (E6) */

/* A part's full data bytes: an .ec part's map holds only its index, so its object_len bounds max_part_bytes. */
static uint64_t part_data_bytes(const part *p)
{
    struct ecpart *ep = atomic_load_explicit(&((part *)p)->ec, memory_order_acquire);
    return (ep && !ep->test_mark) ? ep->rec.object_len : (uint64_t)p->map_len;
}

/* Whether p is a real .ec part (not an in-memory eng_test_mark_ec flag whose file on disk is still .part). */
static bool part_is_real_ec(const part *p)
{
    struct ecpart *ep = atomic_load_explicit(&((part *)p)->ec, memory_order_acquire);
    return ep != NULL && !ep->test_mark;
}

/* Whether p may participate in a re-encode window: not busy/damaged/pending/test_mark. Unlike settleable(),
 * tombstone-only and empty .part files (ng == 0) are combinable. */
static bool reencodeable(const part *p)
{
    struct ecpart *ep = atomic_load_explicit(&((part *)p)->ec, memory_order_acquire);
    if (ep && ep->test_mark)
        return false;
    return !p->merging && !p->settling && !p->dropped && !atomic_load(&p->damaged) && !p->pending;
}

/* Estimate rows of .ec part p hidden by the sorted/coalesced tombstones in ts, from the in-memory granule index
 * alone (never touches the chunk store). */
static uint64_t ec_hidden_rows_ts(const part *p, const tomb_set *ts)
{
    if (!p->ng || !ts->n)
        return 0;
    uint64_t hidden = 0;
    for (size_t ti = 0; ti < ts->n;) {
        uint32_t s = ts->t[ti].series;
        size_t tj = ti + 1;
        while (tj < ts->n && ts->t[tj].series == s)
            tj++;
        uint32_t ga = 0, gb = 0;
        gix_run(&p->ix, s, &ga, &gb);
        size_t tk = ti;
        for (uint32_t g = ga; g < gb && tk < tj; g++) {
            int64_t glo, ghi;
            gx_ts(p, g, &glo, &ghi);
            while (tk < tj && ts->t[tk].end <= glo)
                tk++;
            if (tk == tj || ts->t[tk].start > ghi)
                continue;
            uint32_t cnt = gx_count(p, g);
            uint64_t span = (uint64_t)ghi - (uint64_t)glo + 1;
            uint64_t ov = 0;
            for (size_t k = tk; k < tj && ts->t[k].start <= ghi; k++) {
                int64_t a = MAX(glo, ts->t[k].start);
                int64_t b = MIN(ghi, ts->t[k].end - 1);
                if (a <= b)
                    ov += (uint64_t)b - (uint64_t)a + 1;
            }
            if (ov >= span || span == 0)
                hidden += cnt;
            else if (ov > 0) {
                uint64_t est = (uint64_t)(((__uint128_t)cnt * ov) / span);
                hidden += est ? est : 1;
            }
        }
        ti = tj;
    }
    return MIN(hidden, p->rows);
}

/* Sum of part_data_bytes over parts[a .. b] inclusive; returns false if it exceeds max_bytes. */
static bool span_fits(part *const *parts, size_t a, size_t b, size_t limit, uint64_t max_bytes)
{
    if (b - a + 1 > limit)
        return false;
    uint64_t sum = 0;
    for (size_t i = a; i <= b; i++) {
        uint64_t sz = part_data_bytes(parts[i]);
        if (sz > max_bytes - sum)
            return false;
        sum += sz;
    }
    return true;
}

/* Evaluate all candidate start indices x in [g_lo, g_last] sharing the same right endpoint `end` in a single
 * right-to-left cumulative tomb_set pass (O(end - g_lo) instead of O(M^2)/O(M^3)). Sets *out_lo to the leftmost
 * triggering start index, matching a left-to-right scan. */
static bool eval_tomb_group(part *const *parts, size_t g_lo, size_t g_last, size_t end, unsigned tomb_pct,
                            size_t *out_lo)
{
    tomb_set ts = {0};
    bool dirty = false;
    uint64_t ec_rows = 0, hidden = 0;
    size_t pick_i = SIZE_MAX;
    for (size_t x = end; x-- > g_lo;) {
        if (x + 1 < end && parts[x + 1]->nt > 0) {
            if (tomb_set_add(&ts, parts[x + 1]->t, parts[x + 1]->nt) != 0) {
                tomb_set_free(&ts);
                return false;
            }
            dirty = true;
        }
        if (!part_is_ec(parts[x]))
            continue;
        ec_rows += parts[x]->rows;
        if (parts[x]->rows > 0 && ts.n > 0) {
            if (dirty) {
                tomb_set_finish(&ts);
                dirty = false;
            }
            hidden += ec_hidden_rows_ts(parts[x], &ts);
        }
        if (x <= g_last && parts[x]->rows > 0 && ec_rows > 0 &&
            (__uint128_t)hidden * 100 > (__uint128_t)ec_rows * tomb_pct)
            pick_i = x;
    }
    tomb_set_free(&ts);
    if (pick_i == SIZE_MAX)
        return false;
    *out_lo = pick_i;
    return true;
}

/* Scan a combinable run parts[0 .. len) for Trigger 2 using a two-pointer window bound and constant-end grouping. */
static bool pick_tomb_window(part *const *parts, size_t len, size_t limit, uint64_t max_bytes, unsigned tomb_pct,
                             size_t *out_lo, size_t *out_hi)
{
    size_t last_tomb = 0;
    for (size_t i = len; i-- > 0;)
        if (parts[i]->nt > 0) {
            last_tomb = i;
            break;
        }
    if (last_tomb == 0)
        return false;
    size_t end = 0, tomb_cnt = 0;
    uint64_t sum = 0;
    size_t cur_end = 0, g_lo = SIZE_MAX, g_last = 0;
    for (size_t i = 0; i < last_tomb; i++) {
        if (end < i) {
            end = i;
            sum = 0;
            tomb_cnt = 0;
        }
        while (end < len && end - i < limit) {
            uint64_t sz = part_data_bytes(parts[end]);
            if (sz > max_bytes - sum)
                break;
            sum += sz;
            tomb_cnt += parts[end]->nt > 0;
            end++;
        }
        bool win_tombs = tomb_cnt > (size_t)(parts[i]->nt > 0);
        if (part_is_ec(parts[i]) && parts[i]->rows > 0 && end - i >= 2 && win_tombs) {
            if (g_lo == SIZE_MAX) {
                cur_end = end;
                g_lo = g_last = i;
            } else if (end == cur_end) {
                g_last = i;
            } else {
                size_t pick_i = 0;
                if (eval_tomb_group(parts, g_lo, g_last, cur_end, tomb_pct, &pick_i)) {
                    *out_lo = pick_i;
                    *out_hi = cur_end;
                    return true;
                }
                cur_end = end;
                g_lo = g_last = i;
            }
        }
        if (end > i) {
            sum -= part_data_bytes(parts[i]);
            tomb_cnt -= parts[i]->nt > 0;
        }
    }
    if (g_lo != SIZE_MAX) {
        size_t pick_i = 0;
        if (eval_tomb_group(parts, g_lo, g_last, cur_end, tomb_pct, &pick_i)) {
            *out_lo = pick_i;
            *out_hi = cur_end;
            return true;
        }
    }
    return false;
}

typedef struct {
    int64_t key;
    size_t off, len;
    size_t min_hi;    /* cluster EC: exclusive upper bound must be >= min_hi (past last .ec in key); 0 on single server */
    size_t max_lo;    /* cluster EC: inclusive lower bound must be <= max_lo (at/before first young part); SIZE_MAX else */
    size_t tail_after;/* parts in key after this run (cluster EC: must fit 1 + tail <= MK_FILES_MAX) */
} reenc_run;

/* Whether a reencodeable run parts[r_lo .. r_hi) has any non-empty .ec part followed by a part with tombstones. */
static bool run_has_ec_tombs(part *const *parts, size_t r_lo, size_t r_hi)
{
    bool seen_ec = false;
    for (size_t i = r_lo; i < r_hi; i++) {
        if (seen_ec && parts[i]->nt > 0)
            return true;
        if (part_is_ec(parts[i]) && parts[i]->rows > 0)
            seen_ec = true;
    }
    return false;
}

size_t ecpolicy_pick_reencode(eng *db, int64_t now, int64_t *key, part **sel, size_t cap)
{
    ecpolicy_state *ps = ecpolicy_of(db);
    const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
    bool cluster = db->ec_cluster;
    if (!ps || !cfg || !cap || (!cluster && (db->cluster_req || db->replica_req || eng_jr(db))) ||
        (cluster && !eccold_leader(db)) || atomic_load(&db->diverged))
        return 0;
    if (cluster) {
        int ck = 0, cm = 0;
        tier_settings_get_km(cfg, &ck, &cm);
        if (ck <= 0 || cm <= 0)
            return 0; /* R10: redundancy is replicas (converting ec -> replicas=3): no automatic EC re-encodes */
    }
    uint64_t cap_ms = atomic_load(&db->lead_cap_ms);
    int64_t retain = cap_ms ? (int64_t)cap_ms : ECCOLD_RETAIN_S_DEFAULT * 1000LL;
    int64_t margin = cfg->keep_s * 1000 + retain + 3600 * 1000LL;
    unsigned obj_max = (!cluster && cfg->reencode_objects) ? cfg->reencode_objects : atomic_load(&ecpolicy_objects_max);
    if (obj_max == 0)
        obj_max = ECPOLICY_OBJECTS_MAX_DEFAULT;
    unsigned tomb_pct = (!cluster && cfg->reencode_tomb_pct) ? cfg->reencode_tomb_pct : ECPOLICY_TOMB_PCT;
    size_t limit = MIN(cap, (size_t)MAX_MERGE_PARTS);
    uint64_t max_bytes = db->opt.max_part_bytes;
    if (!cluster && cfg->reencode_max_bytes && cfg->reencode_max_bytes < max_bytes)
        max_bytes = cfg->reencode_max_bytes;
    if (limit < 2 || max_bytes == 0)
        return 0;

    part **cand_parts = NULL;
    reenc_run *runs = NULL;
    size_t ncand = 0, nruns = 0;

    pthread_mutex_lock(&db->lock);
    /* Snapshot only rfail and eager scalars under db->lock -> ps->pmu (never copy the live pthread_mutex_t) so any
     * worker that recorded backoff before clearing settling=false is guaranteed to be observed once db->lock is held. */
    pthread_mutex_lock(&ps->pmu);
    ecpolicy_fails rfail = ps->rfail;
    int64_t eager_rwin_ms = ps->eager_rwin_ms;
    int eager_rn = ps->eager_rn, eager_rinflight = ps->eager_rinflight;
    pthread_mutex_unlock(&ps->pmu);
    if (!cluster && cfg->eager && now - eager_rwin_ms < 60000 && now >= eager_rwin_ms &&
        eager_rn + eager_rinflight >= ECPOLICY_EAGER_REENCODE_PER_MIN) {
        pthread_mutex_unlock(&db->lock);
        return 0;
    }
    for (size_t a = 0; a < db->nparts;) {
        size_t b = a + 1;
        int64_t k = db->parts[a]->partition;
        while (b < db->nparts && db->parts[b]->partition == k)
            b++;
        size_t lo_i = a, hi_i = b;
        a = b;
        if (hi_i - lo_i < 2 || partition_dropping(db, k) || failed_recently(&rfail, k, now) ||
            eckeep_key_pending(db, k))
            continue;
        if (cluster && expires_within(db, lo_i, hi_i, now, margin))
            continue;
        bool blocked = false, has_ec = false, has_tombs = false;
        size_t first_young = hi_i, last_ec = lo_i;
        for (size_t i = lo_i; i < hi_i; i++) {
            const part *p = db->parts[i];
            blocked |= p->settling || atomic_load(&p->damaged) || (cluster && p->merging);
            if (part_is_real_ec(p)) {
                has_ec = true;
                last_ec = i;
            } else if (first_young == hi_i) {
                first_young = i;
            }
            has_tombs |= p->nt > 0;
        }
        if (blocked || !has_ec)
            continue;

        /* Trigger 1 (E6): > ec_objects_max combinable .ec objects (only counting .ec objects that can combine with a
         * neighbour .ec inside max_part_bytes and MAX_MERGE_PARTS, so large objects never trigger forever). */
        size_t ncomb = 0, pick_lo = SIZE_MAX, pick_hi = 0;
        for (size_t r = lo_i; r < hi_i;) {
            while (r < hi_i && !reencodeable(db->parts[r]))
                r++;
            size_t r_lo = r;
            while (r < hi_i && reencodeable(db->parts[r]))
                r++;
            size_t r_hi = r;
            size_t prev_ec = SIZE_MAX;
            for (size_t i = r_lo; i < r_hi; i++) {
                if (!part_is_ec(db->parts[i]))
                    continue;
                size_t next_ec = SIZE_MAX;
                for (size_t j = i + 1; j < r_hi; j++)
                    if (part_is_ec(db->parts[j])) {
                        next_ec = j;
                        break;
                    }
                bool prev_ok = prev_ec != SIZE_MAX && span_fits(db->parts, prev_ec, i, limit, max_bytes);
                bool next_ok = next_ec != SIZE_MAX && span_fits(db->parts, i, next_ec, limit, max_bytes);
                if (prev_ok || next_ok)
                    ncomb++;
                if (!cluster && pick_lo == SIZE_MAX && next_ok) {
                    /* Greedily extend rightward across combinable .ec and young .part files within the budget. */
                    uint64_t sum = 0;
                    for (size_t j = i; j <= next_ec; j++)
                        sum += part_data_bytes(db->parts[j]);
                    size_t end = next_ec + 1;
                    while (end < r_hi && end - i < limit) {
                        uint64_t sz = part_data_bytes(db->parts[end]);
                        if (sz > max_bytes - sum)
                            break;
                        sum += sz;
                        end++;
                    }
                    /* Also absorb contiguous young parts immediately before i if they fit. */
                    size_t start = i;
                    while (start > r_lo && end - start < limit) {
                        uint64_t sz = part_data_bytes(db->parts[start - 1]);
                        if (sz > max_bytes - sum)
                            break;
                        sum += sz;
                        start--;
                    }
                    pick_lo = start;
                    pick_hi = end;
                }
                prev_ec = i;
            }
            if (cluster && r_lo <= last_ec && last_ec < r_hi && r_lo <= first_young) {
                /* Cluster suffix pick (r10-crepl): window must cover through last_ec and start at or before
                 * first_young so replicas can renumber new_EC and trailing Y strictly above remaining .ec parts. */
                size_t end = last_ec + 1;
                size_t start = last_ec;
                uint64_t sum = part_data_bytes(db->parts[last_ec]);
                if (sum <= max_bytes) {
                    while (start > r_lo && end - start < limit) {
                        uint64_t sz = part_data_bytes(db->parts[start - 1]);
                        if (sz > max_bytes - sum)
                            break;
                        sum += sz;
                        start--;
                    }
                    size_t ec_in = 0;
                    for (size_t j = start; j < end; j++)
                        ec_in += part_is_ec(db->parts[j]) ? 1 : 0;
                    if (start <= first_young && ec_in >= 2) {
                        while (end < r_hi && end - start < limit) {
                            uint64_t sz = part_data_bytes(db->parts[end]);
                            if (sz > max_bytes - sum)
                                break;
                            sum += sz;
                            end++;
                        }
                        if (1 + (hi_i - end) <= MK_FILES_MAX) {
                            pick_lo = start;
                            pick_hi = end;
                        }
                    }
                }
            }
            if (has_tombs && run_has_ec_tombs(db->parts, r_lo, r_hi) &&
                (!cluster || (r_lo <= last_ec && last_ec < r_hi && r_lo <= first_young))) {
                nruns++;
                ncand += r_hi - r_lo;
            }
        }
        if (ncomb > obj_max && pick_lo != SIZE_MAX) {
            size_t n = pick_hi - pick_lo;
            for (size_t i = 0; i < n; i++) {
                sel[i] = db->parts[pick_lo + i];
                part_ref(sel[i]);
            }
            pthread_mutex_unlock(&db->lock);
            *key = k;
            return n;
        }
    }

    /* Snapshot candidate runs for Trigger 2 so tombstone sorting and granule walks run outside db->lock. */
    size_t got_runs = 0, got_parts = 0;
    if (nruns > 0) {
        cand_parts = malloc(ncand * sizeof *cand_parts);
        runs = malloc(nruns * sizeof *runs);
        if (cand_parts && runs) {
            for (size_t a = 0; a < db->nparts && got_runs < nruns;) {
                size_t b = a + 1;
                int64_t k = db->parts[a]->partition;
                while (b < db->nparts && db->parts[b]->partition == k)
                    b++;
                size_t lo_i = a, hi_i = b;
                a = b;
                if (hi_i - lo_i < 2 || partition_dropping(db, k) || failed_recently(&rfail, k, now) ||
                    eckeep_key_pending(db, k))
                    continue;
                if (cluster && expires_within(db, lo_i, hi_i, now, margin))
                    continue;
                bool blocked = false, has_ec = false, has_tombs = false;
                size_t first_young = hi_i, last_ec = lo_i;
                for (size_t i = lo_i; i < hi_i; i++) {
                    const part *p = db->parts[i];
                    blocked |= p->settling || atomic_load(&p->damaged) || (cluster && p->merging);
                    if (part_is_real_ec(p)) {
                        has_ec = true;
                        last_ec = i;
                    } else if (first_young == hi_i) {
                        first_young = i;
                    }
                    has_tombs |= p->nt > 0;
                }
                if (blocked || !has_ec || !has_tombs)
                    continue;
                for (size_t r = lo_i; r < hi_i && got_runs < nruns;) {
                    while (r < hi_i && !reencodeable(db->parts[r]))
                        r++;
                    size_t r_lo = r;
                    while (r < hi_i && reencodeable(db->parts[r]))
                        r++;
                    size_t r_hi = r;
                    size_t rlen = r_hi - r_lo;
                    if (run_has_ec_tombs(db->parts, r_lo, r_hi) &&
                        (!cluster || (r_lo <= last_ec && last_ec < r_hi && r_lo <= first_young)) &&
                        got_parts + rlen <= ncand) {
                        runs[got_runs++] = (reenc_run){
                            .key = k,
                            .off = got_parts,
                            .len = rlen,
                            .min_hi = cluster ? (last_ec - r_lo + 1) : 0,
                            .max_lo = cluster ? (first_young >= r_hi ? rlen : first_young - r_lo) : SIZE_MAX,
                            .tail_after = hi_i - r_hi,
                        };
                        for (size_t i = r_lo; i < r_hi; i++) {
                            part_ref(db->parts[i]);
                            cand_parts[got_parts++] = db->parts[i];
                        }
                    }
                }
            }
        }
    }
    pthread_mutex_unlock(&db->lock);

    /* Trigger 2 (E6): tombstones in newer combinable parts covering > 10% of combinable .ec objects' rows. */
    size_t picked = 0;
    for (size_t ri = 0; ri < got_runs; ri++) {
        size_t wlo = 0, whi = 0;
        part *const *rp = cand_parts + runs[ri].off;
        if (pick_tomb_window(rp, runs[ri].len, limit, max_bytes, tomb_pct, &wlo, &whi)) {
            if (cluster) {
                if (wlo > runs[ri].max_lo)
                    wlo = runs[ri].max_lo;
                if (whi < runs[ri].min_hi)
                    whi = runs[ri].min_hi;
                if (!span_fits(rp, wlo, whi - 1, limit, max_bytes) ||
                    1 + (runs[ri].len - whi) + runs[ri].tail_after > MK_FILES_MAX)
                    continue;
            }
            picked = whi - wlo;
            for (size_t i = 0; i < picked; i++) {
                sel[i] = cand_parts[runs[ri].off + wlo + i];
                cand_parts[runs[ri].off + wlo + i] = NULL; /* reference transferred to caller */
            }
            *key = runs[ri].key;
            break;
        }
    }
    for (size_t i = 0; i < got_parts; i++)
        if (cand_parts[i])
            part_unref(cand_parts[i]);
    free(cand_parts);
    free(runs);
    if (picked > 0 || !atomic_load_explicit(&db->has_summary, memory_order_acquire))
        return picked;

    /* Trigger 3 (D4, docs/design-lossy.md §7.3): settled .ec partitions holding raw (non-GT_SUMMARY) granules
     * eligible for summarization past sum_horizon. Allows single-.ec-part keys (hi_i - lo_i >= 1).
     * Throttled to once per second when nothing is due, and cached per part via (sum_gen, sum_next_ms).
     * Lock order: flush_lock > db->lock > buf_lock > lossy_rw. */
    struct timespec smono;
    clock_gettime(CLOCK_MONOTONIC, &smono);
    int64_t smono_ms = (int64_t)smono.tv_sec * 1000 + smono.tv_nsec / 1000000;
    pthread_mutex_lock(&ps->pmu);
    int64_t prev_scan = ps->last_sum_scan_ms;
    pthread_mutex_unlock(&ps->pmu);
    if (prev_scan != 0 && smono_ms >= prev_scan && smono_ms - prev_scan < 1000)
        return 0;
    uint32_t cur_gen = atomic_load_explicit(&db->sum_gen, memory_order_acquire);

    pthread_mutex_lock(&db->flush_lock);
    cls_wtail_sort_listed(db);
    pthread_mutex_lock(&db->lock);
    pthread_mutex_lock(&ps->pmu);
    rfail = ps->rfail;
    pthread_mutex_unlock(&ps->pmu);
    for (size_t a = 0; a < db->nparts && picked == 0;) {
        size_t b = a + 1;
        int64_t k = db->parts[a]->partition;
        while (b < db->nparts && db->parts[b]->partition == k)
            b++;
        size_t lo_i = a, hi_i = b;
        a = b;
        if (partition_dropping(db, k) || failed_recently(&rfail, k, now) || eckeep_key_pending(db, k))
            continue;
        if (cluster && expires_within(db, lo_i, hi_i, now, margin))
            continue;
        bool blocked = false, has_ec = false, any_due = false;
        size_t first_young = hi_i, last_ec = lo_i;
        for (size_t i = lo_i; i < hi_i; i++) {
            const part *p = db->parts[i];
            blocked |= p->settling || atomic_load(&p->damaged) || (cluster && p->merging);
            if (p->sum_gen != cur_gen || now >= p->sum_next_ms)
                any_due = true;
            if (part_is_real_ec(p)) {
                has_ec = true;
                last_ec = i;
            } else if (first_young == hi_i) {
                first_young = i;
            }
        }
        if (blocked || !has_ec || !any_due)
            continue;
        for (size_t r = lo_i; r < hi_i && picked == 0;) {
            while (r < hi_i && !reencodeable(db->parts[r]))
                r++;
            size_t r_lo = r;
            while (r < hi_i && reencodeable(db->parts[r]))
                r++;
            size_t r_hi = r;
            if (r_lo == r_hi)
                continue;
            if (cluster && !(r_lo <= last_ec && last_ec < r_hi && r_lo <= first_young))
                continue;
            size_t wlo = SIZE_MAX, whi = 0;
            sum_sel_plan sp = {0};
            if (cluster) {
                size_t start = r_lo;
                size_t end = last_ec + 1;
                if (end - start <= limit && span_fits(db->parts, start, end - 1, limit, max_bytes)) {
                    uint64_t sum = 0;
                    for (size_t j = start; j < end; j++)
                        sum += part_data_bytes(db->parts[j]);
                    while (end < r_hi && end - start < limit) {
                        uint64_t sz = part_data_bytes(db->parts[end]);
                        if (sz > max_bytes - sum)
                            break;
                        sum += sz;
                        end++;
                    }
                    if (start == lo_i && end == hi_i && 1 + (hi_i - end) <= MK_FILES_MAX) {
                        bool span_due = false;
                        for (size_t j = start; j < end; j++)
                            if (db->parts[j]->sum_gen != cur_gen || now >= db->parts[j]->sum_next_ms)
                                span_due = true;
                        if (span_due) {
                            bool elig = false;
                            if (sum_build_plan_for_parts_locked(db, db->parts + start, end - start, now, &sp, &elig) ==
                                    0 &&
                                elig) {
                                bool sw = false;
                                if (!sum_key_is_open_locked(db, db->parts + start, end - start, now, &sp, &sw)) {
                                    wlo = start;
                                    whi = end;
                                }
                            }
                            sum_sel_plan_free(&sp);
                        }
                    }
                }
            } else {
                for (size_t i = r_lo; i < r_hi && wlo == SIZE_MAX; i++) {
                    if (!part_is_real_ec(db->parts[i]))
                        continue;
                    if (db->parts[i]->sum_gen == cur_gen && now < db->parts[i]->sum_next_ms)
                        continue;
                    bool elig = false;
                    if (sum_build_plan_for_parts_locked(db, db->parts + i, 1, now, &sp, &elig) == 0 && elig) {
                        size_t start = i, end = i + 1;
                        uint64_t sum = part_data_bytes(db->parts[i]);
                        if (sum <= max_bytes) {
                            while (end < r_hi && end - start < limit) {
                                uint64_t sz = part_data_bytes(db->parts[end]);
                                if (sz > max_bytes - sum)
                                    break;
                                sum += sz;
                                end++;
                            }
                            while (start > r_lo && end - start < limit) {
                                uint64_t sz = part_data_bytes(db->parts[start - 1]);
                                if (sz > max_bytes - sum)
                                    break;
                                sum += sz;
                                start--;
                            }
                            sum_sel_plan_free(&sp);
                            bool elig2 = false;
                            if (start == lo_i && end == hi_i &&
                                sum_build_plan_for_parts_locked(db, db->parts + start, end - start, now, &sp, &elig2) ==
                                    0 &&
                                elig2) {
                                bool sw = false;
                                if (!sum_key_is_open_locked(db, db->parts + start, end - start, now, &sp, &sw)) {
                                    wlo = start;
                                    whi = end;
                                }
                            }
                        }
                    }
                    sum_sel_plan_free(&sp);
                }
            }
            if (wlo != SIZE_MAX) {
                picked = whi - wlo;
                for (size_t i = 0; i < picked; i++) {
                    sel[i] = db->parts[wlo + i];
                    part_ref(sel[i]);
                }
                *key = k;
            }
        }
    }
    pthread_mutex_unlock(&db->lock);
    pthread_mutex_unlock(&db->flush_lock);
    pthread_mutex_lock(&ps->pmu);
    ps->last_sum_scan_ms = picked > 0 ? 0 : smono_ms;
    pthread_mutex_unlock(&ps->pmu);
    return picked;
}
