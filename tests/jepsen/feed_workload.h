/* SPDX-License-Identifier: AGPL-3.0-only */
/* Jepsen change-feed workload and checker (docs/design-cdc.md §6.3, F8):
 *
 * Uses the kv writer clients (unique write ids, small/large inserts, deletes, replaces, nulls, reads and latest) while
 * four feed consumers run across every fault (kill, power with CRASHFS_TEAR, pause, eio, and --auth):
 *   1. Live cursor consumer (`fwl_live`): stays up across faults, reconnecting from its last received position, records
 *      every delivered event's compact digest for determinism/durability verification, and saves POS cursors.
 *   2. Restarted cursor consumer (`fwl_restarted`): periodically disconnects and reconnects from random older saved POS
 *      cursors; verifies event determinism against `fwl_live` (same event number, kind, series, row count and digest)
 *      and verifies that cursors trimmed past retention get TSDB_ERR_FEED_GONE (never a silent gap).
 *   3. Durable slot consumer (`fwl_slot`, slot "jepsen.slot_main"): created before writers start with a generous cap;
 *      subscribes via tsdbc_feed_slot, advances at POS frames on a control connection, must never get FEED_GONE, records
 *      every deduplicated event for checks 1/2/6 and for F21 cross-series shuffle + per-key dedup, and must match
 *      `final[]` / `fnull[]` at the end.
 *   4. Capped-slot resync consumer (`fwl_resync`, slot "jepsen.slot_cap"): created before writers start with a tiny cap
 *      (max_age_s=2, max_bytes=64 KiB), pauses advancing so the cleaner invalidates it, verifies TSDB_ERR_FEED_GONE with
 *      TSDB_FEED_END_SLOT_INVALID, runs F20 resync while writers are live (RESET -> full snapshot query -> subscribe
 *      observing TSDB_FEED_EV_SLOT_RESYNCING -> advance RESYNCED -> stream to end), and must match `final[]` / `fnull[]`.
 *
 * Checker verifies §6.3 invariants:
 *   1. No gap: every acknowledged insert/replace write that must survive (`!may_lose[w]`) appears with its exact row
 *      count in the durable slot stream (absent an FNO-tear feed_id reset), and all consumer models match `final[]`.
 *   2. No phantom: every non-null row in the feed belongs to a write that began on that series/key and never to ST_FAIL.
 *   3. Durability: after any server restart, FEED_INFO head never drops below an event already delivered before the crash.
 *   4. State equality: live (if never gone/reset), durable slot, resynced slot, and F21 shuffled-per-key-dedup
 *      models all equal `final[]` / `fnull[]`.
 *   5. Determinism and order: event numbers strictly increase per stream; every redelivered or restarted event matches
 *      its first delivery bit-for-bit.
 *   6. No forwarding of merges: no write emits more rows than it wrote (or partial rows) in the deduplicated stream.
 *   7. Lag bound & F20 resync: slot_main never gets FEED_GONE; slot_cap trips SLOT_INVALID -> FEED_GONE -> RESYNCING ->
 *      RESYNCED -> final equality; old trimmed cursors get FEED_GONE. */
#ifndef TSDB_JEPSEN_FEED_WORKLOAD_H
#define TSDB_JEPSEN_FEED_WORKLOAD_H

#include <inttypes.h>
#include <math.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define FWL_SLOT_MAIN "jepsen.slot_main"
#define FWL_SLOT_CAP "jepsen.slot_cap"
#define FWL_SAVED_POS_MAX 256
#define FWL_SEEN_FIDS_MAX 64
#define FWL_FEED_TIMEOUT_MS 15000

typedef struct fwl_ev_rec {
    uint64_t event;
    uint32_t check;
    uint8_t kind;
    uint8_t series; /* 0..NSERIES-1, or 0xff for non-series */
    uint32_t n;
    uint64_t digest;
} fwl_ev_rec;

/* Compact copy of an applied event for F21 cross-series shuffle + per-key dedup replay. */
typedef struct fwl_replay_ev {
    uint64_t feed_id;
    uint64_t event;
    uint8_t kind;   /* TSDB_FEED_ROWS or TSDB_FEED_DELETE */
    uint8_t series; /* 0..NSERIES-1 */
    uint32_t n;     /* ROWS: number of entries in keys/vals/nulls */
    int64_t start, end; /* DELETE */
    uint32_t *keys;
    uint32_t *vals;
    uint8_t *nulls;
} fwl_replay_ev;

typedef struct fwl_state {
    uint64_t feed_id; /* latest active feed_id, guarded by log_mu */
    uint64_t seen_fids[FWL_SEEN_FIDS_MAX]; /* ordered history of observed feed_ids, guarded by log_mu */
    size_t nseen_fids;
    tsdb_feed_cursor init_cur;
    uint64_t fno_torn_resets; /* legitimate feed_id rotations after CRASHFS_TEAR tore FNO */
    bool final_cut_rotated;   /* final clean server's feed_id rotated after fwl_join */

    /* Shared first-delivery event log (written by live & slot consumers, verified by restarted & redeliveries). */
    pthread_mutex_t log_mu;
    fwl_ev_rec *log;
    size_t nlog, cap_log;

    /* Saved POS cursors from live consumer for restarted consumer. */
    tsdb_feed_cursor saved_pos[FWL_SAVED_POS_MAX];
    size_t nsaved_pos;
    size_t saved_pos_wr;

    /* Consumer 1: live cursor consumer. */
    uint32_t *live_model;
    uint8_t *live_null;
    tsdb_feed_cursor live_cur;
    uint64_t live_fid;
    bool live_has_cur;
    uint64_t live_high_ev;
    uint64_t live_events;
    uint64_t live_gone_resyncs;
    bool live_model_valid;

    /* Consumer 2: restarted older-cursor consumer. */
    uint64_t rest_sessions;
    uint64_t rest_events;
    uint64_t rest_checked;
    uint64_t rest_gone;

    /* Consumer 3: durable slot consumer (slot_main). */
    uint32_t *slot_model;
    uint8_t *slot_null;
    uint64_t slot_fid;
    uint64_t slot_high_ev;
    uint64_t slot_events;
    uint64_t slot_del_events;
    uint64_t slot_ret_events;
    uint64_t slot_null_rows;
    uint64_t slot_advances;
    uint64_t slot_gone_errs;
    uint64_t slot_reset_resyncs;
    bool slot_model_valid;
    fwl_replay_ev *replay;
    size_t nreplay, cap_replay;
    uint32_t *seen_rows; /* indexed by write id 0..max_ops-1 */

    /* Consumer 4: tiny-cap slot resync consumer (slot_cap). */
    uint32_t *resync_model;
    uint8_t *resync_null;
    uint64_t resync_fid;
    uint64_t resync_high_ev;
    uint64_t resync_events;
    uint64_t resync_invalid_gone;
    uint64_t resync_saw_flag;
    uint64_t resync_completed;
    bool resync_model_valid;

    /* Violations recorded during streaming (reported cleanly in fwl_check). */
    pthread_mutex_t err_mu;
    int stream_violations;
    char first_err[512];

    /* Thread handles */
    pthread_t th_live, th_rest, th_slot, th_resync;
    bool started;
    bool initialized;
} fwl_state;

static fwl_state fwl;

static void fwl_note_violation(const char *fmt, ...)
{
    pthread_mutex_lock(&fwl.err_mu);
    if (fwl.stream_violations < 20) {
        va_list ap;
        va_start(ap, fmt);
        char buf[512];
        vsnprintf(buf, sizeof buf, fmt, ap);
        va_end(ap);
        if (!fwl.first_err[0])
            snprintf(fwl.first_err, sizeof fwl.first_err, "%s", buf);
        fprintf(stderr, "  feed: %s\n", buf);
    }
    fwl.stream_violations++;
    pthread_mutex_unlock(&fwl.err_mu);
}

/* Count legitimate FNO-tear feed_id rotation log lines in slogpath (docs/design-cdc.md §2.1, src/feed.c). */
static size_t fwl_fno_tear_count(void)
{
    FILE *f = fopen(slogpath, "r");
    if (!f)
        return 0;
    char line[512];
    size_t n = 0;
    while (fgets(line, sizeof line, f)) {
        if (strstr(line, "FNO was torn: the change feed has a new feed_id"))
            n++;
    }
    fclose(f);
    return n;
}

static uint64_t fwl_get_feed_id(void)
{
    pthread_mutex_lock(&fwl.log_mu);
    uint64_t id = fwl.feed_id;
    pthread_mutex_unlock(&fwl.log_mu);
    return id;
}

/* True if a FEED_RESET on a cursor/slot bound to `used_fid` is excused by an observed or logged FNO tear. */
static bool fwl_reset_excused(uint64_t used_fid)
{
    pthread_mutex_lock(&fwl.log_mu);
    uint64_t cur = fwl.feed_id;
    size_t nseen = fwl.nseen_fids;
    pthread_mutex_unlock(&fwl.log_mu);
    if (used_fid && cur && used_fid != cur)
        return true; /* cursor/slot still bound to an earlier retired feed_id */
    return nseen > 0 && fwl_fno_tear_count() >= nseen;
}

/* Validate or accept a feed_id observed from the server.
 * Ignores already-retired feed_ids (preventing concurrent backwards ping-pong) and accepts a brand new feed_id
 * only when slogpath has at least as many "FNO was torn" rotations as previously seen feed_ids. */
static bool fwl_observe_feed_id(const char *who, uint64_t fid)
{
    if (!fid)
        return false;
    pthread_mutex_lock(&fwl.log_mu);
    for (size_t i = 0; i < fwl.nseen_fids; i++) {
        if (fwl.seen_fids[i] == fid) {
            /* Either the current feed_id or an already-retired one from an in-flight pre-cut frame: ignore. */
            pthread_mutex_unlock(&fwl.log_mu);
            return false;
        }
    }
    if (fwl.nseen_fids == 0) {
        fwl.seen_fids[fwl.nseen_fids++] = fid;
        fwl.feed_id = fid;
        pthread_mutex_unlock(&fwl.log_mu);
        return false;
    }
    uint64_t old = fwl.feed_id;
    size_t nseen = fwl.nseen_fids;
    pthread_mutex_unlock(&fwl.log_mu);

    size_t tears = fwl_fno_tear_count();
    pthread_mutex_lock(&fwl.log_mu);
    /* Re-check in case another thread already recorded `fid` while we scanned slogpath. */
    for (size_t i = 0; i < fwl.nseen_fids; i++) {
        if (fwl.seen_fids[i] == fid) {
            pthread_mutex_unlock(&fwl.log_mu);
            return false;
        }
    }
    if (tears >= nseen) {
        if (fwl.nseen_fids < FWL_SEEN_FIDS_MAX)
            fwl.seen_fids[fwl.nseen_fids++] = fid;
        fwl.feed_id = fid;
        fwl.fno_torn_resets++;
        fwl.nlog = 0;
        fwl.nsaved_pos = 0;
        fwl.saved_pos_wr = 0;
        pthread_mutex_unlock(&fwl.log_mu);
        return true;
    }
    pthread_mutex_unlock(&fwl.log_mu);
    fwl_note_violation("%s: unexpected feed_id change %" PRIu64 " -> %" PRIu64 " (tears=%zu < seen=%zu)", who, old, fid,
                       tears, nseen);
    return false;
}

static void fwl_check_stream_rc(const char *who, int rc, int end_status, bool allow_gone, uint64_t used_fid)
{
    int errs[2] = {end_status, rc};
    for (int i = 0; i < 2; i++) {
        int e = errs[i];
        if (e == 0 || e == TSDB_ERR_STOPPED || e == TSDB_ERR_IO || e == TSDB_ERR_UNAVAILABLE)
            continue;
        if (e == TSDB_ERR_FEED_GONE && allow_gone)
            continue;
        if (e == TSDB_ERR_FEED_RESET && fwl_reset_excused(used_fid))
            continue;
        fwl_note_violation("%s: unexpected stream error %s (rc=%d end=%d)", who, tsdbc_strerror(e), rc, end_status);
        return;
    }
}

static int fwl_series_idx(tsdb_sid sid)
{
    for (int s = 0; s < nseries; s++)
        if (ids[s] == sid)
            return s;
    return -1;
}

static uint64_t fwl_hash_u64(uint64_t h, uint64_t v)
{
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
    return h;
}

static uint64_t fwl_event_digest(const tsdb_feed_event *ev)
{
    uint64_t h = 0xcbf29ce484222325ULL;
    h = fwl_hash_u64(h, (uint64_t)(uint32_t)ev->kind);
    h = fwl_hash_u64(h, (uint64_t)(uint32_t)ev->origin);
    h = fwl_hash_u64(h, (uint64_t)ev->series);
    h = fwl_hash_u64(h, ev->event);
    h = fwl_hash_u64(h, ev->group_last);
    if (ev->kind == TSDB_FEED_ROWS) {
        h = fwl_hash_u64(h, (uint64_t)ev->n);
        const float *fv = (const float *)ev->values.values;
        for (size_t i = 0; i < ev->n; i++) {
            bool is_null = ev->values.valid != NULL && ((ev->values.valid[i >> 3] & (1u << (i & 7))) == 0);
            uint32_t bits = TSDB_NULL_F32_BITS;
            if (!is_null && fv) {
                if (isnan(fv[i]))
                    is_null = true;
                else
                    memcpy(&bits, &fv[i], 4);
            }
            h = fwl_hash_u64(h, (uint64_t)ev->ts[i]);
            h = fwl_hash_u64(h, is_null ? 0xffffffff00000001ULL : (uint64_t)bits);
        }
    } else if (ev->kind == TSDB_FEED_DELETE) {
        h = fwl_hash_u64(h, (uint64_t)ev->start);
        h = fwl_hash_u64(h, (uint64_t)ev->end);
    } else if (ev->kind == TSDB_FEED_DROP) {
        h = fwl_hash_u64(h, (uint64_t)ev->end);
    } else if (ev->kind == TSDB_FEED_RETENTION) {
        h = fwl_hash_u64(h, (uint64_t)ev->limit_ms);
    }
    return h;
}

/* Binary search in fwl.log (sorted by event). Sets *ins_at to insertion position if not found. Caller holds fwl.log_mu. */
static ssize_t fwl_log_find_locked(uint64_t event, size_t *ins_at)
{
    size_t lo = 0, hi = fwl.nlog;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (fwl.log[mid].event < event)
            lo = mid + 1;
        else if (fwl.log[mid].event > event)
            hi = mid;
        else
            return (ssize_t)mid;
    }
    if (ins_at)
        *ins_at = lo;
    return -1;
}

/* Record or verify an event against the first-delivery log (checks 3 & 5). */
static void fwl_log_record_or_check(const char *who, const tsdb_feed_event *ev, bool allow_insert)
{
    int s = fwl_series_idx(ev->series);
    fwl_ev_rec rec = {
        .event = ev->event,
        .check = ev->check,
        .kind = (uint8_t)ev->kind,
        .series = s >= 0 ? (uint8_t)s : 0xff,
        .n = (uint32_t)ev->n,
        .digest = fwl_event_digest(ev),
    };
    pthread_mutex_lock(&fwl.log_mu);
    if (ev->feed_id && fwl.feed_id && ev->feed_id != fwl.feed_id) {
        pthread_mutex_unlock(&fwl.log_mu);
        return; /* event from a pre-FNO-tear generation; feed_id rotation is validated by fwl_observe_feed_id */
    }
    size_t ins = 0;
    ssize_t idx = fwl_log_find_locked(ev->event, &ins);
    if (idx >= 0) {
        const fwl_ev_rec *old = &fwl.log[idx];
        if (old->kind != rec.kind || old->series != rec.series || old->n != rec.n || old->digest != rec.digest ||
            old->check != rec.check) {
            fwl_note_violation("%s: event %" PRIu64 " changed across deliveries (kind %u->%u series %u->%u n %u->%u "
                               "digest %016" PRIx64 "->%016" PRIx64 " check %08x->%08x)",
                               who, ev->event, old->kind, rec.kind, old->series, rec.series, old->n, rec.n,
                               old->digest, rec.digest, old->check, rec.check);
        }
    } else if (allow_insert) {
        if (fwl.nlog == fwl.cap_log) {
            size_t ncap = fwl.cap_log ? fwl.cap_log * 2 : 16384;
            fwl_ev_rec *np = realloc(fwl.log, ncap * sizeof *np);
            if (np) {
                fwl.log = np;
                fwl.cap_log = ncap;
            }
        }
        if (fwl.nlog < fwl.cap_log) {
            if (ins < fwl.nlog)
                memmove(&fwl.log[ins + 1], &fwl.log[ins], (fwl.nlog - ins) * sizeof *fwl.log);
            fwl.log[ins] = rec;
            fwl.nlog++;
        }
    }
    pthread_mutex_unlock(&fwl.log_mu);
}

static void fwl_save_pos(const tsdb_feed_cursor *cur)
{
    if (!cur || cur->feed_id == 0)
        return;
    pthread_mutex_lock(&fwl.log_mu);
    if (fwl.feed_id && cur->feed_id != fwl.feed_id) {
        pthread_mutex_unlock(&fwl.log_mu);
        return;
    }
    if (fwl.nsaved_pos == 0 ||
        fwl.saved_pos[(fwl.saved_pos_wr + FWL_SAVED_POS_MAX - 1) % FWL_SAVED_POS_MAX].event != cur->event) {
        fwl.saved_pos[fwl.saved_pos_wr] = *cur;
        fwl.saved_pos_wr = (fwl.saved_pos_wr + 1) % FWL_SAVED_POS_MAX;
        if (fwl.nsaved_pos < FWL_SAVED_POS_MAX)
            fwl.nsaved_pos++;
    }
    pthread_mutex_unlock(&fwl.log_mu);
}

static bool fwl_pick_saved_pos(uint64_t rng, tsdb_feed_cursor *out)
{
    pthread_mutex_lock(&fwl.log_mu);
    if (fwl.nsaved_pos == 0) {
        pthread_mutex_unlock(&fwl.log_mu);
        return false;
    }
    /* Bias occasionally toward the ring buffer's oldest saved POS to exercise FEED_GONE once cleaner advances. */
    size_t oldest = fwl.nsaved_pos < FWL_SAVED_POS_MAX ? 0 : fwl.saved_pos_wr;
    size_t idx = (rng % 5 == 0) ? oldest : (size_t)(rng % fwl.nsaved_pos);
    *out = fwl.saved_pos[idx];
    pthread_mutex_unlock(&fwl.log_mu);
    return true;
}

static void fwl_apply_to_model(const char *who, uint32_t *model, uint8_t *mnull, const tsdb_feed_event *ev,
                               bool record_slot_stats)
{
    if (ev->kind == TSDB_FEED_ROWS) {
        int s = fwl_series_idx(ev->series);
        if (s < 0)
            return;
        if (ev->value_type != TSDB_FLOAT32) {
            fwl_note_violation("%s: unexpected value_type %d on series %d", who, ev->value_type, s);
            return;
        }
        const float *fv = (const float *)ev->values.values;
        uint32_t *rkeys = NULL, *rvals = NULL;
        uint8_t *rnulls = NULL;
        if (record_slot_stats && ev->n > 0) {
            rkeys = malloc(ev->n * sizeof *rkeys);
            rvals = malloc(ev->n * sizeof *rvals);
            rnulls = malloc(ev->n * sizeof *rnulls);
        }
        uint32_t rn = 0;
        for (size_t i = 0; i < ev->n; i++) {
            int64_t k = ts_key(s, ev->ts[i]);
            if (k < 0) {
                fwl_note_violation("%s: stray row at ts %" PRId64 " on series %d", who, ev->ts[i], s);
                continue;
            }
            bool is_null = ev->values.valid != NULL && ((ev->values.valid[i >> 3] & (1u << (i & 7))) == 0);
            uint32_t w = 0;
            if (!is_null && fv) {
                if (isnan(fv[i]))
                    is_null = true;
                else
                    w = (uint32_t)fv[i];
            }
            model[koff[s] + (size_t)k] = is_null ? 0 : w;
            mnull[koff[s] + (size_t)k] = is_null ? 1 : 0;
            if (record_slot_stats) {
                if (is_null) {
                    fwl.slot_null_rows++;
                } else {
                    if (w == 0 || w >= max_ops) {
                        fwl_note_violation("%s: phantom write id %u at series %d key %" PRId64, who, w, s, k);
                    } else {
                        fwl.seen_rows[w]++;
                    }
                }
                if (rkeys && rvals && rnulls) {
                    rkeys[rn] = (uint32_t)k;
                    rvals[rn] = is_null ? 0 : w;
                    rnulls[rn] = is_null ? 1 : 0;
                    rn++;
                }
            }
        }
        if (record_slot_stats) {
            if (ev->n > 0 && (!rkeys || !rvals || !rnulls)) {
                free(rkeys);
                free(rvals);
                free(rnulls);
                fwl_note_violation("%s: out of memory recording replay event", who);
                return;
            }
            if (fwl.nreplay == fwl.cap_replay) {
                size_t ncap = fwl.cap_replay ? fwl.cap_replay * 2 : 16384;
                fwl_replay_ev *np = realloc(fwl.replay, ncap * sizeof *np);
                if (np) {
                    fwl.replay = np;
                    fwl.cap_replay = ncap;
                }
            }
            if (fwl.nreplay < fwl.cap_replay) {
                fwl.replay[fwl.nreplay++] = (fwl_replay_ev){
                    .feed_id = ev->feed_id,
                    .event = ev->event,
                    .kind = TSDB_FEED_ROWS,
                    .series = (uint8_t)s,
                    .n = rn,
                    .keys = rkeys,
                    .vals = rvals,
                    .nulls = rnulls,
                };
            } else {
                free(rkeys);
                free(rvals);
                free(rnulls);
                fwl_note_violation("%s: out of memory growing replay log", who);
            }
        }
    } else if (ev->kind == TSDB_FEED_DELETE) {
        int s = fwl_series_idx(ev->series);
        if (s < 0)
            return;
        for (uint32_t k = 0; k < nkeys[s]; k++) {
            int64_t t = key_ts(s, k);
            if (t >= ev->start && t < ev->end) {
                model[koff[s] + k] = 0;
                mnull[koff[s] + k] = 0;
            }
        }
        if (record_slot_stats) {
            fwl.slot_del_events++;
            if (fwl.nreplay == fwl.cap_replay) {
                size_t ncap = fwl.cap_replay ? fwl.cap_replay * 2 : 16384;
                fwl_replay_ev *np = realloc(fwl.replay, ncap * sizeof *np);
                if (np) {
                    fwl.replay = np;
                    fwl.cap_replay = ncap;
                }
            }
            if (fwl.nreplay < fwl.cap_replay) {
                fwl.replay[fwl.nreplay++] = (fwl_replay_ev){
                    .feed_id = ev->feed_id,
                    .event = ev->event,
                    .kind = TSDB_FEED_DELETE,
                    .series = (uint8_t)s,
                    .start = ev->start,
                    .end = ev->end,
                };
            } else {
                fwl_note_violation("%s: out of memory growing replay log", who);
            }
        }
    } else if (ev->kind == TSDB_FEED_DROP) {
        for (int s = 0; s < nseries; s++) {
            for (uint32_t k = 0; k < nkeys[s]; k++) {
                if (key_ts(s, k) < ev->end) {
                    model[koff[s] + k] = 0;
                    mnull[koff[s] + k] = 0;
                }
            }
        }
    } else if (ev->kind == TSDB_FEED_RETENTION && record_slot_stats) {
        fwl.slot_ret_events++;
    }
}

/* Connect helper with optional server PID pinning (`require_pid > 0`).
 * When `!allow_after_stop && require_pid == 0`, retries until `stop || hung_flag` (like connect_retry()). */
static tsdbc *fwl_connect_ex(bool allow_after_stop, bool is_ctl, bool is_admin, pid_t require_pid, pid_t *out_pid)
{
    char root_pw[PATH_MAX];
    if (is_admin && auth)
        snprintf(root_pw, sizeof root_pw, "%s.root.pw", dir);
    for (int tries = 0;; tries++) {
        int p = atomic_load(&port);
        pid_t pid = atomic_load(&server_pid);
        if (require_pid > 0 && pid != require_pid)
            return NULL;
        tsdbc *c = NULL;
        int rc = -1;
        if (is_admin && auth) {
            tsdbc_options o = {.user = "root", .password_file = root_pw, .connect_ms = 0, .require_auth = true};
            if (p > 0 && pid > 0 && tsdbc_connect_opts("127.0.0.1", p, &o, &c) == 0) {
                if (th_owns_port(pid, p) && (require_pid <= 0 || pid == require_pid)) {
                    tsdbc_set_retry(c, 0);
                    tsdbc_set_timeout(c, req_deadline_s * 1000);
                    rc = 0;
                } else {
                    tsdbc_close(c);
                    c = NULL;
                }
            }
        } else {
            if (connect_own(p, pid, &c) == 0) {
                if (require_pid <= 0 || pid == require_pid) {
                    if (!is_ctl)
                        tsdbc_set_timeout(c, FWL_FEED_TIMEOUT_MS);
                    rc = 0;
                } else {
                    tsdbc_close(c);
                    c = NULL;
                }
            }
        }
        if (rc == 0) {
            if (out_pid)
                *out_pid = pid;
            return c;
        }
        if (atomic_load(&hung_flag))
            return NULL;
        if (require_pid > 0 && tries >= 200)
            return NULL;
        if (allow_after_stop) {
            if (tries >= 2000)
                return NULL;
        } else if (atomic_load(&stop)) {
            return NULL;
        }
        usleep(5000);
    }
}

static tsdbc *fwl_connect(bool allow_after_stop)
{
    return fwl_connect_ex(allow_after_stop, false, false, 0, NULL);
}

static tsdbc *fwl_connect_ctl(bool allow_after_stop)
{
    return fwl_connect_ex(allow_after_stop, true, false, 0, NULL);
}

static tsdbc *fwl_connect_admin(bool allow_after_stop)
{
    return fwl_connect_ex(allow_after_stop, true, true, 0, NULL);
}

/* Query full snapshot of all NSERIES into (model, mnull) for F20 resync. */
static int fwl_snapshot_into(tsdbc *c, uint32_t *model, uint8_t *mnull)
{
    uint32_t *tmp_m = calloc(koff[nseries], sizeof *tmp_m);
    uint8_t *tmp_n = calloc(koff[nseries], 1);
    if (!tmp_m || !tmp_n) {
        free(tmp_m);
        free(tmp_n);
        return TSDB_ERR_NOMEM;
    }
    for (int s = 0; s < nseries; s++) {
        tsdb_points p;
        memset(&p, 0, sizeof p);
        int rc = REQ("feed resync snapshot", tsdbc_query_points(c, ids[s], INT64_MIN, INT64_MAX, &p));
        if (rc != 0) {
            free(tmp_m);
            free(tmp_n);
            return rc;
        }
        for (size_t i = 0; i < p.n; i++) {
            int64_t k = ts_key(s, p.ts[i]);
            if (k >= 0) {
                tmp_m[koff[s] + (size_t)k] = isnan(p.values[i]) ? 0 : (uint32_t)p.values[i];
                tmp_n[koff[s] + (size_t)k] = isnan(p.values[i]) ? 1 : 0;
            }
        }
        free(p.ts);
        free(p.values);
    }
    memcpy(model, tmp_m, koff[nseries] * sizeof *model);
    memcpy(mnull, tmp_n, koff[nseries]);
    free(tmp_m);
    free(tmp_n);
    return 0;
}

/* Check durability (Check 3): server's FEED_INFO head must never drop below an event already delivered. */
static void fwl_check_head_durability(const char *who, tsdbc *c, uint64_t delivered_high)
{
    if (!c)
        return;
    tsdb_feed_info infos[8];
    uint32_t vols[8];
    size_t n = 0;
    int rc = REQ("feed_info durability", tsdbc_feed_info(c, infos, vols, 8, &n));
    if (rc == 0 && n > 0) {
        for (size_t i = 0; i < n; i++) {
            if (vols[i] == 0) {
                (void)fwl_observe_feed_id(who, infos[i].feed_id);
                if (delivered_high > 0 && infos[i].last_event < delivered_high)
                    fwl_note_violation("%s: durability violation: server head %" PRIu64 " < delivered %" PRIu64, who,
                                       infos[i].last_event, delivered_high);
                break;
            }
        }
    } else if (rc != TSDB_ERR_IO && rc != TSDB_ERR_UNAVAILABLE) {
        fwl_note_violation("%s: feed_info unexpected error %s", who, tsdbc_strerror(rc));
    }
}

/* Generic F20 slot resync: RESET (admin under --auth) + snapshot (KV_USER) pinned to the SAME server_pid (`*snap_pid_out`).
 * Caller MUST connect its resync stream and commit TSDB_FEED_SLOT_RESYNCED on that same `*snap_pid_out` so that
 * RESYNCED's own wal_commit fdatasyncs every unsynced memtable row read by the snapshot (--wal-sync-ms 50).
 * Caller MUST NOT treat the model as valid until TSDB_FEED_SLOT_RESYNCED is durably acknowledged! */
static bool fwl_do_slot_resync_named(const char *slot_name, int64_t max_age_s, uint64_t max_bytes, uint32_t *model,
                                     uint8_t *mnull, uint64_t *high_ev_p, uint64_t *fid_p, bool *model_valid_p,
                                     tsdbc **ctl_p, uint64_t *reset_head_out, pid_t *snap_pid_out,
                                     bool allow_after_stop)
{
    *model_valid_p = false;
    *snap_pid_out = 0;
    pid_t snap_pid = 0;
    tsdbc *adm = fwl_connect_ex(allow_after_stop, true, true, 0, &snap_pid);
    if (!adm)
        return false;
    tsdb_feed_slot_spec sp;
    memset(&sp, 0, sizeof sp);
    sp.name = slot_name;
    sp.owner = auth ? KV_USER : NULL;
    sp.max_age_s = max_age_s;
    sp.max_bytes = max_bytes;
    tsdb_feed_cursor starts[8];
    size_t nstart = 0;
    int rc = REQ("feed_slot_reset",
                 tsdbc_feed_slot_create(adm, &sp, TSDB_FEED_SLOT_RESET | TSDB_FEED_SLOT_ALL_VOLUMES, starts, 8, &nstart));
    tsdbc_close(adm);
    if (rc != 0) {
        if (rc != TSDB_ERR_IO && rc != TSDB_ERR_UNAVAILABLE)
            fwl_note_violation("%s: RESET unexpected error %s", slot_name, tsdbc_strerror(rc));
        return false;
    }
    uint64_t rh = 0, rfid = 0;
    for (size_t i = 0; i < nstart; i++) {
        if (starts[i].volume == 0) {
            (void)fwl_observe_feed_id(slot_name, starts[i].feed_id);
            rh = starts[i].event;
            rfid = starts[i].feed_id;
            break;
        }
    }
    /* Always open a fresh control connection pinned to `snap_pid` so snapshot + RESYNCED run on the exact same server. */
    if (*ctl_p) {
        tsdbc_close(*ctl_p);
        *ctl_p = NULL;
    }
    *ctl_p = fwl_connect_ex(allow_after_stop, true, false, snap_pid, NULL);
    if (!*ctl_p)
        return false;
    rc = fwl_snapshot_into(*ctl_p, model, mnull);
    if (rc != 0) {
        if (rc != TSDB_ERR_IO && rc != TSDB_ERR_UNAVAILABLE)
            fwl_note_violation("%s: resync snapshot unexpected error %s", slot_name, tsdbc_strerror(rc));
        tsdbc_close(*ctl_p);
        *ctl_p = NULL;
        return false;
    }
    *high_ev_p = rh;
    if (rfid)
        *fid_p = rfid;
    *reset_head_out = rh;
    *snap_pid_out = snap_pid;
    return true;
}

/* ---- Consumer 1: Live cursor consumer ---- */
typedef struct fwl_live_ctx {
    uint64_t stream_prev_ev;
    uint64_t target_head; /* > 0 during final drain */
    uint64_t last_pos_ev;
    int end_status;
    bool saw_pos;
    bool draining;
} fwl_live_ctx;

static int fwl_live_cb(void *arg, const tsdb_feed_event *ev)
{
    fwl_live_ctx *ctx = arg;
    if (ev->kind == TSDB_FEED_END) {
        ctx->end_status = ev->status;
        return 0;
    }
    if (ev->kind == TSDB_FEED_POS) {
        if (ev->volume == 0 && ev->feed_id) {
            (void)fwl_observe_feed_id("live", ev->feed_id);
            fwl.live_fid = ev->feed_id;
            fwl.live_cur = (tsdb_feed_cursor){ev->feed_id, ev->event, ev->check, ev->volume};
            fwl.live_has_cur = true;
            if (!ctx->draining)
                fwl_save_pos(&fwl.live_cur);
            if (ctx->draining) {
                if (ev->event >= ctx->target_head || (ctx->saw_pos && ev->event == ctx->last_pos_ev))
                    return 1;
                ctx->last_pos_ev = ev->event;
                ctx->saw_pos = true;
            }
        }
        return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
    }
    if (ev->volume == 0) {
        if (ev->event <= ctx->stream_prev_ev)
            fwl_note_violation("live: non-increasing event %" PRIu64 " <= %" PRIu64, ev->event, ctx->stream_prev_ev);
        ctx->stream_prev_ev = ev->event;
        fwl_log_record_or_check("live", ev, true);
        if (ev->event > fwl.live_high_ev) {
            fwl_apply_to_model("live", fwl.live_model, fwl.live_null, ev, false);
            fwl.live_high_ev = ev->event;
            fwl.live_events++;
        }
        fwl.live_fid = ev->feed_id;
        fwl.live_cur = (tsdb_feed_cursor){ev->feed_id, ev->event, ev->check, ev->volume};
        fwl.live_has_cur = true;
        if (ctx->draining && ev->event >= ctx->target_head)
            return 1;
    }
    return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
}

static void *fwl_live_thread(void *arg)
{
    (void)arg;
    tsdbc *ctl = NULL;
    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        if (!ctl)
            ctl = fwl_connect_ctl(false);
        if (ctl)
            fwl_check_head_durability("live", ctl, fwl.live_high_ev);
        tsdbc *c = fwl_connect(false);
        if (!c)
            break;
        tsdb_feed_opts o;
        memset(&o, 0, sizeof o);
        o.ids = ids;
        o.nids = (size_t)nseries;
        uint64_t used_fid = fwl.live_has_cur ? fwl.live_cur.feed_id : 0;
        if (fwl.live_has_cur) {
            o.cursors = &fwl.live_cur;
            o.ncursors = 1;
        }
        fwl_live_ctx ctx = {0};
        int rc = tsdbc_feed(c, &o, fwl_live_cb, &ctx);
        fwl_check_stream_rc("live", rc, ctx.end_status, true, used_fid);
        if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE ||
            ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) && fwl_reset_excused(used_fid))) {
            /* Base retention trimmed behind live cursor or FNO tear rotated feed_id: restart from head. */
            fwl.live_has_cur = false;
            fwl.live_model_valid = false;
            fwl.live_gone_resyncs++;
        }
        tsdbc_close(c);
        if (ctl && (rc == TSDB_ERR_IO || rc == TSDB_ERR_UNAVAILABLE)) {
            tsdbc_close(ctl);
            ctl = NULL;
        }
        if (!atomic_load(&stop))
            usleep(20000);
    }
    if (ctl)
        tsdbc_close(ctl);
    return NULL;
}

/* ---- Consumer 2: Restarted older-cursor consumer ---- */
typedef struct fwl_rest_ctx {
    uint64_t stream_prev_ev;
    uint64_t count;
    int64_t end_ns;
    int end_status;
} fwl_rest_ctx;

static int fwl_rest_cb(void *arg, const tsdb_feed_event *ev)
{
    fwl_rest_ctx *ctx = arg;
    if (ev->kind == TSDB_FEED_END) {
        ctx->end_status = ev->status;
        return 0;
    }
    if (ev->kind == TSDB_FEED_POS)
        return (atomic_load(&stop) || atomic_load(&hung_flag) || now_ns() >= ctx->end_ns) ? 1 : 0;
    if (ev->volume == 0) {
        if (ev->event <= ctx->stream_prev_ev)
            fwl_note_violation("restarted: non-increasing event %" PRIu64 " <= %" PRIu64, ev->event, ctx->stream_prev_ev);
        ctx->stream_prev_ev = ev->event;
        fwl_log_record_or_check("restarted", ev, false);
        fwl.rest_events++;
        fwl.rest_checked++;
        ctx->count++;
    }
    if (atomic_load(&stop) || atomic_load(&hung_flag) || ctx->count >= 400 || now_ns() >= ctx->end_ns)
        return 1;
    return 0;
}

static void *fwl_rest_thread(void *arg)
{
    (void)arg;
    uint64_t rng = mix(seed ^ 0xfeed2222ULL);
    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        tsdb_feed_cursor cur;
        rng = mix(rng + 1);
        if (!fwl_pick_saved_pos(rng, &cur)) {
            usleep(50000);
            continue;
        }
        tsdbc *c = fwl_connect(false);
        if (!c)
            break;
        tsdb_feed_opts o;
        memset(&o, 0, sizeof o);
        o.ids = ids;
        o.nids = (size_t)nseries;
        o.cursors = &cur;
        o.ncursors = 1;
        fwl_rest_ctx ctx = {.stream_prev_ev = cur.event, .count = 0, .end_ns = now_ns() + 1500000000LL, .end_status = 0};
        int rc = tsdbc_feed(c, &o, fwl_rest_cb, &ctx);
        fwl_check_stream_rc("restarted", rc, ctx.end_status, true, cur.feed_id);
        fwl.rest_sessions++;
        if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE)
            fwl.rest_gone++;
        tsdbc_close(c);
        usleep(100000);
    }
    return NULL;
}

/* ---- Consumer 3: Durable slot consumer (slot_main) ---- */
typedef struct fwl_slot_ctx {
    tsdbc *ctl;
    uint64_t stream_prev_ev;
    uint64_t last_adv_ev;
    uint64_t target_head;
    uint64_t last_pos_ev;
    int end_status;
    uint32_t end_flags;
    bool need_resynced_ack;
    bool saw_pos;
    bool draining;
} fwl_slot_ctx;

static int fwl_slot_cb(void *arg, const tsdb_feed_event *ev)
{
    fwl_slot_ctx *ctx = arg;
    if (ev->kind == TSDB_FEED_END) {
        ctx->end_status = ev->status;
        ctx->end_flags = ev->reserved;
        return 0;
    }
    if (ev->kind == TSDB_FEED_POS) {
        if (ev->volume == 0 && ev->feed_id) {
            (void)fwl_observe_feed_id("slot_main", ev->feed_id);
            fwl.slot_fid = ev->feed_id;
            if (!ctx->draining && (ctx->need_resynced_ack || ev->event > ctx->last_adv_ev)) {
                tsdb_feed_cursor ac = {ev->feed_id, ev->event, ev->check, ev->volume};
                uint32_t aflags = ctx->need_resynced_ack ? TSDB_FEED_SLOT_RESYNCED : 0;
                if (ctx->need_resynced_ack) {
                    /* Must commit RESYNCED on the SAME server_pid that served RESET + snapshot; never reconnect ctl. */
                    if (!ctx->ctl)
                        return 1;
                } else if (!ctx->ctl) {
                    ctx->ctl = fwl_connect_ctl(false);
                }
                if (ctx->ctl) {
                    int arc = REQ("feed_advance main", tsdbc_feed_advance(ctx->ctl, FWL_SLOT_MAIN, &ac, 1, aflags));
                    if (arc == 0) {
                        ctx->last_adv_ev = ev->event;
                        fwl.slot_advances++;
                        if (ctx->need_resynced_ack) {
                            ctx->need_resynced_ack = false;
                            fwl.slot_model_valid = true;
                        }
                    } else {
                        if (arc != TSDB_ERR_IO && arc != TSDB_ERR_UNAVAILABLE &&
                            !(arc == TSDB_ERR_FEED_RESET && fwl_reset_excused(ev->feed_id)))
                            fwl_note_violation("slot_main: feed_advance unexpected error %s", tsdbc_strerror(arc));
                        tsdbc_close(ctx->ctl);
                        ctx->ctl = NULL;
                        if (ctx->need_resynced_ack)
                            return 1; /* redo RESET + snapshot on the new server */
                    }
                }
            }
            if (ctx->draining) {
                if (ev->event >= ctx->target_head || (ctx->saw_pos && ev->event == ctx->last_pos_ev))
                    return 1;
                ctx->last_pos_ev = ev->event;
                ctx->saw_pos = true;
            }
        }
        return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
    }
    if (ev->volume == 0) {
        if (ev->event <= ctx->stream_prev_ev)
            fwl_note_violation("slot_main: non-increasing event %" PRIu64 " <= %" PRIu64, ev->event, ctx->stream_prev_ev);
        ctx->stream_prev_ev = ev->event;
        fwl_log_record_or_check("slot_main", ev, true);
        if (ev->event > fwl.slot_high_ev) {
            fwl_apply_to_model("slot_main", fwl.slot_model, fwl.slot_null, ev, fwl.slot_reset_resyncs == 0);
            fwl.slot_high_ev = ev->event;
            fwl.slot_events++;
        }
        fwl.slot_fid = ev->feed_id;
        if (ctx->draining && ev->event >= ctx->target_head)
            return 1;
    }
    return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
}

static void *fwl_slot_thread(void *arg)
{
    (void)arg;
    tsdbc *ctl = NULL;
    uint64_t last_adv = 0;
    bool need_resynced_ack = false;
    bool have_fresh_snap = false;
    pid_t snap_pid = 0;
    int ret_toggle = 0;
    int64_t next_ret_ns = now_ns() + 2000000000LL;
    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        if (!need_resynced_ack) {
            if (!ctl)
                ctl = fwl_connect_ctl(false);
            if (ctl)
                fwl_check_head_durability("slot_main", ctl, fwl.slot_high_ev);
        } else if (!have_fresh_snap) {
            uint64_t rh = 0;
            if (!fwl_do_slot_resync_named(FWL_SLOT_MAIN, 3600, 256ULL << 20, fwl.slot_model, fwl.slot_null,
                                          &fwl.slot_high_ev, &fwl.slot_fid, &fwl.slot_model_valid, &ctl, &rh, &snap_pid,
                                          false)) {
                usleep(50000);
                continue;
            }
            last_adv = rh;
            have_fresh_snap = true;
        }
        tsdbc *c = fwl_connect_ex(false, false, false, need_resynced_ack ? snap_pid : 0, NULL);
        if (!c) {
            if (need_resynced_ack) {
                have_fresh_snap = false; /* server restarted before stream attached: redo RESET + snapshot */
                usleep(20000);
                continue;
            }
            break;
        }
        have_fresh_snap = false; /* consumed by this stream attempt */
        /* Periodically toggle a non-expiring 100-year / infinite retention on ids[0] (when !auth) to exercise
         * TSDB_FEED_RETENTION events without expiring any kv keys. */
        if (!auth && !need_resynced_ack && now_ns() >= next_ret_ns) {
            if (!ctl)
                ctl = fwl_connect_ctl(false);
            if (ctl) {
                int64_t lim = (ret_toggle++ & 1) ? 0LL : 3153600000000LL;
                int rrc = REQ("feed set_retention", tsdbc_set_retention(ctl, ids[0], lim));
                if (rrc != 0) {
                    if (rrc != TSDB_ERR_IO && rrc != TSDB_ERR_UNAVAILABLE)
                        fwl_note_violation("slot_main: set_retention unexpected error %s", tsdbc_strerror(rrc));
                    tsdbc_close(ctl);
                    ctl = NULL;
                }
            }
            next_ret_ns = now_ns() + 3000000000LL;
        }
        tsdb_feed_opts o;
        memset(&o, 0, sizeof o);
        o.ids = ids;
        o.nids = (size_t)nseries;
        fwl_slot_ctx ctx = {
            .ctl = ctl,
            .stream_prev_ev = 0,
            .last_adv_ev = last_adv,
            .target_head = 0,
            .last_pos_ev = 0,
            .end_status = 0,
            .end_flags = 0,
            .need_resynced_ack = need_resynced_ack,
            .saw_pos = false,
            .draining = false,
        };
        uint64_t used_fid = fwl.slot_fid;
        int rc = tsdbc_feed_slot(c, FWL_SLOT_MAIN, &o, fwl_slot_cb, &ctx);
        ctl = ctx.ctl;
        last_adv = ctx.last_adv_ev;
        need_resynced_ack = ctx.need_resynced_ack;
        if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE) {
            fwl.slot_gone_errs++;
            fwl_note_violation("slot_main: unexpected FEED_GONE (flags 0x%x) below cap!", ctx.end_flags);
        } else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                   fwl_reset_excused(used_fid)) {
            /* Legitimate FNO tear rotated feed_id: resync slot_main cleanly via F20. */
            fwl.slot_reset_resyncs++;
            fwl.slot_model_valid = false;
            need_resynced_ack = true;
            have_fresh_snap = false;
        } else {
            fwl_check_stream_rc("slot_main", rc, ctx.end_status, false, used_fid);
        }
        tsdbc_close(c);
        if (!atomic_load(&stop))
            usleep(20000);
    }
    if (ctl)
        tsdbc_close(ctl);
    return NULL;
}

/* ---- Consumer 4: Capped-slot resync consumer (slot_cap, F20) ---- */
typedef struct fwl_resync_ctx {
    tsdbc *ctl;
    uint64_t stream_prev_ev;
    uint64_t last_adv_ev;
    uint64_t target_head;
    uint64_t last_pos_ev;
    int end_status;
    uint32_t end_flags;
    bool need_resynced_ack;
    bool saw_resyncing;
    bool probing_invalid;
    bool saw_pos;
    bool draining;
} fwl_resync_ctx;

static int fwl_resync_cb(void *arg, const tsdb_feed_event *ev)
{
    fwl_resync_ctx *ctx = arg;
    if (ev->kind == TSDB_FEED_END) {
        ctx->end_status = ev->status;
        ctx->end_flags = ev->reserved;
        return 0;
    }
    if (ctx->probing_invalid)
        return 1; /* slot_cap is still active: stop probe without advancing and wait for cleaner to invalidate */
    if (ev->kind == TSDB_FEED_POS) {
        if (ev->volume == 0 && ev->feed_id) {
            (void)fwl_observe_feed_id("slot_cap", ev->feed_id);
            fwl.resync_fid = ev->feed_id;
            if (ev->reserved & TSDB_FEED_EV_SLOT_RESYNCING) {
                ctx->saw_resyncing = true;
                fwl.resync_saw_flag++;
            }
            if (!ctx->draining && (ctx->need_resynced_ack || ev->event > ctx->last_adv_ev)) {
                tsdb_feed_cursor ac = {ev->feed_id, ev->event, ev->check, ev->volume};
                uint32_t aflags = ctx->need_resynced_ack ? TSDB_FEED_SLOT_RESYNCED : 0;
                if (ctx->need_resynced_ack) {
                    /* Must commit RESYNCED on the SAME server_pid that served RESET + snapshot; never reconnect ctl. */
                    if (!ctx->ctl)
                        return 1;
                } else if (!ctx->ctl) {
                    ctx->ctl = fwl_connect_ctl(false);
                }
                if (ctx->ctl) {
                    int arc = REQ("feed_advance cap", tsdbc_feed_advance(ctx->ctl, FWL_SLOT_CAP, &ac, 1, aflags));
                    if (arc == 0) {
                        ctx->last_adv_ev = ev->event;
                        if (ctx->need_resynced_ack) {
                            ctx->need_resynced_ack = false;
                            fwl.resync_completed++;
                            fwl.resync_model_valid = true; /* only valid once RESYNCED is durably committed */
                        }
                    } else {
                        if (arc != TSDB_ERR_IO && arc != TSDB_ERR_UNAVAILABLE &&
                            !(arc == TSDB_ERR_FEED_RESET && fwl_reset_excused(ev->feed_id)))
                            fwl_note_violation("slot_cap: feed_advance unexpected error %s", tsdbc_strerror(arc));
                        tsdbc_close(ctx->ctl);
                        ctx->ctl = NULL;
                        if (ctx->need_resynced_ack)
                            return 1; /* redo RESET + snapshot on the new server */
                    }
                }
            }
            if (ctx->draining) {
                if (ev->event >= ctx->target_head || (ctx->saw_pos && ev->event == ctx->last_pos_ev))
                    return 1;
                ctx->last_pos_ev = ev->event;
                ctx->saw_pos = true;
            }
        }
        return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
    }
    if (ev->volume == 0) {
        if (ev->event <= ctx->stream_prev_ev)
            fwl_note_violation("slot_cap: non-increasing event %" PRIu64 " <= %" PRIu64, ev->event, ctx->stream_prev_ev);
        ctx->stream_prev_ev = ev->event;
        fwl_log_record_or_check("slot_cap", ev, false);
        if (ev->event > fwl.resync_high_ev) {
            fwl_apply_to_model("slot_cap", fwl.resync_model, fwl.resync_null, ev, false);
            fwl.resync_high_ev = ev->event;
            fwl.resync_events++;
        }
        fwl.resync_fid = ev->feed_id;
        if (ctx->draining && ev->event >= ctx->target_head)
            return 1;
    }
    return (!ctx->draining && (atomic_load(&stop) || atomic_load(&hung_flag))) ? 1 : 0;
}

static void *fwl_resync_thread(void *arg)
{
    (void)arg;
    /* Pause ~3.5 s without advancing slot_cap (max_age_s=2, max_bytes=64 KiB) so the cleaner invalidates it. */
    int64_t wake_ns = now_ns() + 3500000000LL;
    while (now_ns() < wake_ns && !atomic_load(&stop) && !atomic_load(&hung_flag))
        usleep(50000);

    tsdbc *ctl = NULL;
    bool resynced = false;
    bool need_resynced_ack = false;
    bool have_fresh_snap = false;
    pid_t snap_pid = 0;
    uint64_t last_adv = 0;

    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        if (!resynced) {
            tsdbc *c = fwl_connect(false);
            if (!c)
                break;
            /* Subscribe to slot_cap: expect TSDB_ERR_FEED_GONE with TSDB_FEED_END_SLOT_INVALID once cleaner ran. */
            tsdb_feed_opts o;
            memset(&o, 0, sizeof o);
            o.ids = ids;
            o.nids = (size_t)nseries;
            fwl_resync_ctx ctx = {.probing_invalid = true};
            tsdbc_set_timeout(c, 5000);
            uint64_t used_fid = fwl.resync_fid;
            int rc = tsdbc_feed_slot(c, FWL_SLOT_CAP, &o, fwl_resync_cb, &ctx);
            tsdbc_close(c);
            fwl_check_stream_rc("slot_cap probe", rc, ctx.end_status, true, used_fid);
            if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE) {
                if (ctx.end_flags & TSDB_FEED_END_SLOT_INVALID)
                    fwl.resync_invalid_gone++;
                uint64_t rh = 0;
                if (fwl_do_slot_resync_named(FWL_SLOT_CAP, 3600, 256ULL << 20, fwl.resync_model, fwl.resync_null,
                                             &fwl.resync_high_ev, &fwl.resync_fid, &fwl.resync_model_valid, &ctl, &rh,
                                             &snap_pid, false)) {
                    resynced = true;
                    need_resynced_ack = true;
                    have_fresh_snap = true;
                    last_adv = rh;
                }
            } else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                       fwl_reset_excused(used_fid)) {
                /* FNO tear happened before slot_cap was invalidated: re-bind slot_cap to the new feed_id while
                 * keeping its tiny 2 s / 64 KiB cap so it still trips SLOT_INVALID! */
                tsdbc *adm = fwl_connect_admin(false);
                if (adm) {
                    tsdb_feed_slot_spec sp;
                    memset(&sp, 0, sizeof sp);
                    sp.name = FWL_SLOT_CAP;
                    sp.owner = auth ? KV_USER : NULL;
                    sp.max_age_s = 2;
                    sp.max_bytes = 65536;
                    tsdb_feed_cursor starts[8];
                    size_t nstart = 0;
                    if (REQ("feed_slot_reset tiny",
                            tsdbc_feed_slot_create(adm, &sp, TSDB_FEED_SLOT_RESET | TSDB_FEED_SLOT_ALL_VOLUMES, starts,
                                                   8, &nstart)) == 0) {
                        for (size_t i = 0; i < nstart; i++) {
                            if (starts[i].volume == 0) {
                                (void)fwl_observe_feed_id("slot_cap", starts[i].feed_id);
                                fwl.resync_fid = starts[i].feed_id;
                                break;
                            }
                        }
                    }
                    tsdbc_close(adm);
                }
                usleep(500000);
            } else {
                /* Cleaner hasn't invalidated it yet (e.g. heavy pause/restart): wait a bit more without advancing. */
                usleep(300000);
            }
            continue;
        }
        /* Post-resync streaming: if a crash/disconnect occurred before TSDB_FEED_SLOT_RESYNCED was acknowledged,
         * have_fresh_snap is false — redo RESET + fresh snapshot before sending RESYNCED! */
        if (need_resynced_ack && !have_fresh_snap) {
            uint64_t rh = 0;
            if (!fwl_do_slot_resync_named(FWL_SLOT_CAP, 3600, 256ULL << 20, fwl.resync_model, fwl.resync_null,
                                          &fwl.resync_high_ev, &fwl.resync_fid, &fwl.resync_model_valid, &ctl, &rh,
                                          &snap_pid, false)) {
                usleep(50000);
                continue;
            }
            last_adv = rh;
            have_fresh_snap = true;
        }
        tsdbc *c = fwl_connect_ex(false, false, false, need_resynced_ack ? snap_pid : 0, NULL);
        if (!c) {
            if (need_resynced_ack) {
                have_fresh_snap = false; /* server restarted before stream attached: redo RESET + snapshot */
                usleep(20000);
                continue;
            }
            break;
        }
        have_fresh_snap = false; /* consumed by this stream attempt */
        tsdb_feed_opts o;
        memset(&o, 0, sizeof o);
        o.ids = ids;
        o.nids = (size_t)nseries;
        fwl_resync_ctx ctx = {
            .ctl = ctl,
            .stream_prev_ev = 0,
            .last_adv_ev = last_adv,
            .target_head = 0,
            .last_pos_ev = 0,
            .end_status = 0,
            .end_flags = 0,
            .need_resynced_ack = need_resynced_ack,
            .saw_resyncing = false,
            .probing_invalid = false,
            .saw_pos = false,
            .draining = false,
        };
        uint64_t used_fid = fwl.resync_fid;
        int rc = tsdbc_feed_slot(c, FWL_SLOT_CAP, &o, fwl_resync_cb, &ctx);
        ctl = ctx.ctl;
        last_adv = ctx.last_adv_ev;
        need_resynced_ack = ctx.need_resynced_ack;
        if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE) {
            fwl_note_violation("slot_cap: unexpected FEED_GONE after resync with raised cap");
            fwl.resync_model_valid = false;
            resynced = false;
        } else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                   fwl_reset_excused(used_fid)) {
            fwl.resync_model_valid = false;
            need_resynced_ack = true;
            have_fresh_snap = false;
        } else {
            fwl_check_stream_rc("slot_cap", rc, ctx.end_status, false, used_fid);
        }
        tsdbc_close(c);
        if (!atomic_load(&stop))
            usleep(20000);
    }
    if (ctl)
        tsdbc_close(ctl);
    return NULL;
}

/* ---- Setup, lifecycle, draining, and checking ---- */

static int fwl_setup(void)
{
    memset(&fwl, 0, sizeof fwl);
    pthread_mutex_init(&fwl.log_mu, NULL);
    pthread_mutex_init(&fwl.err_mu, NULL);
    fwl.initialized = true;
    size_t ntotal = koff[nseries];
    fwl.live_model = calloc(ntotal, sizeof *fwl.live_model);
    fwl.live_null = calloc(ntotal, 1);
    fwl.slot_model = calloc(ntotal, sizeof *fwl.slot_model);
    fwl.slot_null = calloc(ntotal, 1);
    fwl.resync_model = calloc(ntotal, sizeof *fwl.resync_model);
    fwl.resync_null = calloc(ntotal, 1);
    fwl.seen_rows = calloc(max_ops, sizeof *fwl.seen_rows);
    if (!fwl.live_model || !fwl.live_null || !fwl.slot_model || !fwl.slot_null || !fwl.resync_model ||
        !fwl.resync_null || !fwl.seen_rows) {
        fprintf(stderr, "jepsen: out of memory in fwl_setup\n");
        return 1;
    }
    fwl.live_model_valid = true;
    fwl.slot_model_valid = true;

    tsdbc *c = fwl_connect_admin(true);
    if (!c) {
        fprintf(stderr, "jepsen: cannot connect admin in fwl_setup\n");
        return 1;
    }
    tsdb_feed_info infos[8];
    uint32_t vols[8];
    size_t n = 0;
    if (REQ("feed_info setup", tsdbc_feed_info(c, infos, vols, 8, &n)) != 0 || n == 0) {
        fprintf(stderr, "jepsen: feed_info failed in fwl_setup\n");
        tsdbc_close(c);
        return 1;
    }
    for (size_t i = 0; i < n; i++) {
        if (vols[i] == 0) {
            (void)fwl_observe_feed_id("setup", infos[i].feed_id);
            break;
        }
    }
    if (!fwl_get_feed_id()) {
        fprintf(stderr, "jepsen: volume 0 feed not enabled in fwl_setup\n");
        tsdbc_close(c);
        return 1;
    }

    /* Create durable slot_main (generous cap: must never trip FEED_GONE). */
    tsdb_feed_slot_spec sp_main;
    memset(&sp_main, 0, sizeof sp_main);
    sp_main.name = FWL_SLOT_MAIN;
    sp_main.owner = auth ? KV_USER : NULL;
    sp_main.max_age_s = 3600;
    sp_main.max_bytes = 256ULL << 20;
    tsdb_feed_cursor starts[8];
    size_t nstart = 0;
    int rc = REQ("feed_slot_create main",
                 tsdbc_feed_slot_create(c, &sp_main, TSDB_FEED_SLOT_ALL_VOLUMES, starts, 8, &nstart));
    if (rc != 0 || nstart == 0) {
        fprintf(stderr, "jepsen: cannot create %s: %s\n", FWL_SLOT_MAIN, tsdbc_strerror(rc));
        tsdbc_close(c);
        return 1;
    }
    for (size_t i = 0; i < nstart; i++) {
        if (starts[i].volume == 0) {
            fwl.init_cur = starts[i];
            fwl.live_cur = starts[i];
            fwl.live_fid = starts[i].feed_id;
            fwl.slot_fid = starts[i].feed_id;
            fwl.resync_fid = starts[i].feed_id;
            fwl.live_has_cur = true;
            fwl.live_high_ev = starts[i].event;
            fwl.slot_high_ev = starts[i].event;
            break;
        }
    }
    fwl_save_pos(&fwl.init_cur);

    /* Create tiny-cap slot_cap (max_age_s=2, max_bytes=64 KiB: must trip SLOT_INVALID -> FEED_GONE -> F20 resync). */
    tsdb_feed_slot_spec sp_cap;
    memset(&sp_cap, 0, sizeof sp_cap);
    sp_cap.name = FWL_SLOT_CAP;
    sp_cap.owner = auth ? KV_USER : NULL;
    sp_cap.max_age_s = 2;
    sp_cap.max_bytes = 65536;
    nstart = 0;
    rc = REQ("feed_slot_create cap",
             tsdbc_feed_slot_create(c, &sp_cap, TSDB_FEED_SLOT_ALL_VOLUMES, starts, 8, &nstart));
    if (rc != 0) {
        fprintf(stderr, "jepsen: cannot create %s: %s\n", FWL_SLOT_CAP, tsdbc_strerror(rc));
        tsdbc_close(c);
        return 1;
    }
    tsdbc_close(c);
    return 0;
}

static void fwl_start(void)
{
    pthread_create(&fwl.th_live, NULL, fwl_live_thread, NULL);
    pthread_create(&fwl.th_rest, NULL, fwl_rest_thread, NULL);
    pthread_create(&fwl.th_slot, NULL, fwl_slot_thread, NULL);
    pthread_create(&fwl.th_resync, NULL, fwl_resync_thread, NULL);
    fwl.started = true;
}

static void fwl_join(void)
{
    if (!fwl.started)
        return;
    join_bounded(fwl.th_live, "feed live consumer", req_deadline_s + 30);
    join_bounded(fwl.th_rest, "feed restarted consumer", req_deadline_s + 30);
    join_bounded(fwl.th_slot, "feed slot consumer", req_deadline_s + 30);
    join_bounded(fwl.th_resync, "feed resync consumer", req_deadline_s + 30);
    fwl.started = false;
}

/* Drain live, slot_main and slot_cap up to the clean final server's head before checking model equality. */
static void fwl_drain_all(void)
{
    tsdbc *ctl = fwl_connect_ctl(true);
    if (!ctl) {
        fwl_note_violation("drain: cannot connect control client to clean final server");
        return;
    }
    tsdb_feed_info infos[8];
    uint32_t vols[8];
    size_t n = 0;
    uint64_t head = 0, final_fid = 0;
    int irc = REQ("drain feed_info", tsdbc_feed_info(ctl, infos, vols, 8, &n));
    if (irc != 0 || n == 0) {
        fwl_note_violation("drain: feed_info failed on clean final server (%s)", tsdbc_strerror(irc));
        tsdbc_close(ctl);
        return;
    }
    for (size_t i = 0; i < n; i++) {
        if (vols[i] == 0) {
            head = infos[i].last_event;
            final_fid = infos[i].feed_id;
            if (fwl_observe_feed_id("drain", final_fid))
                fwl.final_cut_rotated = true;
            if (head < fwl.live_high_ev)
                fwl_note_violation("drain: durability violation: final head %" PRIu64 " < live delivered %" PRIu64, head,
                                   fwl.live_high_ev);
            if (head < fwl.slot_high_ev)
                fwl_note_violation("drain: durability violation: final head %" PRIu64 " < slot delivered %" PRIu64, head,
                                   fwl.slot_high_ev);
            break;
        }
    }
    tsdbc_close(ctl);

    /* Only invalidate models still on an older feed_id than the final clean server. */
    if (final_fid) {
        if (fwl.live_fid != final_fid)
            fwl.live_model_valid = false;
        if (fwl.slot_fid != final_fid)
            fwl.slot_model_valid = false;
        if (fwl.resync_fid != final_fid) {
            if (fwl.resync_model_valid)
                fwl.final_cut_rotated = true;
            fwl.resync_model_valid = false;
        }
    }

    /* 1. Drain durable slot_main to head. */
    if (fwl.slot_model_valid && fwl.slot_high_ev < head) {
        tsdbc *cs = fwl_connect(true);
        if (!cs) {
            fwl_note_violation("drain slot_main: cannot connect to clean final server");
        } else {
            tsdb_feed_opts o;
            memset(&o, 0, sizeof o);
            o.ids = ids;
            o.nids = (size_t)nseries;
            fwl_slot_ctx ctx = {
                .last_adv_ev = UINT64_MAX,
                .target_head = head,
                .draining = true,
            };
            int rc = tsdbc_feed_slot(cs, FWL_SLOT_MAIN, &o, fwl_slot_cb, &ctx);
            if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE)
                fwl_note_violation("drain slot_main: unexpected FEED_GONE");
            else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                     fwl_reset_excused(fwl.slot_fid))
                fwl.slot_model_valid = false;
            else if (rc != 0 && rc != TSDB_ERR_STOPPED)
                fwl_note_violation("drain slot_main: stream error %s", tsdbc_strerror(rc));
            else if (ctx.end_status != 0)
                fwl_note_violation("drain slot_main: unexpected END status %s", tsdbc_strerror(ctx.end_status));
            tsdbc_close(cs);
        }
    }

    /* 2. Drain live consumer to head if it stayed valid on final_fid. */
    if (fwl.live_model_valid && fwl.live_has_cur && fwl.live_high_ev < head) {
        tsdbc *cl = fwl_connect(true);
        if (!cl) {
            fwl_note_violation("drain live: cannot connect to clean final server");
        } else {
            tsdb_feed_opts o;
            memset(&o, 0, sizeof o);
            o.ids = ids;
            o.nids = (size_t)nseries;
            o.cursors = &fwl.live_cur;
            o.ncursors = 1;
            fwl_live_ctx ctx = {.target_head = head, .draining = true};
            int rc = tsdbc_feed(cl, &o, fwl_live_cb, &ctx);
            if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE) {
                fwl.live_model_valid = false;
                fwl.live_gone_resyncs++;
            } else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                       fwl_reset_excused(fwl.live_cur.feed_id)) {
                fwl.live_model_valid = false;
            } else if (rc != 0 && rc != TSDB_ERR_STOPPED) {
                fwl_note_violation("drain live: stream error %s", tsdbc_strerror(rc));
            } else if (ctx.end_status != 0) {
                fwl_note_violation("drain live: unexpected END status %s", tsdbc_strerror(ctx.end_status));
            }
            tsdbc_close(cl);
        }
    }

    /* 3. Drain resync consumer (slot_cap) to head if RESYNCED was durably acknowledged on final_fid. */
    if (fwl.resync_model_valid && fwl.resync_high_ev < head) {
        tsdbc *cr = fwl_connect(true);
        if (!cr) {
            fwl_note_violation("drain slot_cap: cannot connect to clean final server");
        } else {
            tsdb_feed_opts o;
            memset(&o, 0, sizeof o);
            o.ids = ids;
            o.nids = (size_t)nseries;
            fwl_resync_ctx ctx = {
                .last_adv_ev = UINT64_MAX,
                .target_head = head,
                .draining = true,
            };
            int rc = tsdbc_feed_slot(cr, FWL_SLOT_CAP, &o, fwl_resync_cb, &ctx);
            if (ctx.end_status == TSDB_ERR_FEED_GONE || rc == TSDB_ERR_FEED_GONE)
                fwl_note_violation("drain slot_cap: unexpected FEED_GONE after resync");
            else if ((ctx.end_status == TSDB_ERR_FEED_RESET || rc == TSDB_ERR_FEED_RESET) &&
                     fwl_reset_excused(fwl.resync_fid))
                fwl.resync_model_valid = false;
            else if (rc != 0 && rc != TSDB_ERR_STOPPED)
                fwl_note_violation("drain slot_cap: stream error %s", tsdbc_strerror(rc));
            else if (ctx.end_status != 0)
                fwl_note_violation("drain slot_cap: unexpected END status %s", tsdbc_strerror(ctx.end_status));
            tsdbc_close(cr);
        }
    }

    /* Verify a trimmed cursor strictly below floor_event always returns FEED_GONE (Check 7), when feed_id unchanged. */
    for (size_t i = 0; i < n; i++) {
        if (vols[i] == 0 && infos[i].feed_id == fwl.init_cur.feed_id && infos[i].floor_event > fwl.init_cur.event &&
            fwl.init_cur.event > 0) {
            tsdbc *cg = fwl_connect(true);
            if (!cg) {
                fwl_note_violation("drain lag-bound: cannot connect to clean final server");
            } else {
                tsdb_feed_opts o;
                memset(&o, 0, sizeof o);
                o.ids = ids;
                o.nids = (size_t)nseries;
                o.cursors = &fwl.init_cur;
                o.ncursors = 1;
                fwl_rest_ctx ctx = {.stream_prev_ev = 0, .count = 0, .end_ns = now_ns() + 2000000000LL, .end_status = 0};
                int rc = tsdbc_feed(cg, &o, fwl_rest_cb, &ctx);
                if (ctx.end_status != TSDB_ERR_FEED_GONE && rc != TSDB_ERR_FEED_GONE)
                    fwl_note_violation("lag-bound: cursor %" PRIu64 " < floor %" PRIu64 " did not return FEED_GONE (rc=%d end=%d)",
                                       fwl.init_cur.event, infos[i].floor_event, rc, ctx.end_status);
                else
                    fwl.rest_gone++;
                tsdbc_close(cg);
            }
            break;
        }
    }
}

static int fwl_compare_model(const char *who, const uint32_t *model, const uint8_t *mnull, const uint32_t *final,
                             const uint8_t *final_null)
{
    int errs = 0;
    for (int s = 0; s < nseries; s++) {
        for (uint32_t k = 0; k < nkeys[s]; k++) {
            size_t idx = koff[s] + k;
            if (model[idx] != final[idx] || mnull[idx] != final_null[idx]) {
                if (errs < 5)
                    VIOLATION("feed %s: series %d key %u mismatch: model=(val=%u null=%u) db=(val=%u null=%u)\n", who,
                              s, k, model[idx], mnull[idx], final[idx], final_null[idx]);
                errs++;
            }
        }
    }
    return errs;
}

/* F21 (Check 8): shuffle events across series (preserving per-series order, injecting ~10% duplicates),
 * deduplicate per series by (feed_id, event), apply to an empty model, and compare against final[]. */
static int fwl_check_shuffled_dedup(const uint32_t *final, const uint8_t *final_null)
{
    size_t n = fwl.nreplay;
    uint32_t *smodel = calloc(koff[nseries], sizeof *smodel);
    uint8_t *snull = calloc(koff[nseries], 1);
    if (!smodel || !snull) {
        free(smodel);
        free(snull);
        VIOLATION("feed shuffled-dedup: out of memory allocating model\n");
        return 1;
    }
    /* Partition indices by series to preserve per-series order while arbitrarily interleaving across series. */
    size_t *per[MAX_SERIES] = {0};
    size_t cnt[MAX_SERIES] = {0}, pos[MAX_SERIES] = {0};
    for (size_t i = 0; i < n; i++)
        if (fwl.replay[i].series < (uint8_t)nseries)
            cnt[fwl.replay[i].series]++;
    bool oom = false;
    for (int s = 0; s < nseries; s++) {
        if (cnt[s]) {
            per[s] = malloc(cnt[s] * sizeof *per[s]);
            if (!per[s])
                oom = true;
        }
        cnt[s] = 0;
    }
    if (oom) {
        for (int s = 0; s < nseries; s++)
            free(per[s]);
        free(smodel);
        free(snull);
        VIOLATION("feed shuffled-dedup: out of memory allocating per-series indices\n");
        return 1;
    }
    for (size_t i = 0; i < n; i++) {
        uint8_t s = fwl.replay[i].series;
        if (s < (uint8_t)nseries && per[s])
            per[s][cnt[s]++] = i;
    }

    uint64_t last_fid[MAX_SERIES] = {0};
    uint64_t last_ev[MAX_SERIES] = {0};
    uint64_t rng = mix(seed ^ 0xf21ded00ULL);
    size_t rem = n;
    size_t dups_injected = 0, dups_dropped = 0;
    while (rem > 0) {
        rng = mix(rng + 1);
        int pick = -1;
        for (int off = 0; off < nseries; off++) {
            int s = (int)((rng + (uint64_t)off) % (uint64_t)nseries);
            if (pos[s] < cnt[s]) {
                pick = s;
                break;
            }
        }
        if (pick < 0)
            break;
        size_t idx = per[pick][pos[pick]];
        /* 10% chance to replay the previous event of this series (at-least-once duplicate) before advancing. */
        bool is_dup = (pos[pick] > 0 && ((rng >> 16) % 10 == 0));
        const fwl_replay_ev *e = &fwl.replay[is_dup ? per[pick][pos[pick] - 1] : idx];
        if (is_dup) {
            dups_injected++;
        } else {
            pos[pick]++;
            rem--;
        }
        /* Per-key (series) deduplication by (feed_id, event). */
        if (e->feed_id == last_fid[pick] && e->event <= last_ev[pick]) {
            dups_dropped++;
            continue;
        }
        last_fid[pick] = e->feed_id;
        last_ev[pick] = e->event;
        if (e->kind == TSDB_FEED_ROWS) {
            for (uint32_t j = 0; j < e->n; j++) {
                smodel[koff[pick] + e->keys[j]] = e->nulls[j] ? 0 : e->vals[j];
                snull[koff[pick] + e->keys[j]] = e->nulls[j];
            }
        } else if (e->kind == TSDB_FEED_DELETE) {
            for (uint32_t k = 0; k < nkeys[pick]; k++) {
                int64_t t = key_ts(pick, k);
                if (t >= e->start && t < e->end) {
                    smodel[koff[pick] + k] = 0;
                    snull[koff[pick] + k] = 0;
                }
            }
        }
    }
    for (int s = 0; s < nseries; s++)
        free(per[s]);
    int errs = fwl_compare_model("shuffled-dedup(F21)", smodel, snull, final, final_null);
    if (dups_injected != dups_dropped) {
        VIOLATION("feed shuffled-dedup: injected %zu duplicates but dropped %zu\n", dups_injected, dups_dropped);
        errs++;
    }
    free(smodel);
    free(snull);
    return errs;
}

static int fwl_check(const uint32_t *final, const uint8_t *final_null)
{
    int before = violations;
    if (fwl.stream_violations > 0) {
        VIOLATION("feed: %d streaming violation(s) recorded (first: %s)\n", fwl.stream_violations, fwl.first_err);
    }

    uint32_t nw = atomic_load(&nwrites) - 1;
    if (nw >= max_ops)
        nw = max_ops - 1;
    /* Check 2 (No phantom): verify every row in slot_main's replay came from a real write to that series & key. */
    int phantom_key = 0;
    for (size_t i = 0; i < fwl.nreplay; i++) {
        const fwl_replay_ev *e = &fwl.replay[i];
        if (e->kind != TSDB_FEED_ROWS)
            continue;
        for (uint32_t j = 0; j < e->n; j++) {
            if (e->nulls[j])
                continue;
            uint32_t w = e->vals[j];
            if (w == 0 || w > nw || writes[w].series != (int)e->series || !wrote_key(w, e->keys[j])) {
                if (phantom_key++ < 5)
                    VIOLATION("feed check 2 (no phantom): row (series %u, key %u, val %u) has no matching write\n",
                              e->series, e->keys[j], w);
            }
        }
    }

    bool full_stream = (fwl.fno_torn_resets == 0 && fwl.slot_reset_resyncs == 0 && fwl.slot_model_valid);
    int missing_ack = 0, partial_emit = 0, dup_emit = 0, phantom_fail = 0;
    for (uint32_t w = 1; w <= nw; w++) {
        const wop *o = &writes[w];
        uint32_t seen = fwl.seen_rows[w];
        if (o->kind == W_INSERT || o->kind == W_REPLACE) {
            if (o->st == ST_FAIL && seen > 0) {
                if (phantom_fail++ < 5)
                    VIOLATION("feed check 2 (no phantom): definitely failed write %u appeared in feed (%u rows)\n", w, seen);
            }
            if (seen > o->nkeys) {
                if (dup_emit++ < 5)
                    VIOLATION("feed check 6 (no merge forwarding): write %u emitted %u rows > %u written\n", w, seen,
                              o->nkeys);
            } else if (full_stream && seen > 0 && seen != o->nkeys) {
                if (partial_emit++ < 5)
                    VIOLATION("feed check 1 (atomicity): write %u emitted %u of %u rows\n", w, seen, o->nkeys);
            } else if (full_stream && o->st == ST_OK && (!may_lose || !may_lose[w]) && seen != o->nkeys) {
                if (missing_ack++ < 5)
                    VIOLATION("feed check 1 (no gap): acknowledged write %u (series %d, %u rows) missing from slot feed\n",
                              w, o->series, o->nkeys);
            }
        }
    }

    if (final && final_null) {
        if (fwl.slot_model_valid)
            (void)fwl_compare_model("slot_main", fwl.slot_model, fwl.slot_null, final, final_null);
        if (fwl.live_model_valid)
            (void)fwl_compare_model("live", fwl.live_model, fwl.live_null, final, final_null);
        if (fwl.resync_model_valid)
            (void)fwl_compare_model("slot_cap(resynced)", fwl.resync_model, fwl.resync_null, final, final_null);
        if (full_stream)
            (void)fwl_check_shuffled_dedup(final, final_null);
    }

    printf("feed-workload: live %" PRIu64 " ev (resyncs %" PRIu64 "), restarted %" PRIu64 " sessions / %" PRIu64
           " ev checked / %" PRIu64 " gone, slot_main %" PRIu64 " ev (%" PRIu64 " del, %" PRIu64 " ret, %" PRIu64
           " adv, %" PRIu64 " gone, %" PRIu64 " resets), slot_cap invalid=%" PRIu64 " resyncing_flag=%" PRIu64
           " resynced=%" PRIu64 " ev=%" PRIu64 ", fno_torn=%" PRIu64 "\n",
           fwl.live_events, fwl.live_gone_resyncs, fwl.rest_sessions, fwl.rest_checked, fwl.rest_gone, fwl.slot_events,
           fwl.slot_del_events, fwl.slot_ret_events, fwl.slot_advances, fwl.slot_gone_errs, fwl.slot_reset_resyncs,
           fwl.resync_invalid_gone, fwl.resync_saw_flag, fwl.resync_completed, fwl.resync_events, fwl.fno_torn_resets);

    if (seconds >= 10) {
        if (fwl.slot_events == 0)
            INCONCLUSIVE("feed-coverage", "slot_main received 0 feed events in %.0f s\n", seconds);
        if (fwl.rest_sessions == 0)
            INCONCLUSIVE("feed-restarted-coverage", "restarted consumer completed 0 sessions in %.0f s\n", seconds);
        if (fwl.resync_invalid_gone == 0 || fwl.resync_saw_flag == 0 || fwl.resync_completed == 0 ||
            (!fwl.resync_model_valid && !fwl.final_cut_rotated))
            INCONCLUSIVE("feed-resync-coverage",
                         "slot_cap did not complete invalidation + F20 resync in %.0f s (invalid=%" PRIu64
                         " flag=%" PRIu64 " completed=%" PRIu64 " valid=%d)\n",
                         seconds, fwl.resync_invalid_gone, fwl.resync_saw_flag, fwl.resync_completed,
                         fwl.resync_model_valid ? 1 : 0);
    }

    return violations - before;
}

static void fwl_free(void)
{
    free(fwl.log);
    free(fwl.live_model);
    free(fwl.live_null);
    free(fwl.slot_model);
    free(fwl.slot_null);
    free(fwl.resync_model);
    free(fwl.resync_null);
    free(fwl.seen_rows);
    for (size_t i = 0; i < fwl.nreplay; i++) {
        free(fwl.replay[i].keys);
        free(fwl.replay[i].vals);
        free(fwl.replay[i].nulls);
    }
    free(fwl.replay);
    if (fwl.initialized) {
        pthread_mutex_destroy(&fwl.log_mu);
        pthread_mutex_destroy(&fwl.err_mu);
    }
    memset(&fwl, 0, sizeof fwl);
}

#endif
