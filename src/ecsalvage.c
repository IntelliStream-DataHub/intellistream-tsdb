/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Cluster EC volume salvage: leader MK_DROP_OBJ commit + retire, replica apply, and lost-object scan.
 * See src/ecsalvage.h for design and invariants.
 */
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "bkrenc.h"
#include "chunk.h"
#include "coldops.h"
#include "ecapply.h"
#include "eccold.h"
#include "ecsalvage.h"
#include "ecswap.h"
#include "internal.h"
#include "repl.h"
#include "settle.h"
#include "tier.h"

void (*_Atomic ecsalvage_leader_crash_hook)(struct eng *db);

uint64_t ec_eng_parts_gen(const struct eng *db)
{
    return db ? atomic_load_explicit(&((struct eng *)db)->parts_gen, memory_order_acquire) : 0;
}

void ec_salvage_report_free(ec_salvage_report *rep)
{
    if (!rep)
        return;
    free(rep->objs);
    memset(rep, 0, sizeof *rep);
}

void ec_salvage_backup_report_free(ec_salvage_backup_report *rep)
{
    if (!rep)
        return;
    free(rep->restored_objs);
    free(rep->dropped_objs);
    memset(rep, 0, sizeof *rep);
}

#ifdef TSDB_EC
static int salvage_mutant_notlost(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_SALVAGE_MUTANT");
    return m && strcmp(m, "salvagenotlost") == 0;
#else
    return 0;
#endif
}

static int salvage_mutant_overwrite(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_SALVAGE_MUTANT");
    return m && strcmp(m, "salvageoverwrite") == 0;
#else
    return 0;
#endif
}

/* Live k'-good-chunk probe directly against the stripe group (bypassing granule cache).
 * Returns true iff >= k' verified chunks answer and decode valid part header & footer bytes. */
static bool probe_ec_part_live(eng *db, const ec_record *rec)
{
    coldvol *cv = tier_cold(db);
    if (!cv || !cv->ops || !rec || rec->object_len < sizeof(part_header) + sizeof(part_footer))
        return false;
    chunk_geom g;
    if (chunk_geom_make(&g, rec->k, rec->m, rec->cell_bytes, rec->object_len) != 0)
        return false;
    cold_obj *obj = NULL;
    int rc;
    if (cv->ops->obj_open_ver)
        rc = cv->ops->obj_open_ver(cv->ctx, rec->oid, &g, rec->sums, rec->positions, rec->stripe_version, &obj);
    else if (cv->ops->obj_open_pos)
        rc = cv->ops->obj_open_pos(cv->ctx, rec->oid, &g, rec->sums, rec->positions, &obj);
    else
        rc = cv->ops->obj_open(cv->ctx, rec->oid, &g, rec->sums, &obj);
    if (rc != 0 || !obj)
        return false;
    part_header hdr;
    part_footer ftr;
    rc = cv->ops->obj_read(obj, 0, sizeof hdr, &hdr, 0, NULL);
    if (rc == 0)
        rc = cv->ops->obj_read(obj, rec->object_len - sizeof ftr, sizeof ftr, &ftr, 0, NULL);
    cv->ops->obj_close(obj);
    return rc == 0 && memcmp(hdr.magic, "TSDBPART", 8) == 0 && memcmp(ftr.magic, "TSDBEND1", 8) == 0;
}

static bool oid_in_list(const uint8_t oid[16], const uint8_t *oids, uint32_t noids)
{
    for (uint32_t i = 0; i < noids; i++)
        if (memcmp(oid, oids + (size_t)i * MK_OID, MK_OID) == 0)
            return true;
    return false;
}

/* Evaluates one .ec object record: counts positions permanently lost (DESTROYED or unwritten at degraded settle)
 * and whether any position is held by an OUT member (which may still return). */
static void eval_obj(const ec_record *rec, ec_salvage_pos_fn pos_fn, void *pos_ctx, bool *is_lost_out,
                     bool *has_out_out)
{
    unsigned k = rec->k;
    unsigned m = rec->m;
    unsigned npos = k + m;
    unsigned gone = 0;
    bool any_out = false;
    for (unsigned i = 0; i < npos; i++) {
        if (rec->positions != 0 && (i >= 32u || !(rec->positions & (1u << i)))) {
            gone++;
            continue;
        }
        int st = pos_fn(pos_ctx, rec, i);
        if (st == EC_SALV_DESTROYED)
            gone++;
        else if (st == EC_SALV_OUT)
            any_out = true;
    }
    unsigned surviving = gone <= npos ? npos - gone : 0;
    bool lost = salvage_mutant_notlost() ? (surviving <= k) : (surviving < k);
    if (is_lost_out)
        *is_lost_out = lost;
    if (has_out_out)
        *has_out_out = any_out;
}

static int cmp_part_key_block(const void *a, const void *b)
{
    const part *pa = *(const part *const *)a;
    const part *pb = *(const part *const *)b;
    if (pa->partition < pb->partition)
        return -1;
    if (pa->partition > pb->partition)
        return 1;
    if (pa->min_block < pb->min_block)
        return -1;
    if (pa->min_block > pb->min_block)
        return 1;
    return strcmp(pa->name, pb->name);
}

/* Retires `parts[0..n)` grouped by partition key via ec_swap_salvage_at. On the leader (`salvage_pos > 0`), releases
 * `db->unsettle_hold_pos` on the final partition group (or immediately under publish_lock if every part was already
 * dropped concurrently). When `retired_out` is non-NULL, marks `retired_out[k] = true` for each `parts[k]` actually
 * retired by this call; `shadowed_out` accumulates parts that shadowed lower-block parts. */
static int retire_grouped(eng *db, part **parts, size_t n, uint64_t salvage_pos, bool clear_hold, bool *retired_out,
                          size_t *shadowed_out)
{
    if (n > 1)
        qsort(parts, n, sizeof *parts, cmp_part_key_block);
    if (retired_out)
        memset(retired_out, 0, n * sizeof *retired_out);

    size_t i = 0;
    int rc = 0;
    while (i < n && rc == 0) {
        int64_t key = parts[i]->partition;
        size_t j = i + 1;
        while (j < n && parts[j]->partition == key)
            j++;
        bool is_last = (j == n);

        /* Filter out any part that was concurrently dropped before this group's swap. */
        part **live = malloc((j - i) * sizeof *live);
        size_t *live_idx = retired_out ? malloc((j - i) * sizeof *live_idx) : NULL;
        if (!live || (retired_out && !live_idx)) {
            free(live);
            free(live_idx);
            return TSDB_ERR_NOMEM;
        }
        size_t nlive = 0;
        pthread_mutex_lock(&db->lock);
        for (size_t k = i; k < j; k++) {
            if (parts[k]->dropped)
                continue;
            for (size_t idx = 0; idx < db->nparts; idx++) {
                if (db->parts[idx] == parts[k]) {
                    if (live_idx)
                        live_idx[nlive] = k;
                    live[nlive++] = parts[k];
                    break;
                }
            }
        }
        pthread_mutex_unlock(&db->lock);

        if (nlive > 0) {
            rc = ec_swap_salvage_at(db, live, nlive, false, salvage_pos, true, clear_hold && is_last, shadowed_out);
            if (rc == 0 && retired_out) {
                for (size_t k = 0; k < nlive; k++)
                    retired_out[live_idx[k]] = true;
            }
        } else if (clear_hold && is_last) {
            pthread_mutex_lock(&db->publish_lock);
            atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            pthread_mutex_unlock(&db->publish_lock);
        }
        free(live);
        free(live_idx);
        i = j;
    }
    return rc;
}
#endif

bool ec_eng_has_lost_obj(eng *db, ec_salvage_pos_fn pos_fn, void *pos_ctx)
{
    if (!db || !pos_fn)
        return false;
#ifndef TSDB_EC
    (void)pos_ctx;
    return false;
#else
    /* Never call pos_fn while holding db->lock (pos_fn may take cluster_copy or chunkpeer locks). Snapshot the
     * lightweight ec_record metadata needed (k, m, positions, stripe_version, oid) under db->lock first. */
    typedef struct {
        ec_record rec;
    } snap_rec;
    snap_rec *recs = NULL;
    size_t n = 0, cap = 0;
    bool oom = false;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        part *p = db->parts[i];
        struct ecpart *ep = atomic_load(&p->ec);
        if (p->dropped || !ep || ep->test_mark)
            continue;
        if (n == cap) {
            size_t nc = cap ? cap * 2 : 16;
            snap_rec *x = realloc(recs, nc * sizeof *x);
            if (!x) {
                oom = true;
                break;
            }
            recs = x;
            cap = nc;
        }
        recs[n].rec = ep->rec;
        recs[n].rec.sums = NULL;
        n++;
    }
    pthread_mutex_unlock(&db->lock);
    if (oom) {
        free(recs);
        return true; /* fail-safe: do not falsely claim nothing is lost on OOM */
    }

    bool found = false;
    for (size_t i = 0; i < n && !found; i++) {
        unsigned k = recs[i].rec.k, m = recs[i].rec.m, npos = k + m;
        unsigned gone = 0;
        for (unsigned pos = 0; pos < npos; pos++) {
            if (recs[i].rec.positions != 0 && (pos >= 32u || !(recs[i].rec.positions & (1u << pos)))) {
                gone++;
                continue;
            }
            if (pos_fn(pos_ctx, &recs[i].rec, pos) == EC_SALV_DESTROYED)
                gone++;
        }
        if (gone > m)
            found = true;
    }
    free(recs);
    return found;
#endif
}

#ifdef TSDB_EC
/* The last step of a salvage, with every lock, pin and reference but the caller's let go of: "dropped" or "restored" is
 * an answer like that of a write, so it waits until the ISR is back at min_isr (leader_answer; test_eccold salvage).
 * The markers are committed and carried out by now either way. TSDB_ERR_INDETERMINATE, with nothing in `why`, when the
 * leader was deposed (or the server stopped) meanwhile: the next leader may not hold the markers. */
static int salv_answer(eng *db, int rc)
{
    if (eng_test_mutant == MUT_LEADER_SALVAGE_ANSWER) { /* planted: answered at the commit point */
        leader_owed_take(db);
        return rc;
    }
    return leader_answer(db, rc);
}

/* From here on the drop may happen whatever the operator is told: a salvage that ends "outcome unknown" (deposed, the
 * server stopped) has this line in the log of the server that led, with the position to look for on the next leader. */
static void salv_say_marked(const eng *db, size_t n, uint64_t pos)
{
    fprintf(stderr, "tsdb: %s: salvage: the drop of %zu lost object(s) is in the log at position %" PRIu64
                    ", and is done once the replicas have it\n", db->dir, n, pos);
}
#endif

int ec_salvage_leader(eng *db, ec_salvage_pos_fn pos_fn, void *pos_ctx, bool force, ec_salvage_report *rep, char *why,
                      size_t wn)
{
    if (rep)
        memset(rep, 0, sizeof *rep);
    if (why && wn)
        why[0] = '\0';
    if (!db || !pos_fn)
        return TSDB_ERR_INVALID;
#ifndef TSDB_EC
    (void)pos_ctx;
    (void)force;
    if (why && wn)
        snprintf(why, wn, "volume salvage requires the erasure codec (TSDB_EC)");
    return TSDB_ERR_INVALID;
#else
    if (db->opt.read_only || db->opt.follow || db->rp) {
        if (why && wn)
            snprintf(why, wn, "volume salvage must run on the volume leader");
        return TSDB_ERR_READONLY;
    }
    if (!db->ec_cluster) {
        if (why && wn)
            snprintf(why, wn, "volume is not a cluster erasure-coded volume");
        return TSDB_ERR_INVALID;
    }
    if (eng_check(db)) {
        if (why && wn)
            snprintf(why, wn, "volume engine has failed");
        return TSDB_ERR_IO;
    }

    /* Step 1: snapshot candidate .ec parts with references under db->lock, then evaluate unlocked. */
    part **cand = NULL;
    size_t ncand = 0, ccap = 0;
    int rc = 0;
    pthread_mutex_lock(&db->lock);
    if (eng_check(db)) {
        rc = TSDB_ERR_IO;
    } else {
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            struct ecpart *ep = atomic_load(&p->ec);
            if (p->dropped || !ep || ep->test_mark)
                continue;
            if (ncand == ccap) {
                size_t nc = ccap ? ccap * 2 : 16;
                part **x = realloc(cand, nc * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                cand = x;
                ccap = nc;
            }
            part_ref(p);
            cand[ncand++] = p;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (rc != 0) {
        for (size_t i = 0; i < ncand; i++)
            part_unref(cand[i]);
        free(cand);
        return rc;
    }
    if (ncand == 0) {
        free(cand);
        return 0;
    }

    part **lost = calloc(ncand, sizeof *lost);
    if (!lost) {
        for (size_t i = 0; i < ncand; i++)
            part_unref(cand[i]);
        free(cand);
        return TSDB_ERR_NOMEM;
    }
    size_t nlost = 0;
    bool any_out = false;
    for (size_t i = 0; i < ncand; i++) {
        struct ecpart *ep = atomic_load(&cand[i]->ec);
        bool is_lost = false, has_out = false;
        if (ep && !ep->test_mark)
            eval_obj(&ep->rec, pos_fn, pos_ctx, &is_lost, &has_out);
        if (has_out)
            any_out = true;
        if (is_lost)
            lost[nlost++] = cand[i];
        else
            part_unref(cand[i]);
    }
    free(cand);

    if (any_out && !force) {
        for (size_t i = 0; i < nlost; i++)
            part_unref(lost[i]);
        free(lost);
        if (why && wn)
            snprintf(why, wn,
                     "refusing salvage while an OUT stripe holder may still return (declare it destroyed or pass --force)");
        return TSDB_ERR_LOCKED;
    }
    if (nlost == 0) {
        free(lost);
        return 0;
    }

    /* Step 1b: unless --force, refuse to drop a lost .ec part that still has a local settled_<P>.part copy on the
     * leader (still recoverable within keep_s without losing data). */
    if (!force) {
        for (size_t i = 0; i < nlost; i++) {
            char settled[sizeof lost[0]->name + 16];
            size_t nl = strlen(lost[i]->name);
            if (nl > 3 && strcmp(lost[i]->name + nl - 3, ".ec") == 0) {
                snprintf(settled, sizeof settled, "settled_%.*s.part", (int)(nl - 3), lost[i]->name);
                if (faccessat(db->dirfd, settled, F_OK, 0) == 0) {
                    struct ecpart *ep = atomic_load(&lost[i]->ec);
                    char hex[33] = {0};
                    if (ep)
                        chunk_oid_hex(ep->rec.oid, hex);
                    for (size_t k = 0; k < nlost; k++)
                        part_unref(lost[k]);
                    free(lost);
                    if (why && wn)
                        snprintf(why, wn,
                                 "lost object %s still has local %s copy (recoverable; pass --force to drop anyway)",
                                 hex, settled);
                    return TSDB_ERR_LOCKED;
                }
            }
        }
    }

    /* Step 2: pin all lost .ec parts (`p->settling = true`) under db->lock. If an in-flight conversion unsettle or
     * re-encode (started before peers were marked DESTROYED) is still unwinding, wait briefly before giving up. */
    size_t pinned = 0;
    for (int attempt = 0; attempt < 40; attempt++) {
        bool busy = false;
        pthread_mutex_lock(&db->lock);
        if (eng_check(db)) {
            rc = TSDB_ERR_IO;
        } else {
            for (size_t i = 0; i < nlost; i++) {
                part *p = lost[i];
                if (p->dropped)
                    continue;
                bool listed = false;
                for (size_t j = 0; j < db->nparts; j++) {
                    if (db->parts[j] == p) {
                        listed = true;
                        break;
                    }
                }
                if (listed && (p->settling || p->reencoding || p->merging)) {
                    busy = true;
                    break;
                }
            }
            if (!busy) {
                for (size_t i = 0; i < nlost; i++) {
                    part *p = lost[i];
                    if (p->dropped) {
                        part_unref(p);
                        continue;
                    }
                    bool listed = false;
                    for (size_t j = 0; j < db->nparts; j++) {
                        if (db->parts[j] == p) {
                            listed = true;
                            break;
                        }
                    }
                    if (!listed) {
                        part_unref(p);
                        continue;
                    }
                    p->settling = true;
                    lost[pinned++] = p;
                }
            }
        }
        pthread_mutex_unlock(&db->lock);
        if (!busy || rc != 0)
            break;
        if (atomic_load(&db->stop)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        if (attempt + 1 == 40) {
            rc = TSDB_ERR_LOCKED;
            break;
        }
        struct timespec ts = {0, 50 * 1000000L};
        nanosleep(&ts, NULL);
    }
    if (rc != 0 || pinned == 0) {
        if (rc != 0) {
            for (size_t i = 0; i < nlost; i++)
                part_unref(lost[i]);
        }
        free(lost);
        if (rc == TSDB_ERR_LOCKED && why && wn)
            snprintf(why, wn, "a lost .ec part is busy (merging, settling or re-encoding); retry");
        return rc;
    }

    if (pinned > 1)
        qsort(lost, pinned, sizeof *lost, cmp_part_key_block);

    ec_salvage_obj *robjs = rep ? calloc(pinned, sizeof *robjs) : NULL;
    if (rep && !robjs) {
        rc = TSDB_ERR_NOMEM;
        goto unpin;
    }
    size_t nrep = 0;
    size_t shadowed = 0;
    uint64_t rows_lost = 0;

    /* Step 3: commit one MK_DROP_OBJ per batch of up to MK_FILES_MAX oids, then retire on the leader. */
    size_t off = 0;
    while (off < pinned && rc == 0) {
        size_t batch = pinned - off;
        if (batch > MK_FILES_MAX)
            batch = MK_FILES_MAX;

        uint8_t *oids = malloc(batch * MK_OID);
        bool *did_retire = calloc(batch, sizeof *did_retire);
        if (!oids || !did_retire) {
            free(oids);
            free(did_retire);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        for (size_t i = 0; i < batch; i++) {
            struct ecpart *ep = atomic_load(&lost[off + i]->ec);
            memcpy(oids + i * MK_OID, ep->rec.oid, MK_OID);
        }

        uint64_t pos = 0;
        bool committed = false;
        jr_serial_lock(db);
        pthread_mutex_lock(&db->lock);
        bool still_ok = eng_check(db) == 0;
        bool hold_busy = atomic_load_explicit(&db->unsettle_hold_pos, memory_order_acquire) != 0;
        bool any_live = false;
        for (size_t i = 0; i < batch && still_ok && !hold_busy; i++) {
            if (lost[off + i]->dropped)
                continue;
            for (size_t j = 0; j < db->nparts; j++) {
                if (db->parts[j] == lost[off + i]) {
                    any_live = true;
                    break;
                }
            }
        }
        if (still_ok && !hold_busy && any_live) {
            pthread_mutex_lock(&db->buf_lock);
            uint64_t hold_pos = db->fno_next ? db->fno_next : 1;
            pthread_mutex_unlock(&db->buf_lock);
            atomic_store_explicit(&db->unsettle_hold_pos, hold_pos, memory_order_release);
        }
        pthread_mutex_unlock(&db->lock);

        if (!still_ok) {
            rc = TSDB_ERR_IO;
        } else if (hold_busy) {
            rc = TSDB_ERR_LOCKED;
            if (why && wn)
                snprintf(why, wn, "an unsettle or salvage is already in flight on this volume; retry");
        } else if (any_live) {
            mk m;
            memset(&m, 0, sizeof m);
            m.type = MK_DROP_OBJ;
            m.span = 1;
            m.u.drop_obj = (mk_drop_obj){.noids = (uint32_t)batch, .oids = oids};
            rc = jr_markers_append(db, &m, 1, "a DROP_OBJ marker was appended but its commit point did not come", &pos);
            if (rc == 0 && pos == 0)
                rc = TSDB_ERR_INVALID;
            if (rc == 0)
                salv_say_marked(db, batch, pos);
            if (rc == 0)
                rc = jr_markers_wait(db, pos, "a DROP_OBJ marker was appended but its commit point did not come");
            if (rc == 0) {
                committed = true;
                void (*lh)(struct eng *) = atomic_load(&ecsalvage_leader_crash_hook);
                if (lh)
                    lh(db);
                rc = retire_grouped(db, lost + off, batch, pos, true, did_retire, &shadowed);
                leader_owe(db, pos); /* the operator is told "dropped" by salv_answer */
            } else if (pos == 0) {
                atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            }
            if (committed && rc != 0 && eng_check(db) == 0)
                eng_fail(db, "salvage retire failed after MK_DROP_OBJ committed", EIO);
        }
        jr_serial_unlock(db);
        free(oids);

        if (rc == 0 && committed) {
            for (size_t i = 0; i < batch; i++) {
                if (!did_retire[i])
                    continue;
                part *p = lost[off + i];
                struct ecpart *ep = atomic_load(&p->ec);
                rows_lost += p->rows;
                if (robjs) {
                    memcpy(robjs[nrep].oid, ep->rec.oid, 16);
                    robjs[nrep].partition = p->partition;
                    robjs[nrep].rows = p->rows;
                    nrep++;
                }
            }
        }
        free(did_retire);
        off += batch;
    }

    if (rc == 0 && rep) {
        rep->objs = robjs;
        rep->nobjs = nrep;
        rep->shadowed = shadowed;
        rep->rows_lost = rows_lost;
        robjs = NULL;
    }
    free(robjs);

unpin:
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < pinned; i++)
        lost[i]->settling = false;
    pthread_mutex_unlock(&db->lock);
    for (size_t i = 0; i < pinned; i++)
        part_unref(lost[i]);
    free(lost);

    if (rc != 0 && why && wn && why[0] == '\0')
        snprintf(why, wn, "volume salvage failed: %s", tsdb_strerror(rc));
    return salv_answer(db, rc);
#endif
}

#ifdef TSDB_EC
struct salv_restore_item {
    part *p;
    struct bks_obj_entry oe;
    uint64_t backup_id;
    uint64_t backup_p;
    /* Pre-encoded object ready for MK_COLD swap: */
    bool encoded;
    ec_record new_rec;
    part_header nh;
    uint8_t *ib;
    size_t ilen;
    size_t tlen;
    part_footer nf;
};

static int cmp_salv_restore(const void *a, const void *b)
{
    const struct salv_restore_item *ia = a, *ib = b;
    if (ia->p->partition < ib->p->partition)
        return -1;
    if (ia->p->partition > ib->p->partition)
        return 1;
    if (ia->p->min_block < ib->p->min_block)
        return -1;
    if (ia->p->min_block > ib->p->min_block)
        return 1;
    return strcmp(ia->p->name, ib->p->name);
}

static int salv_verify_stripe_cb(void *ctx, uint64_t epoch, uint64_t stripe_ver)
{
    const struct bkrenc_ops *ops = ctx;
    if (ops && ops->verify_after)
        return ops->verify_after(ops->ctx, epoch, stripe_ver);
    return 0;
}
#endif

int ec_salvage_from_backup_leader(eng *db, ec_salvage_pos_fn pos_fn, void *pos_ctx,
                                  ec_salvage_backup_lookup_fn lookup_fn, void *lookup_ctx, const char *backup_root,
                                  const struct bkrenc_ops *renc_ops, const struct bkrenc_cfg *renc_cfg, bool force,
                                  ec_salvage_backup_report *rep, char *why, size_t wn)
{
    if (rep)
        memset(rep, 0, sizeof *rep);
    if (why && wn)
        why[0] = '\0';
    if (!db || !pos_fn || !lookup_fn || !backup_root || !backup_root[0] || !renc_ops || !renc_ops->prepare ||
        !renc_ops->put_stream)
        return TSDB_ERR_INVALID;
#ifndef TSDB_EC
    (void)pos_ctx;
    (void)lookup_ctx;
    (void)renc_cfg;
    (void)force;
    if (why && wn)
        snprintf(why, wn, "volume salvage --from-backup requires the erasure codec (TSDB_EC)");
    return TSDB_ERR_INVALID;
#else
    if (db->opt.read_only || db->opt.follow || db->rp) {
        if (why && wn)
            snprintf(why, wn, "volume salvage must run on the volume leader");
        return TSDB_ERR_READONLY;
    }
    if (!db->ec_cluster) {
        if (why && wn)
            snprintf(why, wn, "volume is not a cluster erasure-coded volume");
        return TSDB_ERR_INVALID;
    }
    if (eng_check(db)) {
        if (why && wn)
            snprintf(why, wn, "volume engine has failed");
        return TSDB_ERR_IO;
    }

    /* Step 1: snapshot candidate .ec parts with references under db->lock, then evaluate unlocked. */
    part **cand = NULL;
    size_t ncand = 0, ccap = 0;
    int rc = 0;
    pthread_mutex_lock(&db->lock);
    if (eng_check(db)) {
        rc = TSDB_ERR_IO;
    } else {
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            struct ecpart *ep = atomic_load(&p->ec);
            if (p->dropped || !ep || ep->test_mark)
                continue;
            if (ncand == ccap) {
                size_t nc = ccap ? ccap * 2 : 16;
                part **x = realloc(cand, nc * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                cand = x;
                ccap = nc;
            }
            part_ref(p);
            cand[ncand++] = p;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (rc != 0) {
        for (size_t i = 0; i < ncand; i++)
            part_unref(cand[i]);
        free(cand);
        return rc;
    }
    if (ncand == 0) {
        free(cand);
        return 0;
    }

    struct salv_restore_item *to_restore = calloc(ncand, sizeof *to_restore);
    part **to_drop = calloc(ncand, sizeof *to_drop);
    if (!to_restore || !to_drop) {
        for (size_t i = 0; i < ncand; i++)
            part_unref(cand[i]);
        free(cand);
        free(to_restore);
        free(to_drop);
        return TSDB_ERR_NOMEM;
    }

    size_t nrestore = 0, ndrop = 0, untouched = 0;
    bool any_out = false;
    bool mut_overwrite = salvage_mutant_overwrite();

    /* Step 2: for every listed .ec part, probe live k' good chunks first; NEVER touch any object that is not lost. */
    for (size_t i = 0; i < ncand; i++) {
        part *p = cand[i];
        struct ecpart *ep = atomic_load(&p->ec);
        if (!ep || ep->test_mark) {
            part_unref(p);
            continue;
        }
        bool meta_lost = false, has_out = false;
        eval_obj(&ep->rec, pos_fn, pos_ctx, &meta_lost, &has_out);
        if (has_out)
            any_out = true;

        bool live_ok = (meta_lost || mut_overwrite) ? probe_ec_part_live(db, &ep->rec) : true;
        bool is_lost = meta_lost && !live_ok;

        if (!is_lost && mut_overwrite && live_ok) {
            /* Planted mutant `salvageoverwrite`: if a healthy object exists in backup, wrongly overwrite it. */
            struct bks_obj_entry moe;
            uint64_t mbid = 0, mbp = 0;
            char mwhy[128] = "";
            int mrc = lookup_fn(lookup_ctx, ep->rec.oid, &moe, &mbid, &mbp, mwhy, sizeof mwhy);
            if (mrc == 1) {
                char hex[33];
                chunk_oid_hex(ep->rec.oid, hex);
                fprintf(stderr, "tsdb: MUTANT: salvageoverwrite: overwriting non-lost object %s (%s)\n", hex, p->name);
                to_restore[nrestore].p = p;
                to_restore[nrestore].oe = moe;
                to_restore[nrestore].backup_id = mbid;
                to_restore[nrestore].backup_p = mbp;
                nrestore++;
                continue;
            }
        }

        if (!is_lost) {
            untouched++;
            part_unref(p);
            continue;
        }

        /* Confirmed lost (< k' good chunks): search newest complete verified backup holding this oid. */
        struct bks_obj_entry oe;
        uint64_t bid = 0, bp = 0;
        int lrc = lookup_fn(lookup_ctx, ep->rec.oid, &oe, &bid, &bp, why, wn);
        if (lrc < 0) {
            rc = lrc;
            part_unref(p);
            for (size_t j = i + 1; j < ncand; j++)
                part_unref(cand[j]);
            break;
        }
        if (lrc == 1) {
            if (oe.size != ep->rec.object_len || oe.xxh64 != ep->rec.object_xxh64) {
                char hex[33];
                chunk_oid_hex(ep->rec.oid, hex);
                if (why && wn)
                    snprintf(why, wn,
                             "backup %" PRIu64 " object %s does not match live .ec record (size %" PRIu64 "/%" PRIu64
                             " xxh64 %016" PRIx64 "/%016" PRIx64 ")",
                             bid, hex, oe.size, ep->rec.object_len, oe.xxh64, ep->rec.object_xxh64);
                rc = TSDB_ERR_CORRUPT;
                part_unref(p);
                for (size_t j = i + 1; j < ncand; j++)
                    part_unref(cand[j]);
                break;
            }
            to_restore[nrestore].p = p;
            to_restore[nrestore].oe = oe;
            to_restore[nrestore].backup_id = bid;
            to_restore[nrestore].backup_p = bp;
            nrestore++;
        } else {
            to_drop[ndrop++] = p;
        }
    }
    free(cand);
    cand = NULL;

    if (rc != 0) {
        for (size_t i = 0; i < nrestore; i++)
            part_unref(to_restore[i].p);
        for (size_t i = 0; i < ndrop; i++)
            part_unref(to_drop[i]);
        free(to_restore);
        free(to_drop);
        return rc;
    }

    if (any_out && !force) {
        for (size_t i = 0; i < nrestore; i++)
            part_unref(to_restore[i].p);
        for (size_t i = 0; i < ndrop; i++)
            part_unref(to_drop[i]);
        free(to_restore);
        free(to_drop);
        if (why && wn)
            snprintf(why, wn,
                     "refusing salvage while an OUT stripe holder may still return (declare it destroyed or pass --force)");
        return TSDB_ERR_LOCKED;
    }

    if (nrestore == 0 && ndrop == 0) {
        free(to_restore);
        free(to_drop);
        if (rep)
            rep->untouched = untouched;
        return 0;
    }

    /* For objects about to be dropped (not in backup), preserve local settled_<P>.part refusal unless --force. */
    if (!force && ndrop > 0) {
        for (size_t i = 0; i < ndrop; i++) {
            char settled[sizeof to_drop[0]->name + 16];
            size_t nl = strlen(to_drop[i]->name);
            if (nl > 3 && strcmp(to_drop[i]->name + nl - 3, ".ec") == 0) {
                snprintf(settled, sizeof settled, "settled_%.*s.part", (int)(nl - 3), to_drop[i]->name);
                if (faccessat(db->dirfd, settled, F_OK, 0) == 0) {
                    struct ecpart *ep = atomic_load(&to_drop[i]->ec);
                    char hex[33] = {0};
                    if (ep)
                        chunk_oid_hex(ep->rec.oid, hex);
                    for (size_t k = 0; k < nrestore; k++)
                        part_unref(to_restore[k].p);
                    for (size_t k = 0; k < ndrop; k++)
                        part_unref(to_drop[k]);
                    free(to_restore);
                    free(to_drop);
                    if (why && wn)
                        snprintf(why, wn,
                                 "lost object %s still has local %s copy (recoverable; pass --force to drop anyway)",
                                 hex, settled);
                    return TSDB_ERR_LOCKED;
                }
            }
        }
    }

    /* Fail fast before pinning or dropping anything if restored objects need a healthy UP stripe group. */
    if (nrestore > 0) {
        unsigned tk = 0, tm = 0;
        uint64_t tep = 0, tsv = 0;
        rc = renc_ops->prepare(renc_ops->ctx, &tk, &tm, &tep, &tsv);
        if (rc != 0) {
            for (size_t i = 0; i < nrestore; i++)
                part_unref(to_restore[i].p);
            for (size_t i = 0; i < ndrop; i++)
                part_unref(to_drop[i]);
            free(to_restore);
            free(to_drop);
            if (why && wn)
                snprintf(why, wn,
                         "stripe group is not writable / not all k+m positions are UP (%s); replace destroyed storage "
                         "nodes before salvage --from-backup",
                         tsdb_strerror(rc));
            return rc;
        }
    }

    /* Step 3: pin all target parts (to_restore with settling+reencoding, to_drop with settling) under db->lock. */
    size_t pin_r = 0, pin_d = 0;
    for (int attempt = 0; attempt < 40; attempt++) {
        bool busy = false;
        pthread_mutex_lock(&db->lock);
        if (eng_check(db)) {
            rc = TSDB_ERR_IO;
        } else {
            for (size_t i = 0; i < nrestore && !busy; i++) {
                part *p = to_restore[i].p;
                if (p->dropped)
                    continue;
                for (size_t j = 0; j < db->nparts; j++) {
                    if (db->parts[j] == p && (p->settling || p->reencoding || p->merging)) {
                        busy = true;
                        break;
                    }
                }
            }
            for (size_t i = 0; i < ndrop && !busy; i++) {
                part *p = to_drop[i];
                if (p->dropped)
                    continue;
                for (size_t j = 0; j < db->nparts; j++) {
                    if (db->parts[j] == p && (p->settling || p->reencoding || p->merging)) {
                        busy = true;
                        break;
                    }
                }
            }
            if (!busy) {
                for (size_t i = 0; i < nrestore; i++) {
                    part *p = to_restore[i].p;
                    bool listed = false;
                    if (!p->dropped) {
                        for (size_t j = 0; j < db->nparts; j++)
                            if (db->parts[j] == p) {
                                listed = true;
                                break;
                            }
                    }
                    if (!listed) {
                        part_unref(p);
                        continue;
                    }
                    p->settling = true;
                    p->reencoding = true;
                    to_restore[pin_r++] = to_restore[i];
                }
                for (size_t i = 0; i < ndrop; i++) {
                    part *p = to_drop[i];
                    bool listed = false;
                    if (!p->dropped) {
                        for (size_t j = 0; j < db->nparts; j++)
                            if (db->parts[j] == p) {
                                listed = true;
                                break;
                            }
                    }
                    if (!listed) {
                        part_unref(p);
                        continue;
                    }
                    p->settling = true;
                    to_drop[pin_d++] = p;
                }
            }
        }
        pthread_mutex_unlock(&db->lock);
        if (!busy || rc != 0)
            break;
        if (atomic_load(&db->stop)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        if (attempt + 1 == 40) {
            rc = TSDB_ERR_LOCKED;
            break;
        }
        struct timespec ts = {0, 50 * 1000000L};
        nanosleep(&ts, NULL);
    }
    if (rc != 0 || (pin_r == 0 && pin_d == 0)) {
        if (rc != 0) {
            for (size_t i = 0; i < nrestore; i++)
                part_unref(to_restore[i].p);
            for (size_t i = 0; i < ndrop; i++)
                part_unref(to_drop[i]);
        }
        free(to_restore);
        free(to_drop);
        if (rc == TSDB_ERR_LOCKED && why && wn)
            snprintf(why, wn, "a lost .ec part is busy (merging, settling or re-encoding); retry");
        if (rc == 0 && rep)
            rep->untouched = untouched;
        return rc;
    }

    if (pin_r > 1)
        qsort(to_restore, pin_r, sizeof *to_restore, cmp_salv_restore);
    if (pin_d > 1)
        qsort(to_drop, pin_d, sizeof *to_drop, cmp_part_key_block);

    ec_salvage_restored_obj *rest_rep = (rep && pin_r > 0) ? calloc(pin_r, sizeof *rest_rep) : NULL;
    ec_salvage_obj *drop_rep = (rep && pin_d > 0) ? calloc(pin_d, sizeof *drop_rep) : NULL;
    bool put_active = false;
    if ((rep && pin_r > 0 && !rest_rep) || (rep && pin_d > 0 && !drop_rep)) {
        rc = TSDB_ERR_NOMEM;
        goto cleanup;
    }

    if (pin_r > 0) {
        atomic_fetch_add_explicit(&db->cold_put_active, 1, memory_order_seq_cst);
        put_active = true;
    }

    /* Step 4: verify & re-encode ALL backup-recoverable objects onto V's live stripe group BEFORE committing any
     * MK_COLD or MK_DROP_OBJ marker, so a corrupt backup file or stripe outage aborts cleanly with zero mutations. */
    for (size_t i = 0; i < pin_r && rc == 0; i++) {
        struct salv_restore_item *it = &to_restore[i];
        rc = bkrenc_reencode_one(backup_root, &it->oe, true, renc_ops, renc_cfg, &it->new_rec, &it->nh, &it->ib,
                                 &it->ilen, &it->tlen, &it->nf, why, wn);
        if (rc == 0) {
            it->encoded = true;
            if (it->nh.granule_rows != db->granule_rows || it->nh.wal_seq != it->p->wal_seq ||
                it->nf.index_hash != it->p->index_hash) {
                char hex[33];
                chunk_oid_hex(it->oe.oid, hex);
                if (why && wn)
                    snprintf(why, wn,
                             "backup %" PRIu64 " decoded part %s does not match live .ec metadata (granule_rows %" PRIu32
                             "/%" PRIu32 " wal_seq %" PRIu64 "/%" PRIu64 " index_hash %016" PRIx64 "/%016" PRIx64 ")",
                             it->backup_id, hex, it->nh.granule_rows, db->granule_rows, it->nh.wal_seq, it->p->wal_seq,
                             it->nf.index_hash, it->p->index_hash);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
        }
    }

    /* Step 5: commit MK_COLD + leader swap for each re-encoded object. */
    size_t nrest_done = 0;
    for (size_t i = 0; i < pin_r && rc == 0; i++) {
        struct salv_restore_item *it = &to_restore[i];
        struct ecpart *ep = atomic_load(&it->p->ec);
        uint8_t old_oid[16];
        memcpy(old_oid, ep->rec.oid, 16);
        int64_t part_key = it->p->partition;
        uint64_t part_rows = it->p->rows;

        rc = eccold_salvage_replace(db, it->p, &it->new_rec, &it->nh, sizeof it->nh, it->ib, it->ilen, it->tlen,
                                    &it->nf, sizeof it->nf, salv_verify_stripe_cb, (void *)renc_ops);
        if (rc == 0) {
            /* Unpin and release our ref immediately so ecgc_last_unref frees the old_oid hold. */
            pthread_mutex_lock(&db->lock);
            it->p->settling = false;
            it->p->reencoding = false;
            pthread_cond_broadcast(&db->merged_cv);
            pthread_mutex_unlock(&db->lock);
            part_unref(it->p);
            it->p = NULL;
            if (rest_rep) {
                memcpy(rest_rep[nrest_done].old_oid, old_oid, 16);
                memcpy(rest_rep[nrest_done].new_oid, it->new_rec.oid, 16);
                rest_rep[nrest_done].partition = part_key;
                rest_rep[nrest_done].rows = part_rows;
                rest_rep[nrest_done].backup_id = it->backup_id;
                rest_rep[nrest_done].backup_p = it->backup_p;
            }
            nrest_done++;
        }
    }
    if (rc == 0 && put_active) {
        atomic_fetch_sub_explicit(&db->cold_put_active, 1, memory_order_seq_cst);
        put_active = false;
    }

    /* Step 6: drop remaining lost objects (not in any complete backup) via MK_DROP_OBJ. */
    size_t ndrop_done = 0;
    size_t shadowed = 0;
    uint64_t rows_lost = 0;
    size_t off = 0;
    while (off < pin_d && rc == 0) {
        size_t batch = pin_d - off;
        if (batch > MK_FILES_MAX)
            batch = MK_FILES_MAX;

        uint8_t *oids = malloc(batch * MK_OID);
        bool *did_retire = calloc(batch, sizeof *did_retire);
        if (!oids || !did_retire) {
            free(oids);
            free(did_retire);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        for (size_t i = 0; i < batch; i++) {
            struct ecpart *ep = atomic_load(&to_drop[off + i]->ec);
            memcpy(oids + i * MK_OID, ep->rec.oid, MK_OID);
        }

        uint64_t pos = 0;
        bool committed = false;
        jr_serial_lock(db);
        pthread_mutex_lock(&db->lock);
        bool still_ok = eng_check(db) == 0;
        bool hold_busy = atomic_load_explicit(&db->unsettle_hold_pos, memory_order_acquire) != 0;
        bool any_live = false;
        for (size_t i = 0; i < batch && still_ok && !hold_busy; i++) {
            if (to_drop[off + i]->dropped)
                continue;
            for (size_t j = 0; j < db->nparts; j++) {
                if (db->parts[j] == to_drop[off + i]) {
                    any_live = true;
                    break;
                }
            }
        }
        if (still_ok && !hold_busy && any_live) {
            pthread_mutex_lock(&db->buf_lock);
            uint64_t hold_pos = db->fno_next ? db->fno_next : 1;
            pthread_mutex_unlock(&db->buf_lock);
            atomic_store_explicit(&db->unsettle_hold_pos, hold_pos, memory_order_release);
        }
        pthread_mutex_unlock(&db->lock);

        if (!still_ok) {
            rc = TSDB_ERR_IO;
        } else if (hold_busy) {
            rc = TSDB_ERR_LOCKED;
            if (why && wn)
                snprintf(why, wn, "an unsettle or salvage is already in flight on this volume; retry");
        } else if (any_live) {
            mk m;
            memset(&m, 0, sizeof m);
            m.type = MK_DROP_OBJ;
            m.span = 1;
            m.u.drop_obj = (mk_drop_obj){.noids = (uint32_t)batch, .oids = oids};
            rc = jr_markers_append(db, &m, 1, "a DROP_OBJ marker was appended but its commit point did not come", &pos);
            if (rc == 0 && pos == 0)
                rc = TSDB_ERR_INVALID;
            if (rc == 0)
                salv_say_marked(db, batch, pos);
            if (rc == 0)
                rc = jr_markers_wait(db, pos, "a DROP_OBJ marker was appended but its commit point did not come");
            if (rc == 0) {
                committed = true;
                void (*lh)(struct eng *) = atomic_load(&ecsalvage_leader_crash_hook);
                if (lh)
                    lh(db);
                rc = retire_grouped(db, to_drop + off, batch, pos, true, did_retire, &shadowed);
                leader_owe(db, pos); /* as in ec_salvage_leader */
            } else if (pos == 0) {
                atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            }
            if (committed && rc != 0 && eng_check(db) == 0)
                eng_fail(db, "salvage retire failed after MK_DROP_OBJ committed", EIO);
        }
        jr_serial_unlock(db);
        free(oids);

        if (rc == 0 && committed) {
            for (size_t i = 0; i < batch; i++) {
                if (!did_retire[i])
                    continue;
                part *p = to_drop[off + i];
                struct ecpart *ep = atomic_load(&p->ec);
                rows_lost += p->rows;
                if (drop_rep) {
                    memcpy(drop_rep[ndrop_done].oid, ep->rec.oid, 16);
                    drop_rep[ndrop_done].partition = p->partition;
                    drop_rep[ndrop_done].rows = p->rows;
                }
                ndrop_done++;
            }
        }
        free(did_retire);
        off += batch;
    }

    if (rc == 0 && rep) {
        rep->restored = nrest_done;
        rep->dropped = ndrop_done;
        rep->untouched = untouched;
        rep->shadowed = shadowed;
        rep->rows_lost = rows_lost;
        rep->restored_objs = rest_rep;
        rep->dropped_objs = drop_rep;
        rest_rep = NULL;
        drop_rep = NULL;
    }

cleanup:
    free(rest_rep);
    free(drop_rep);
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < pin_r; i++) {
        if (to_restore[i].p) {
            to_restore[i].p->settling = false;
            to_restore[i].p->reencoding = false;
        }
    }
    for (size_t i = 0; i < pin_d; i++) {
        if (to_drop[i])
            to_drop[i]->settling = false;
    }
    pthread_cond_broadcast(&db->merged_cv);
    pthread_mutex_unlock(&db->lock);
    bool discard_puts = rc != 0 && rc != TSDB_ERR_INDETERMINATE && !eng_check(db);
    for (size_t i = 0; i < pin_r; i++) {
        if (discard_puts && to_restore[i].encoded && to_restore[i].p != NULL)
            ecsettle_gc_object(db, &to_restore[i].new_rec);
        if (to_restore[i].p)
            part_unref(to_restore[i].p);
        if (to_restore[i].encoded)
            ec_record_free(&to_restore[i].new_rec);
        free(to_restore[i].ib);
    }
    if (put_active) {
        atomic_fetch_sub_explicit(&db->cold_put_active, 1, memory_order_seq_cst);
        put_active = false;
    }
    for (size_t i = 0; i < pin_d; i++) {
        if (to_drop[i])
            part_unref(to_drop[i]);
    }
    free(to_restore);
    free(to_drop);

    if (rc != 0 && why && wn && why[0] == '\0')
        snprintf(why, wn, "volume salvage --from-backup failed: %s", tsdb_strerror(rc));
    return salv_answer(db, rc);
#endif
}

int ec_salvage_apply(eng *db, uint64_t pos, const mk *m)
{
    if (!db || !m || m->type != MK_DROP_OBJ)
        return TSDB_ERR_INVALID;
#ifndef TSDB_EC
    (void)pos;
    fprintf(stderr, "tsdb: %s: MK_DROP_OBJ at pos %" PRIu64 " needs the erasure codec (TSDB_EC)\n", db->dir, pos);
    return TSDB_ERR_INVALID;
#else
    if (eng_check(db))
        return TSDB_ERR_IO;

    const mk_drop_obj *d = &m->u.drop_obj;
    part **in = NULL;
    size_t n = 0, cap = 0;
    int rc = 0;
    int64_t t0 = eng_mono_ms();

    for (;;) {
        n = 0;
        rc = 0;
        bool busy = false;
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            struct ecpart *ep = atomic_load(&p->ec);
            if (p->dropped || !ep || ep->test_mark)
                continue;
            if (!oid_in_list(ep->rec.oid, d->oids, d->noids))
                continue;
            if (p->settling || p->reencoding || p->merging) {
                busy = true;
                break;
            }
            if (n == cap) {
                size_t nc = cap ? cap * 2 : 8;
                part **x = realloc(in, nc * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                in = x;
                cap = nc;
            }
            part_ref(p);
            p->settling = true;
            in[n++] = p;
        }
        if (busy || rc != 0) {
            for (size_t i = 0; i < n; i++)
                in[i]->settling = false;
        }
        pthread_mutex_unlock(&db->lock);

        if (busy) {
            for (size_t i = 0; i < n; i++)
                part_unref(in[i]);
            n = 0;
            if (atomic_load_explicit(&db->stop, memory_order_acquire) ||
                atomic_load_explicit(&db->replica_stop, memory_order_acquire) || eng_check(db) != 0 ||
                eng_mono_ms() - t0 >= 10000) {
                rc = TSDB_ERR_LOCKED;
                break;
            }
            uint64_t gen = replica_mu_drop(db);
            struct timespec ts = {0, 50 * 1000000L};
            nanosleep(&ts, NULL);
            if (replica_mu_retake(db, gen)) {
                rc = RP_AGAIN;
                break;
            }
            continue;
        }
        break;
    }

    if (rc != 0) {
        for (size_t i = 0; i < n; i++)
            part_unref(in[i]);
        free(in);
        return rc;
    }
    if (n == 0) {
        free(in);
        return 0; /* idempotent replay: all named .ec parts already retired or dropped */
    }

    rc = retire_grouped(db, in, n, 0, false, NULL, NULL);

    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < n; i++)
        in[i]->settling = false;
    pthread_mutex_unlock(&db->lock);
    for (size_t i = 0; i < n; i++)
        part_unref(in[i]);
    free(in);

    if (rc != 0 && rc != RP_AGAIN)
        fprintf(stderr, "tsdb: %s: MK_DROP_OBJ at pos %" PRIu64 " failed: %s\n", db->dir, pos, tsdb_strerror(rc));
    return rc;
#endif
}
