/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Deletes and replaces of a time range of one series (tomb.c has the design).
 *
 * A delete is committed like a large insert: the memtable is flushed first, so
 * every row acknowledged before the delete is in a part with a lower block
 * number, then the tombstone parts are committed through parts_commit (one
 * intent for several) and published under publish_lock. Which partitions get
 * one: those whose listed parts hold rows of the series in the range, once
 * before publish_lock (their tombstone parts are written and synced outside
 * it, so writers do not wait for that) and again under it, for parts listed in
 * between. Block numbers are assigned under that lock, so a part published
 * later is newer than the delete and needs no tombstone.
 *
 * A replace commits its tombstone parts and the parts of its new rows as one
 * commit, the tombstone parts first: they get the lower block numbers, so the
 * tombstones hide the old rows and not the new ones, and readers see the old
 * range or the new one, never a mix.
 */
#include "internal.h"
#include "summary.h"

#include <stdlib.h>

/* 1 if part p holds rows of series s in [start, end), 0 if not, TSDB_ERR_IO when its mapping fails (busguard.h:
 * guarded, so a bad part fails the delete or replace, never the process) */
static int part_has(const part *p, uint32_t s, int64_t start, int64_t end)
{
    uint32_t gi, gj;
    int rc = part_find_g(p, "delete", false, s, start, end, &gi, &gj);
    return rc ? rc : gi < gj;
}

/* Writes a pending tombstone-only part for [start, end) of series in one partition. */
static int tomb_part(eng *db, uint32_t series, int64_t partition, int64_t start, int64_t end, part **out)
{
    int64_t lo, hi;
    partition_range(db, partition, &lo, &hi);
    tomb t = {.series = series, .start = MAX(start, lo), .end = MIN(end, hi)};
    part_writer w;
    int rc = pw_begin(&w, db, partition, 0);
    if (rc)
        return rc;
    if ((rc = pw_set_tombs(&w, &t, 1)) != 0) {
        pw_abort(&w);
        return rc;
    }
    return pw_finish_pending(&w, 0, 0, 0, out);
}

/* The partitions, ascending, whose listed parts hold rows of the series in [start, end). */
static int range_partitions(eng *db, uint32_t series, int64_t start, int64_t end, int64_t **out, size_t *n)
{
    *n = 0;
    pthread_mutex_lock(&db->lock);
    int64_t *ps = malloc((db->nparts ? db->nparts : 1) * sizeof *ps);
    int rc = ps ? 0 : TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < db->nparts; i++) {
        part *p = db->parts[i]; /* sorted by partition */
        if (p->max_ts < start || p->min_ts >= end || (*n && ps[*n - 1] == p->partition))
            continue;
        int h = part_has(p, series, start, end);
        if (h < 0)
            rc = h;
        else if (h)
            ps[(*n)++] = p->partition;
    }
    pthread_mutex_unlock(&db->lock);
    if (rc) {
        free(ps);
        ps = NULL;
        *n = 0;
    }
    *out = ps;
    return rc;
}

/* Exact check for whether any listed part of `partition` actually holds a row of `series` in [start, end).
 *
 * range_partitions() uses part_has() -> part_find(), which tests granule [ts_min, ts_max] bounds only.
 * On a replicated leader, jr_serial + lw_fence + mt_flush guarantee that no new row of (series, [start, end))
 * can be listed between `before` and `now`, but concurrent merges (including TTL rewrites) and flushes of
 * non-overlapping small writes (< start and >= end) do not take jr_serial and can pack rows from both sides
 * of [start, end) into a single granule whose [ts_min, ts_max] straddles [start, end) while holding zero rows
 * inside it.
 *
 * Called under publish_lock (and jr_serial, cls_rw read). Never decodes an .ec part under publish_lock
 * (src/eccache.h): no .ec part can appear under jr_serial anyway, so an .ec match is treated as a real hit.
 * Returns 1 if a row (or unexpected .ec match) is found, 0 if proven absent, or a negative TSDB_ERR_* on error. */
static int partition_has_row(eng *db, int64_t partition, uint32_t series, int64_t start, int64_t end)
{
    typedef struct {
        part *p;
        uint32_t g;
    } straddle;
    straddle *chk = NULL;
    size_t nchk = 0, cap = 0;
    uint32_t max_grows = 0;
    int res = 0;

    pthread_mutex_lock(&db->lock);
    size_t lo = 0, hi = db->nparts;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (db->parts[mid]->partition < partition)
            lo = mid + 1;
        else
            hi = mid;
    }
    for (size_t i = lo; res == 0 && i < db->nparts && db->parts[i]->partition == partition; i++) {
        part *p = db->parts[i];
        if (p->max_ts < start || p->min_ts >= end)
            continue;
        uint32_t gi, gj;
        res = part_find_g(p, "delete", false, series, start, end, &gi, &gj); /* index reads guarded: busguard.h */
        for (uint32_t g = gi; res == 0 && g < gj; g++) {
            /* part_find guarantees gx_ts_max(p, g) >= start && gx_ts_min(p, g) < end.
             * If either endpoint lies in [start, end), the granule definitely holds an in-range row. */
            int64_t mn, mx;
            if ((res = gx_bounds_g(p, "delete", g, &mn, &mx)) != 0)
                break;
            if (mn >= start || mx < end) {
                res = 1;
                break;
            }
            /* Straddling granule (gx_ts_min < start && gx_ts_max >= end). An .ec part cannot appear under
             * jr_serial (and ec_granule_read must not run under publish_lock), so treat it as a real hit. */
            if (atomic_load_explicit(&p->ec, memory_order_acquire) != NULL) {
                res = 1;
                break;
            }
            if (nchk == cap) {
                size_t nc = cap ? cap * 2 : 8;
                straddle *x = realloc(chk, nc * sizeof *x);
                if (!x) {
                    res = TSDB_ERR_NOMEM;
                    break;
                }
                chk = x;
                cap = nc;
            }
            part_ref(p);
            chk[nchk++] = (straddle){p, g};
            if (p->grows > max_grows)
                max_grows = p->grows;
        }
    }
    pthread_mutex_unlock(&db->lock);

    if (res == 0 && nchk > 0) {
        codec_ctx *cc = codec_new();
        int64_t *ts = malloc((size_t)MAX(max_grows, 1u) * sizeof *ts);
        if (!cc || !ts) {
            res = TSDB_ERR_NOMEM;
        } else {
            for (size_t i = 0; res == 0 && i < nchk; i++) {
                granule gl;
                int rc = gx_load_g(chk[i].p, "delete", chk[i].g, GW_LOC | GW_TWEND, &gl);
                if (rc != 0) {
                    res = rc;
                    break;
                }
                if (granule_is_summary(&gl)) {
                    res = 1;
                    break;
                }
                rc = granule_read_map(cc, chk[i].p, &gl, 0, ts, NULL, chk[i].p->grows, true);
                if (rc != 0) {
                    res = rc;
                    break;
                }
                /* ts[0..gl.count) is strictly ascending (verified by granule_read_map). */
                uint32_t a = 0, b = gl.count;
                while (a < b) {
                    uint32_t m = a + (b - a) / 2;
                    if (ts[m] < start)
                        a = m + 1;
                    else
                        b = m;
                }
                if (a < gl.count && ts[a] < end)
                    res = 1;
            }
        }
        free(ts);
        codec_free(cc);
    }
    for (size_t i = 0; i < nchk; i++)
        part_unref(chk[i].p);
    free(chk);
    return res;
}

static int add_tomb_part(eng *db, uint32_t series, int64_t partition, int64_t start, int64_t end, part_list *l)
{
    if (l->n == l->cap) {
        part **x = realloc(l->p, (l->cap * 2 + 1) * sizeof *x);
        if (!x)
            return TSDB_ERR_NOMEM;
        l->p = x;
        l->cap = l->cap * 2 + 1;
    }
    part *t = NULL;
    int rc = tomb_part(db, series, partition, start, end, &t);
    if (rc == 0 && t)
        l->p[l->n++] = t;
    return rc;
}

int eng_replace_range_ex(eng *db, int type, uint32_t series, int64_t start, int64_t end, const int64_t *ts,
                         const void *v, size_t n, uint32_t write_flags)
{
    if (db->opt.read_only || db->rp) /* a replica gets deletes as markers (replica.c) */
        return TSDB_ERR_READONLY;
    if ((write_flags & ~(uint32_t)TSDB_WRITE_EXACT) != 0)
        return TSDB_ERR_INVALID;
    int st = eng_series_type(db, series);
    if (st < 0 || (n && (type != st || !ts || !v)))
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++)
        if (ts[i] < start || ts[i] >= end)
            return TSDB_ERR_INVALID;
    if (start >= end)
        return 0;
    int rc = eng_check(db);
    if (rc)
        return rc;
    if ((rc = summary_check_delete(db, series, start, end)) != 0)
        return rc;
    if (n && (rc = summary_check_write(db, NULL, series, ts, n)) != 0)
        return rc;

    const tsdb_write_idemp *idemp = (cur_write_idemp && cur_write_idemp->seq && db->sess) ? cur_write_idemp : NULL;
    struct sess_guard sg;
    if (idemp) {
        sess_tab_lock_session(db, idemp->session, &sg);
        if (sess_tab_seen(db->sess, idemp->session, idemp->seq)) {
            sess_tab_unlock_session(db->sess, &sg);
            return leader_seen(db);
        }
    }

    if (n && (rc = eng_check_part_cap(db, NULL, series, ts, n, -1, 0)) != 0) {
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }

    /* rows acknowledged before this call get older block numbers than its parts; small writes into the range wait
     * from here until they are published (lw_fence) */
    lw_fence f;
    lw_fence_range(&f, series, start, end);
    feed_commit fc;
    bool fw = feed_write_begin(db, &fc, n ? MK_OP_REPLACE : MK_OP_DELETE, series, start, end);
    if (lw_enter(db, &f) && (rc = leader_unappended(mt_flush(db))) != 0) { /* nothing of this call appended yet */
        lw_leave(db, &f);
        feed_write_end(db, fw);
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }
    /* Re-check summary horizon guards under lw_fence so concurrent summary_select_locked cannot race past us. */
    if ((rc = summary_check_delete(db, series, start, end)) != 0 ||
        (n && (rc = summary_check_write(db, NULL, series, ts, n)) != 0)) {
        lw_leave(db, &f);
        feed_write_end(db, fw);
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }
    /* A fresh series gets its class from these rows, as from a large insert's: placed undecided in class 0, they
     * would stay there when a later insert classifies the series from the beginning of time (two copies of one
     * row in two partitions, classes.c) */
    if (n && (rc = cls_classify_insert(db, NULL, series, ts, n)) != 0) {
        lw_leave(db, &f);
        feed_write_end(db, fw);
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }
    if (n && db->cls_on && (rc = eng_check_part_cap(db, NULL, series, ts, n, -1, 0)) != 0) {
        lw_leave(db, &f);
        feed_write_end(db, fw);
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }

    /* one frozen class/lossy history from placing the rows until they are listed (classes.c, lossy.c) */
    bool held = cls_freeze(db);
    bool do_quant = !(write_flags & TSDB_WRITE_EXACT) && held;
    part_list rows = {0}, all = {0};
    if (n && (rc = insert_rows_ex(db, st, NULL, series, ts, v, n, 0, &rows, true, cls_uniform(db, NULL, series, 0),
                                  NULL, NULL, do_quant)) != 0) {
        lw_leave(db, &f);
        cls_thaw(db, held);
        feed_write_end(db, fw);
        parts_discard(db, rows.p, rows.n);
        free(rows.p);
        if (idemp)
            sess_tab_unlock_session(db->sess, &sg);
        return rc;
    }

    /* The tombstone parts are written before publish_lock, for the partitions listed now: writers and flushes
     * are not held up while they are synced. Under the lock, a partition that got rows of the series since
     * then (a part published in between is older than this delete) gets one more, written there: rare. */
    int64_t *before = NULL, *now = NULL;
    size_t nb = 0, nn = 0;
    if ((rc = range_partitions(db, series, start, end, &before, &nb)) == 0) {
        all.cap = nb + rows.n + 1;
        if (!(all.p = malloc(all.cap * sizeof *all.p)))
            rc = TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; rc == 0 && i < nb; i++)
        rc = add_tomb_part(db, series, before[i], start, end, &all);
    if (rc == 0 && db->test_precommit)
        db->test_precommit(db->test_precommit_arg);
    bool marked = false; /* a leader's COMMIT marker is committed: from here a failure is fail-stop (parts_publish) */
    if (rc == 0 && eng_jr(db)) { /* the replicated backend: the marker names every file, tombstones first, then rows */
        part **mp = malloc((all.n + rows.n + 1) * sizeof *mp);
        if (!mp) {
            rc = TSDB_ERR_NOMEM;
        } else {
            if (all.n) /* memcpy of a null pointer is undefined even for 0 bytes */
                memcpy(mp, all.p, all.n * sizeof *mp);
            if (rows.n)
                memcpy(mp + all.n, rows.p, rows.n * sizeof *mp);
            struct jr_commit_arg ja = {.ps = mp,
                                       .n = all.n + rows.n,
                                       .op = rows.n ? MK_OP_REPLACE : MK_OP_DELETE,
                                       .series = series,
                                       .lo = start,
                                       .hi = end};
            rc = jr_intent(db, JR_COMMIT, &ja);
            marked = rc == 0 && (all.n + rows.n) > 0;
            free(mp);
        }
    }
    pthread_mutex_lock(&db->publish_lock);
    if (rc == 0)
        rc = eng_test_fails(db, TF_DELETE_PUBLISH) ? TSDB_ERR_NOMEM : range_partitions(db, series, start, end, &now, &nn);
    for (size_t i = 0, j = 0; rc == 0 && i < nn; i++) { /* both sorted */
        while (j < nb && before[j] < now[i])
            j++;
        if (j == nb || before[j] != now[i]) {
            if (eng_jr(db)) { /* its marker is out already; only a real row in [start, end) is a bug */
                int has = partition_has_row(db, now[i], series, start, end);
                if (has > 0) {
                    eng_fail(db, "a partition appeared between a replicated delete's marker and its commit", EIO);
                    rc = TSDB_ERR_IO;
                } else if (has < 0) {
                    rc = has;
                }
            } else {
                rc = add_tomb_part(db, series, now[i], start, end, &all);
            }
        }
    }
    if (rc == 0 && all.n + rows.n > all.cap) {
        part **x = realloc(all.p, (all.n + rows.n) * sizeof *x);
        if (x) {
            all.p = x;
            all.cap = all.n + rows.n;
        } else {
            rc = TSDB_ERR_NOMEM;
        }
    }
    bool pub = false;
    if (rc == 0) {
        for (size_t i = 0; i < rows.n; i++)
            all.p[all.n++] = rows.p[i]; /* after the tombstones: newer */
        rows.n = 0; /* `all` owns them now */
        if (all.n) {
            db_pub_begin(db, all.p, all.n);
            pub = true;
        }
        rc = eng_abandoned(); /* see cur_abandon: before any block number is taken */
        if (rc == 0)
            rc = jr_precommit(db, all.n); /* a leader: RSTATE says `doing` before a block is taken (replica.c) */
        if (rc == 0) {
            feed_write_arm(true);
            rc = parts_commit(db, all.p, all.n);
            feed_write_arm(false);
        }
        if (rc == 0)
            jr_commit(db, JR_COMMIT, &all);
    }
    if (rc == 0) {
        lt_sec lsec; /* the latest table: tombstones, then the rows, in the section that lists them (3.4) */
        lt_begin(db, &lsec);
        lt_fold(db, &lsec, all.p, all.n);
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < all.n; i++)
            db_parts_insert_locked(db, all.p[i]);
        db_pub_end_locked(db);
        pthread_cond_signal(&db->merge_cv);
        pthread_mutex_unlock(&db->lock);
        lt_end(db, &lsec);
    } else {
        if (pub)
            db_pub_end(db);
        if (marked)
            rc = leader_marked(db, rc, "a publish after its committed COMMIT marker");
    }
    pthread_mutex_unlock(&db->publish_lock);
    lw_leave(db, &f); /* published (newer small writes win from now on) or failed */
    cls_thaw(db, held);
    feed_write_end(db, fw);
    free(before);
    free(now);
    if (rc == 0 && all.n) {
        manifest_publish(db); /* published: like an insert, whatever happens to MANIFEST (it fails the engine) */
    } else if (rc) {
        parts_discard(db, all.p, all.n);
        parts_discard(db, rows.p, rows.n);
    }
    if (idemp) {
        if (rc == 0) {
            if (all.n == 0) {
                rc = jr_session(db, idemp->session, idemp->seq);
                if (rc == 0) {
                    sess_tab_record(db->sess, idemp->session, idemp->seq);
                    if (!eng_jr(db) && !db->wal_enabled)
                        rc = sess_tab_save_eng(db, db->opt.fsync);
                }
            } else {
                sess_tab_record(db->sess, idemp->session, idemp->seq);
            }
        }
    } else if (rc == 0 && all.n == 0) {
        rc = leader_unlogged(db); /* no rows there, and with no session no record that says so */
    }
    rc = leader_answer(db, rc); /* before the session is let go of, as in write_rows */
    if (idemp)
        sess_tab_unlock_session(db->sess, &sg);
    free(all.p);
    free(rows.p);
    return rc;
}

int eng_replace_range(eng *db, int type, uint32_t series, int64_t start, int64_t end, const int64_t *ts,
                      const void *v, size_t n)
{
    return eng_replace_range_ex(db, type, series, start, end, ts, v, n, 0);
}

int eng_delete_range(eng *db, uint32_t series, int64_t start, int64_t end)
{
    return eng_replace_range_ex(db, -1, series, start, end, NULL, NULL, 0, 0);
}
