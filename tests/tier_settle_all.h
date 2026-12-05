/* SPDX-License-Identifier: AGPL-3.0-only */
/* tier_settle_all: settle parts by hand in a test and know that they are settled.
 *
 * tsdb_test_settle settles the picked parts of the open volumes, but a tier's own settle thread (src/settle.c,
 * settle_main, every settle_poll_ms) settles the same old partitions meanwhile: a part it holds is `settling`, or is
 * already .ec, and eng_settle then skips it (TSDB_ERR_NOTFOUND, which tsdb_test_settle ignores). The count that
 * tsdb_test_settle returns is therefore only the parts THIS call turned into .ec, and a test that checks it, or
 * counts .ec parts right after, fails when the thread was first (seen under TSan load, and always with a small
 * settle_poll_ms and a nap after each flush: tests/test_tierscrub.c settle_race).
 *
 * The fact the tests rely on is "these parts are listed as .ec", whoever settled them. So the helper settles by hand
 * and then waits, bounded, until the number of listed, not dropped .ec parts that `pick` names reaches `want`: a state
 * the thread's own settle is only promised to bring, hence a condition wait with a generous bound, never a tuned
 * number. It also waits until no picked part is still `settling` (one the thread holds is either listed as .ec soon
 * or put back), so a test that asks for "at least" that many does not go on while the thread's swap is half done.
 * A test that needs parts to STAY .part (young parts written after the settle, a partial settle with pick) also keeps
 * the thread quiet for the whole run (tier_settle_quiet below): the helper cannot make a part the thread settled a
 * .part again.
 *
 * Include after internal.h and ecpart.h; one static copy per test. */
#ifndef TIER_SETTLE_ALL_H
#define TIER_SETTLE_ALL_H

#include "ecpart.h"
#include "internal.h"
#include "settle.h"
#include "tsdb.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <time.h>

typedef bool (*tier_settle_pick_fn)(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows);

#define TIER_SETTLE_WAIT_MS 60000

/* How many listed, not dropped .ec parts of the open volumes does pick name (a part tsdb_test_mark_ec marked does not
 * count: it is not a real .ec), and, in *inflight, how many parts it names are held by a settle (`settling`, not yet
 * .ec). Reads the part lists under each engine's lock; no reference is taken. */
static inline size_t tier_settle_count_ec(tsdb *db, tier_settle_pick_fn pick, void *ctx, size_t *inflight)
{
    size_t n = 0;
    *inflight = 0;
    for (uint32_t v = 0; v < tsdb_volume_count(db); v++) {
        eng *e = tsdb_test_engine(db, v);
        if (!e)
            continue;
        pthread_mutex_lock(&e->lock);
        for (size_t i = 0; i < e->nparts; i++) {
            part *p = e->parts[i];
            if (p->dropped)
                continue;
            struct ecpart *ep = atomic_load_explicit(&p->ec, memory_order_acquire);
            if (ep && !ep->test_mark) {
                if (pick(ctx, v, p->partition, p->level, p->rows))
                    n++;
            } else if (!ep && p->settling && pick(ctx, v, p->partition, p->level, p->rows)) {
                (*inflight)++;
            }
        }
        pthread_mutex_unlock(&e->lock);
    }
    return n;
}

/* Settles the picked parts by hand, then waits until at least `want` picked .ec parts are listed. *have gets the
 * count then. Returns 0 on success, the first error of tsdb_test_settle (never NOTFOUND: tsdb_test_settle drops it),
 * or -1 when the count is still short (or a settle still in flight) after TIER_SETTLE_WAIT_MS. */
static inline int tier_settle_all(tsdb *db, tier_settle_pick_fn pick, void *ctx, size_t want, size_t *have)
{
    size_t settled = 0;
    int rc = tsdb_test_settle(db, pick, ctx, &settled);
    size_t busy = 0, n = tier_settle_count_ec(db, pick, ctx, &busy);
    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    while (rc == 0 && (n < want || busy)) {
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        if ((now.tv_sec - t0.tv_sec) * 1000 + (now.tv_nsec - t0.tv_nsec) / 1000000 >= TIER_SETTLE_WAIT_MS)
            break;
        struct timespec nap = {0, 2 * 1000000L};
        nanosleep(&nap, NULL);
        n = tier_settle_count_ec(db, pick, ctx, &busy);
    }
    if (have)
        *have = n;
    if (rc == 0 && (n < want || busy))
        fprintf(stderr, "tier_settle_all: timeout after %d ms: %zu of %zu .ec parts listed, %zu still settling\n",
                TIER_SETTLE_WAIT_MS, n, want, busy);
    return rc ? rc : n >= want && !busy ? 0 : -1;
}

/* Keeps the tier's settle thread from settling anything during a test that settles by hand: call before the
 * tsdb_open of the database (the thread's first round finds nothing and sleeps for the poll) and tier_settle_unquiet
 * after the close. A tier's fill sampler caps the same variable at 1 s, so this changes nothing else. */
static inline int tier_settle_quiet(void)
{
    return atomic_exchange(&settle_poll_ms, 3600 * 1000);
}

static inline void tier_settle_unquiet(int prev)
{
    atomic_store(&settle_poll_ms, prev);
}

/* The open still wakes the thread once (ecsettle_eng_ready), and at nice 19 that round may run only after the test has
 * written its rows: stop it for good right after the open (ecsettle_tier_quiesce joins it; a settle by hand runs on
 * the caller's thread and needs none of it). The handle's tier is shared by its volumes. */
static inline void tier_settle_stop(tsdb *db)
{
    eng *e = tsdb_test_engine(db, 0);
    if (e && e->tier)
        ecsettle_tier_quiesce(e->tier);
}

#endif /* TIER_SETTLE_ALL_H */
