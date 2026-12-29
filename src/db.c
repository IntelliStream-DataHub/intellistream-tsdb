/* SPDX-License-Identifier: AGPL-3.0-only */
/* Database lifecycle, the active parts list, buffered appends and maintenance. */
#include "internal.h"
#include "ondisk.h"
#include "summary.h"
#include "snapshot.h"
#include "ppos.h"
#include "eccache.h"
#include "ecgc.h"
#include "ecgcmk.h"
#include "eckeep.h"
#include "ecdiverge.h"
#include "ecpart.h"
#include "ecskip.h"
#include "tier.h"
#include "tierctl.h"
#include "settle.h"
#include "feedslot.h"
#include "shlock.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#define META_FILE "META"

const char *tsdb_version(void) { return TSDB_VERSION; }

const char *tsdb_strerror(int err)
{
    switch (err) {
    case TSDB_OK: return "ok";
    case TSDB_ERR_IO: return "I/O error";
    case TSDB_ERR_NOMEM: return "out of memory";
    case TSDB_ERR_CORRUPT: return "corrupt data";
    case TSDB_ERR_INVALID: return "invalid argument";
    case TSDB_ERR_LOCKED: return "database is locked by another process";
    case TSDB_ERR_NOTFOUND: return "not found";
    case TSDB_ERR_TOO_MANY_BUCKETS: return "too many buckets";
    case TSDB_ERR_STOPPED: return "stopped";
    case TSDB_ERR_READONLY: return "database is read only";
    case TSDB_ERR_MOVED: return "the volume is owned by another node";
    case TSDB_ERR_UNAVAILABLE: return "the volume is unavailable (storage down, recovering, or too many parts); not applied";
    case TSDB_ERR_PARTIAL: return "applied for some volumes only";
    case TSDB_ERR_DROPPED: return "below the volume's drop watermark; never applied";
    case TSDB_ERR_ABANDONED: return "request abandoned";
    case TSDB_ERR_DENIED: return "permission denied";
    case TSDB_ERR_AUTH: return "login failed";
    case TSDB_ERR_FEED_GONE: return "the change feed no longer keeps what follows this position";
    case TSDB_ERR_FEED_RESET: return "the position belongs to another history of the change feed: start again";
    case TSDB_ERR_SUMMARIZED: return "below the series' summary horizon; never applied";
    default: return "unknown error";
    }
}

void tsdb_options_init(tsdb_options *o)
{
    memset(o, 0, sizeof *o);
    o->partition_ms = 86400000;
    o->partition_classes = 1;
    o->granule_rows = 8192;
    o->zstd_level = 1;
    o->fsync = 1;
    o->merge_threads = 2;
    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    o->query_threads = (int)MIN(MAX(ncpu, 1), 256); /* every logical CPU, SMT included */
    long pages = sysconf(_SC_PHYS_PAGES), psz = sysconf(_SC_PAGESIZE);
    o->latest_cache = pages > 0 && psz > 0 ? (size_t)pages * (size_t)psz / 16 : (size_t)1 << 30; /* RAM / 16 */
    o->buffer_rows = 1u << 20;
    o->flush_interval_ms = 5000;
    o->wal_sync_ms = 0;
    o->wal_max_batch_rows = 65536;
    o->refresh_ms = 100;
    o->obsolete_part_lifetime_s = 480; /* like ClickHouse's old_parts_lifetime */
    /* Parts written side by side (several loaders, or a memtable flush next to
     * a batch) overlap in time once merged in block order, and overlapping
     * granules are decoded instead of answered from their statistics: a
     * finished partition is worth merging completely soon after its last write. */
    o->merge_idle_s = 300;
    o->retention_merge_s = 3600;
    o->max_part_bytes = 4ull << 30;
    o->create_volumes = 1; /* the embedding program chooses the paths; tsdbd sets 0 */
}

/* ------------------------------------------------------------ codec pool */

__thread size_t cc_gets; /* per thread: a shared counter would be one more line every reader writes */

/* One volume-independent codec_ctx cached per thread via pthread_key_t TLS (destructor frees on thread exit;
 * no atexit() inside libtsdb.so). Nested callers on the same thread (e.g. merge_parts holding a part_writer's
 * context and a read context at once) or key creation failure fall back to the volume's cc_lock pool. */
typedef struct cc_tls_slot {
    codec_ctx *c;
    bool in_use;
} cc_tls_slot;

static __thread cc_tls_slot *cc_tls;
static pthread_key_t cc_key;
static bool cc_key_ok;
static pthread_once_t cc_once = PTHREAD_ONCE_INIT;

static void cc_tls_free(void *arg)
{
    cc_tls_slot *s = arg;
    if (!s)
        return;
    if (cc_tls == s)
        cc_tls = NULL;
    if (s->c && !s->in_use)
        codec_free(s->c);
    free(s);
}

static void cc_tls_init(void) { cc_key_ok = pthread_key_create(&cc_key, cc_tls_free) == 0; }

static cc_tls_slot *cc_tls_get_slot(void)
{
    cc_tls_slot *s = cc_tls;
    if (LIKELY(s != NULL))
        return s;
    pthread_once(&cc_once, cc_tls_init);
    if (!cc_key_ok)
        return NULL;
    s = calloc(1, sizeof *s);
    if (!s || pthread_setspecific(cc_key, s) != 0) {
        free(s);
        return NULL;
    }
    cc_tls = s;
    return s;
}

/* cc_lock is one mutex per volume that every reader meets when TLS is busy: take a context only for work that
 * decodes (the bucket, TWA and raw paths take theirs lazily), so queries from statistics alone take none */
codec_ctx *cc_get(eng *db)
{
    cc_gets++;
    cc_tls_slot *s = cc_tls_get_slot();
    if (LIKELY(s && !s->in_use)) {
        if (!s->c)
            s->c = codec_new();
        if (LIKELY(s->c != NULL)) {
            s->in_use = true;
            return s->c;
        }
    }
    pthread_mutex_lock(&db->cc_lock);
    codec_ctx *c = db->cc_free;
    if (c)
        db->cc_free = c->next;
    pthread_mutex_unlock(&db->cc_lock);
    return c ? c : codec_new();
}

void cc_put(eng *db, codec_ctx *c)
{
    if (!c)
        return;
    cc_tls_slot *s = cc_tls;
    if (LIKELY(s && s->c == c)) {
        s->in_use = false;
        return;
    }
    pthread_mutex_lock(&db->cc_lock);
    c->next = db->cc_free;
    db->cc_free = c;
    pthread_mutex_unlock(&db->cc_lock);
}

/* ------------------------------------------------------------ parts list */


static int part_cmp(const part *a, const part *b)
{
    if (a->partition != b->partition)
        return a->partition < b->partition ? -1 : 1;
    if (a->min_block != b->min_block)
        return a->min_block < b->min_block ? -1 : 1;
    return (a->max_block < b->max_block) - (a->max_block > b->max_block); /* wider first */
}

static int part_qsort_cmp(const void *x, const void *y) { return part_cmp(*(part *const *)x, *(part *const *)y); }

static void db_partition_bounds_locked(const eng *db, int64_t partition, size_t *lo_out, size_t *hi_out);

void db_recompute_max_parts_locked(eng *db)
{
    size_t best = 0;
    for (size_t i = 0; i < db->nparts;) {
        int64_t pk = db->parts[i]->partition;
        size_t cnt = 0;
        while (i < db->nparts && db->parts[i]->partition == pk) {
            cnt += !part_is_ec(db->parts[i]);
            i++;
        }
        if (cnt > best)
            best = cnt;
    }
    atomic_store_explicit(&db->max_part_parts, best, memory_order_release);
}

void db_parts_insert_locked(eng *db, part *p)
{
    if (db->nparts == db->parts_cap) {
        size_t cap = db->parts_cap ? db->parts_cap * 2 : 64;
        part **parts = realloc(db->parts, cap * sizeof *parts);
        if (!parts)
            abort(); /* the list must stay consistent; tiny allocation */
        db->parts = parts;
        db->parts_cap = cap;
    }
    size_t lo = 0, hi = db->nparts;
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (part_cmp(db->parts[mid], p) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    memmove(db->parts + lo + 1, db->parts + lo, (db->nparts - lo) * sizeof *db->parts);
    db->parts[lo] = p;
    db->nparts++;
    if (UNLIKELY(atomic_load_explicit(&db->has_summary, memory_order_acquire)) && p->ng > 0 && gix_may_have_summary(p))
        summary_note_phys_part_locked(db, p);
    /* O(log nparts) upper bound on this partition's non-EC count; exact count is recomputed lazily by
     * partcap_refresh_cache when max_part_parts reaches parts_to_throw_insert. */
    if (!part_is_ec(p)) {
        size_t plo, phi;
        db_partition_bounds_locked(db, p->partition, &plo, &phi);
        size_t span = phi - plo;
        if (span > atomic_load_explicit(&db->max_part_parts, memory_order_relaxed))
            atomic_store_explicit(&db->max_part_parts, span, memory_order_release);
    }
    atomic_fetch_add_explicit(&db->parts_gen, 1, memory_order_release);
    stats_ev_add(db, p); /* statistics: two stores under the lock this holds; never more than this on the write path */
}

/* Half-open range [lo, hi) of parts in `partition` within sorted db->parts (db->lock held). */
static void db_partition_bounds_locked(const eng *db, int64_t partition, size_t *lo_out, size_t *hi_out)
{
    size_t lo = 0, hi = db->nparts;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (db->parts[mid]->partition < partition)
            lo = mid + 1;
        else
            hi = mid;
    }
    size_t start = lo;
    hi = db->nparts;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (db->parts[mid]->partition <= partition)
            lo = mid + 1;
        else
            hi = mid;
    }
    *lo_out = start;
    *hi_out = lo;
}

/* Removes p from the list and drops the list's reference. */
void db_parts_remove_locked(eng *db, part *p)
{
    size_t lo = 0, hi = db->nparts;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (part_cmp(db->parts[mid], p) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    size_t idx = db->nparts;
    for (size_t i = lo; i < db->nparts && part_cmp(db->parts[i], p) == 0; i++) {
        if (db->parts[i] == p) {
            idx = i;
            break;
        }
    }
    if (idx == db->nparts) {
        /* Fallback when a test/mutant (e.g. SETTLE_MUT_RANKDOWN) mutated block numbers in place. */
        size_t plo, phi;
        db_partition_bounds_locked(db, p->partition, &plo, &phi);
        for (size_t i = plo; i < phi; i++) {
            if (db->parts[i] == p) {
                idx = i;
                break;
            }
        }
    }
    if (idx < db->nparts) {
        memmove(db->parts + idx, db->parts + idx + 1, (db->nparts - idx - 1) * sizeof *db->parts);
        db->nparts--;
        atomic_fetch_add_explicit(&db->parts_gen, 1, memory_order_release);
        stats_ev_remove(db, p);
        part_unref(p);
    }
}

size_t partition_part_count_locked(eng *db, int64_t partition)
{
    size_t lo, hi;
    db_partition_bounds_locked(db, partition, &lo, &hi);
    return hi - lo;
}

/* Standalone publishers (parts_publish, flush_waiting, eng_replace_range) call this under publish_lock, before
 * parts_commit and never holding latest_rw, so a concurrent write into a partition being dropped does not commit or
 * list a part while drop_retire has an unlocked drop intent on disk. Writes to partitions > drop_pending_end never
 * wait; replicated leaders (jr_serial > flush_lock) and replicas (apply_mu) are already serialized against drops.
 * Blocks only once drop_settle_locked has finished (db->drop_settled), so holding publish_lock here can never
 * deadlock an in-flight eng_reencode whose ec_swap_reencode needs publish_lock before drop_settle_locked returns. */
void db_pub_begin(eng *db, part **ps, size_t n)
{
    if (n == 0 || eng_jr(db) || db->rp)
        return;
    int64_t min_end = INT64_MAX;
    for (size_t i = 0; i < n; i++) {
        int64_t lo, end;
        partition_range(db, ps[i]->partition, &lo, &end);
        min_end = MIN(min_end, end);
    }
    pthread_mutex_lock(&db->lock);
    while (db->drop_settled && min_end <= db->drop_pending_end && !eng_check(db))
        pthread_cond_wait(&db->merged_cv, &db->lock);
    db->pub_active = true;
    db->pub_min_end = min_end;
    pthread_mutex_unlock(&db->lock);
}

void db_pub_end_locked(eng *db)
{
    if (!db->pub_active)
        return;
    db->pub_active = false;
    db->pub_min_end = INT64_MAX;
    pthread_cond_broadcast(&db->merged_cv);
}

void db_pub_end(eng *db)
{
    pthread_mutex_lock(&db->lock);
    db_pub_end_locked(db);
    pthread_mutex_unlock(&db->lock);
}

/* Publishes parts together: a query sees all of them or none. Caller invokes
 * manifest_publish(db) after releasing publish_lock so MANIFEST I/O does not
 * serialize concurrent publishers. */
void db_add_parts(eng *db, part **ps, size_t n)
{
    if (n == 0)
        return;
    lt_sec sec; /* the latest table folds what the parts bring in the section that lists them */
    lt_begin(db, &sec);
    lt_fold(db, &sec, ps, n);
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < n; i++)
        db_parts_insert_locked(db, ps[i]);
    db_pub_end_locked(db);
    pthread_cond_signal(&db->merge_cv);
    pthread_mutex_unlock(&db->lock);
    lt_end(db, &sec);
}

atomic_int wait_stall_ms = 30000;
atomic_int merge_fault_ms = 0;

/* The remembered stalls (db->lock). A partition is declared stalled once, by the first waiter whose wait ran out:
 * every later waiter (the next insert, the next part of the same insert) goes on at once, as long as the count has
 * not fallen below the count then and no merge of the partition has committed. Otherwise every call would pay
 * wait_stall_ms again, and an insert that wrote k parts of the partition k times. */
static size_t stall_find_locked(eng *db, int64_t partition)
{
    size_t m = sizeof db->stalled / sizeof db->stalled[0];
    for (size_t i = 0; i < m; i++)
        if (db->stalled[i].used && db->stalled[i].partition == partition)
            return i;
    return m;
}

void db_stall_clear_locked(eng *db, int64_t partition)
{
    size_t i = stall_find_locked(db, partition);
    if (i < sizeof db->stalled / sizeof db->stalled[0])
        db->stalled[i].used = false;
}

static void stall_set_locked(eng *db, int64_t partition, size_t n)
{
    size_t m = sizeof db->stalled / sizeof db->stalled[0];
    size_t i = stall_find_locked(db, partition);
    if (i == m) { /* a free slot, else the oldest (round robin): forgetting one costs that partition one more wait */
        for (size_t j = 0; j < m && i == m; j++)
            if (!db->stalled[j].used)
                i = j;
        if (i == m)
            i = db->stalled_next++ % m;
    }
    db->stalled[i].partition = partition;
    db->stalled[i].n = n;
    db->stalled[i].used = true;
}

static int64_t wait_mono_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* Backpressure, not a safety rule: the rows are published and visible when an insert gets here, so the wait never
 * fails the insert; it only ends early. It ends at once when merges of the partition cannot make progress:
 *  - a part of it is damaged (marked by part_checked or part_mark_payload) and no two parts are left that merges
 *    may combine: a damaged part is a barrier (select_merge_locked), the ranges on either side are merged, so with
 *    a pair left the wait is as for any partition (and bounded by the stall rule below), and the part count of a
 *    damaged partition stays bounded. Said once per damaged part; the damage itself was logged and counted
 *    (st_broken_parts) when it was marked;
 *  - the engine failed (eng_fail): nothing is merged any more.
 * and after wait_stall_ms in which the count did not fall and no merge of the partition ran, for every other
 * cause (parts that can never pair under max_part_bytes): a rate-limited line. A merge in flight is not cut short:
 * its time does not count, unless a merge of the partition has failed since the wait began (merge_commit_locked
 * marks the sources: a full disk or EIO on the output fails the same merge every second and marks no part, and
 * counting only the time between merges would stretch the bound to wait_stall_ms times the length of a merge).
 * Then the partition is remembered as stalled (stalled[]): the next waiters go on at once until its count falls or
 * a merge of it commits, so the bound is paid once, not per call and per part. Without this a partition whose merges
 * kept failing held every writer of the process for ever (jepsen --nemesis misdirect, verify_checksums off).
 * R7 (src/ecskip.h): .ec and settling parts are barriers for `pairs`, like damaged ones: no merge takes them, so
 * only two neighbours with neither between them can bring the count down. .ec parts are left out of the count: a
 * settled partition holds as many of them as it had parts when it settled (hundreds, for a key of many small
 * parts), they are at rest by design and no merge ever lowers their number, so counting them would hold every
 * insert into the partition for wait_stall_ms past PARTS_TO_DELAY_INSERT. A settling part still counts (it is
 * a .part until the swap). With no pair left the insert goes on at once, also while a settle is in flight: the
 * swap would lower the count, but a settle can take minutes (drop_settle_locked) and does not fall behind the
 * inserts the way merges do, so waiting for it would only hold a writer of a cold key for wait_stall_ms. */
void db_wait_merges(eng *db, int64_t partition)
{
    if (db->nmergers == 0)
        return;
    pthread_mutex_lock(&db->lock);
    int64_t idle_ms = 0, last = wait_mono_ms();
    size_t prev = SIZE_MAX;
    uint64_t start_seq = db->merge_fail_seq;
    while (!atomic_load(&db->stop)) {
        size_t n = 0;
        bool merging = false, failed = false, pairs = false, prev_ok = false, settling = false, reencoding = false;
        part *bad = NULL;
        size_t lo, hi;
        db_partition_bounds_locked(db, partition, &lo, &hi);
        for (size_t i = lo; i < hi; i++) {
            part *p = db->parts[i];
            if (!part_is_ec(p) || ecskip_mutant == ECSKIP_MUT_WAITCOUNTEC)
                n++;
            merging |= p->merging || p->reencoding;
            reencoding |= p->reencoding;
            settling |= p->settling; /* only the waitsettle mutant waits for a settle (above) */
            failed |= p->fail_seq > start_seq;
            bool dmg = atomic_load(&p->damaged);
            if (dmg && !bad)
                bad = p;
            bool wall = dmg || (part_merge_barrier(p) && ecskip_mutant != ECSKIP_MUT_WAITWALL);
            pairs |= prev_ok && !wall; /* two neighbours with no barrier between: a merge can still run */
            prev_ok = !wall;
        }
        if (n <= PARTS_TO_DELAY_INSERT || eng_check(db)) {
            if (n <= PARTS_TO_DELAY_INSERT)
                db_stall_clear_locked(db, partition);
            break;
        }
        if (!pairs && !reencoding && !bad && ecskip_mutant != ECSKIP_MUT_WAITNOBREAK &&
            (ecskip_mutant != ECSKIP_MUT_WAITSETTLE || !settling))
            break; /* R7: .ec or settling barriers alone, no merge can lower the count (above) */
        if (bad && !pairs) {
            if (!atomic_exchange(&bad->wait_logged, true))
                fprintf(stderr, "tsdb: partition %" PRId64 " has %zu parts and part %s is damaged: no two parts "
                                "are left that a merge may combine (a damaged part is a barrier), so inserts into "
                                "it no longer wait for merges (its part count grows until the part is restored)\n",
                        partition, n, bad->name);
            break;
        }
        size_t si = stall_find_locked(db, partition);
        if (si < sizeof db->stalled / sizeof db->stalled[0]) {
            if (n >= db->stalled[si].n)
                break; /* declared stalled, and nothing has moved since */
            db->stalled[si].used = false; /* the count fell: look again */
        }
        int64_t now = wait_mono_ms();
        if (n < prev) /* progress */
            idle_ms = 0;
        else if (!merging || failed)
            idle_ms += now - last;
        prev = n;
        last = now;
        if (idle_ms >= atomic_load(&wait_stall_ms)) {
            stall_set_locked(db, partition, n);
            if (!db->stall_log_ms || now - db->stall_log_ms >= 60000) {
                db->stall_log_ms = now ? now : 1;
                fprintf(stderr, "tsdb: partition %" PRId64 " has %zu parts and its merges made no progress for "
                                "%" PRId64 " ms (no merge of it can run: parts that cannot pair under "
                                "max_part_bytes, or merges that keep failing, see the log): the insert goes on\n",
                        partition, n, idle_ms);
            }
            break;
        }
        tsdb_cond_timedwait_ms(&db->merged_cv, &db->lock, 1000);
    }
    pthread_mutex_unlock(&db->lock);
}

/* Per-partition non-EC part-count cap (PARTS_TO_THROW_INSERT; docs/tasks/merge-barrier.md).
 * Checked before any write (small insert, large insert, or non-empty replace) touches WAL, memtable, or part files,
 * so a partition whose merges cannot keep up (or has many damaged barriers) stops growing instead of accumulating
 * unbounded mmaps/descriptors while deletes, queries, merges, and writes to other partitions continue. */
atomic_size_t parts_to_throw_insert = PARTS_TO_THROW_INSERT;
void (*partcap_test_after_precheck)(void *arg);
void *partcap_test_after_precheck_arg;

static __thread bool partcap_refused;
static __thread uint32_t partcap_vol;
static __thread bool partcap_skip;

bool partcap_set_skip(bool skip)
{
    bool prev = partcap_skip;
    partcap_skip = skip;
    return prev;
}

static void partcap_note_refusal(uint32_t vol)
{
    partcap_refused = true;
    partcap_vol = vol;
}

void partcap_clear_last_refused(void)
{
    partcap_refused = false;
    partcap_vol = 0;
}

bool partcap_take_last_refused(uint32_t *vol_out)
{
    bool was = partcap_refused;
    if (was && vol_out)
        *vol_out = partcap_vol;
    partcap_refused = false;
    partcap_vol = 0;
    return was;
}

/* Rebuilds db's cached sorted list of capped partitions (keyed by parts_gen and cap) and corrects
 * db->max_part_parts to the exact non-EC maximum so subsequent inserts return to the zero-lock fast path
 * once merges or settles lower the count below cap. Never nests db->lock and cap_rw. */
static int partcap_refresh_cache(eng *db, size_t cap, size_t *max_out)
{
    int64_t *pks = NULL;
    size_t *cnts = NULL;
    size_t nc = 0, ccap = 0, true_max = 0;
    int rc = 0;

    pthread_mutex_lock(&db->lock);
    uint64_t g = atomic_load_explicit(&db->parts_gen, memory_order_relaxed);
    for (size_t i = 0; i < db->nparts;) {
        int64_t pk = db->parts[i]->partition;
        size_t cnt = 0;
        while (i < db->nparts && db->parts[i]->partition == pk) {
            cnt += !part_is_ec(db->parts[i]);
            i++;
        }
        if (cnt > true_max)
            true_max = cnt;
        if (cnt >= cap) {
            if (nc == ccap) {
                size_t ncap = ccap ? ccap * 2 : 16;
                int64_t *np = realloc(pks, ncap * sizeof *np);
                if (!np) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                pks = np;
                size_t *ncn = realloc(cnts, ncap * sizeof *ncn);
                if (!ncn) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                cnts = ncn;
                ccap = ncap;
            }
            pks[nc] = pk;
            cnts[nc] = cnt;
            nc++;
        }
    }
    if (rc == 0)
        atomic_store_explicit(&db->max_part_parts, true_max, memory_order_release);
    pthread_mutex_unlock(&db->lock);

    if (rc != 0) {
        free(pks);
        free(cnts);
        return rc;
    }

    pthread_rwlock_wrlock(&db->cap_rw);
    uint64_t cg = atomic_load_explicit(&db->cap_gen, memory_order_relaxed);
    size_t cf = atomic_load_explicit(&db->cap_for, memory_order_relaxed);
    if (cg == UINT64_MAX || cg < g || (cg == g && cf != cap)) {
        free(db->cap_pks);
        free(db->cap_cnts);
        db->cap_pks = pks;
        db->cap_cnts = cnts;
        db->cap_n = nc;
        atomic_store_explicit(&db->cap_for, cap, memory_order_relaxed);
        atomic_store_explicit(&db->cap_gen, g, memory_order_release);
        pks = NULL;
        cnts = NULL;
    }
    pthread_rwlock_unlock(&db->cap_rw);
    free(pks);
    free(cnts);
    if (max_out)
        *max_out = true_max;
    return 0;
}

static int partcap_scan_rows(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n,
                             bool per_series, int fixed_cls, const int64_t *pks, const size_t *cnts, size_t nc,
                             bool *hit_out, int64_t *hit_pk_out, size_t *hit_cnt_out)
{
    bool have_cur = false;
    uint32_t cur_s = 0;
    int64_t cur_lo = 0, cur_hi = 0, cur_pk = 0;

    for (size_t i = 0; i < n; i++) {
        int64_t t = ts[i];
        if (UNLIKELY(t == TS_UNREACHABLE))
            return TSDB_ERR_INVALID;
        uint32_t s = series ? series[i] : cs;
        if (!have_cur || (per_series && s != cur_s) || t < cur_lo || t >= cur_hi) {
            int64_t slo = INT64_MIN, shi = INT64_MAX;
            int c = per_series ? cls_at(db, s, t, &slo, &shi) : fixed_cls;
            int64_t len = db->cls_len[c];
            int64_t q = floor_div(t, len);
            cur_pk = q * db->cls_km[c] + c;
            cur_lo = sat_mul(q, len);
            cur_hi = sat_add(cur_lo, len);
            if (slo > cur_lo)
                cur_lo = slo;
            if (shi < cur_hi)
                cur_hi = shi;
            cur_s = s;
            have_cur = true;

            size_t lo = 0, hi = nc;
            while (lo < hi) {
                size_t mid = lo + (hi - lo) / 2;
                if (pks[mid] < cur_pk)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            if (lo < nc && pks[lo] == cur_pk) {
                *hit_out = true;
                *hit_pk_out = cur_pk;
                *hit_cnt_out = cnts[lo];
                return 0;
            }
        }
    }
    return 0;
}

int eng_check_part_cap(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n, int ucls,
                       uint64_t gen)
{
    if (n == 0 || partcap_skip)
        return 0;
    size_t cap = atomic_load_explicit(&parts_to_throw_insert, memory_order_relaxed);
    if (LIKELY(cap == 0 || atomic_load_explicit(&db->max_part_parts, memory_order_acquire) < cap))
        return 0;

    uint64_t pg = atomic_load_explicit(&db->parts_gen, memory_order_acquire);
    if (atomic_load_explicit(&db->cap_gen, memory_order_acquire) != pg ||
        atomic_load_explicit(&db->cap_for, memory_order_relaxed) != cap) {
        size_t true_max = 0;
        int rrc = partcap_refresh_cache(db, cap, &true_max);
        if (rrc != 0)
            return rrc;
        if (true_max < cap)
            return 0;
    }

    bool hit = false;
    int64_t hit_pk = 0;
    size_t hit_cnt = 0;
    int rc = 0;

    if (!db->cls_on || (ucls >= 0 && cls_gen_now(db) == gen)) {
        /* Common path: no cls_rw needed, no db->lock, no heap alloc — parallel cap_rw readers only. */
        pthread_rwlock_rdlock(&db->cap_rw);
        if (db->cap_n > 0)
            rc = partcap_scan_rows(db, series, cs, ts, n, false, db->cls_on ? ucls : 0, db->cap_pks, db->cap_cnts,
                                   db->cap_n, &hit, &hit_pk, &hit_cnt);
        pthread_rwlock_unlock(&db->cap_rw);
    } else {
        /* Copy the cached capped-partition keys out of cap_rw before cls_freeze so locks never nest. */
        int64_t spk[16];
        size_t scnt[16];
        int64_t *pks = spk;
        size_t *cnts = scnt;
        size_t nc = 0;
        bool heap = false;

        pthread_rwlock_rdlock(&db->cap_rw);
        nc = db->cap_n;
        if (nc > 16) {
            pks = malloc(nc * sizeof *pks);
            cnts = malloc(nc * sizeof *cnts);
            if (!pks || !cnts) {
                free(pks);
                free(cnts);
                rc = TSDB_ERR_NOMEM;
            } else {
                heap = true;
            }
        }
        if (rc == 0 && nc > 0) {
            memcpy(pks, db->cap_pks, nc * sizeof *pks);
            memcpy(cnts, db->cap_cnts, nc * sizeof *cnts);
        }
        pthread_rwlock_unlock(&db->cap_rw);

        if (rc == 0 && nc > 0) {
            bool held = cls_freeze(db);
            int eff_ucls = (ucls >= 0 && cls_gen_now(db) == gen) ? ucls : -1;
            rc = partcap_scan_rows(db, series, cs, ts, n, eff_ucls < 0, eff_ucls >= 0 ? eff_ucls : 0, pks, cnts, nc,
                                   &hit, &hit_pk, &hit_cnt);
            cls_thaw(db, held);
        }
        if (heap) {
            free(pks);
            free(cnts);
        }
    }

    if (rc != 0)
        return rc;
    if (hit) {
        int64_t now = wait_mono_ms();
        pthread_mutex_lock(&db->lock);
        bool say = !db->cap_log_ms || now - db->cap_log_ms >= 60000;
        if (say)
            db->cap_log_ms = now ? now : 1;
        pthread_mutex_unlock(&db->lock);
        if (say)
            fprintf(stderr,
                    "tsdb: %s: partition %" PRId64 " has %zu parts (cap %zu): refusing insert with "
                    "TSDB_ERR_UNAVAILABLE until merges reduce it\n",
                    db->dir, hit_pk, hit_cnt, cap);
        partcap_note_refusal(db->vol_num);
        return TSDB_ERR_UNAVAILABLE;
    }
    return 0;
}

part **db_snapshot(eng *db, int64_t start, int64_t end, size_t *n)
{
    *n = 0;
    pthread_mutex_lock(&db->lock);
    part **out = malloc((db->nparts ? db->nparts : 1) * sizeof *out);
    if (out) {
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            if (p->max_ts >= start && p->min_ts < end) {
                part_ref(p);
                out[(*n)++] = p;
            }
        }
    }
    pthread_mutex_unlock(&db->lock);
    return out;
}

void db_release(part **parts, size_t n)
{
    for (size_t i = 0; i < n; i++)
        part_unref(parts[i]);
    free(parts);
}

/* ------------------------------------------------------------------ meta */

/* Writes META for the current format, atomically. An engine writes its own META only in a new database directory,
 * which is volume 0; a volume's META, with its number, is written by the add that makes it (volumes.c). */
static int meta_write(eng *db)
{
    char buf[256];
    int len = snprintf(buf, sizeof buf,
                       "version=%d\npartition_ms=%" PRId64 "\ngranule_rows=%u\npartition_classes=%d\nvolume=0\n",
                       FORMAT_VERSION, db->partition_ms, db->granule_rows, db->cls_on ? 1 : 0);
    /* FNO first, synced with the directory: META is what says the database exists (fno.c) */
    if (fno_create(db->dirfd, 1, db->opt.fsync) != 0)
        return TSDB_ERR_IO;
    int fd = openat(db->dirfd, META_FILE ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    bool ok = write(fd, buf, (size_t)len) == len && tsdb_fsync(fd) == 0;
    close(fd);
    if (!ok || renameat(db->dirfd, META_FILE ".tmp", db->dirfd, META_FILE) != 0)
        return TSDB_ERR_IO;
    return tsdb_fsync(db->dirfd) == 0 ? 0 : TSDB_ERR_IO; /* at creation: the open fails */
}

/* A volume add writes the volume's META outside any lock it shares with other adds of the same directory (two
 * CLIs, or two hosts that reach it by different paths), so each writes a temporary of its own and renames that:
 * META.tmp.HOST.PID.TID. A shared name let one add rename the file another was still writing. */
void meta_tmp_make(char *buf, size_t cap)
{
    char host[65] = "";
    if (gethostname(host, sizeof host - 1) != 0 || !host[0])
        snprintf(host, sizeof host, "localhost");
    for (char *c = host; *c; c++)
        if (!((*c >= 'a' && *c <= 'z') || (*c >= 'A' && *c <= 'Z') || (*c >= '0' && *c <= '9') || *c == '-' ||
              *c == '_'))
            *c = '_'; /* dots too: the last two separate the numbers */
    snprintf(buf, cap, "%s.tmp.%s.%ld.%ld", META_FILE, host, (long)getpid(), tsdb_gettid());
}

/* The engine's own META.tmp, or an add's (above): what the cleanup at open removes, and nothing else of a user's. */
bool meta_tmp_name(const char *name)
{
    if (strcmp(name, META_FILE ".tmp") == 0)
        return true;
    size_t pfx_len = sizeof META_FILE + 4;
    if (strncmp(name, META_FILE ".tmp.", pfx_len) != 0)
        return false;
    const char *host = name + pfx_len, *tid = strrchr(host, '.');
    if (!tid || tid == host)
        return false;
    const char *pid = tid - 1;
    while (pid > host && *pid != '.')
        pid--;
    if (pid == host || *pid != '.')
        return false;
    for (const char *c = host; c < pid; c++)
        if (*c == '.')
            return false;
    for (const char *c = pid + 1; c < tid; c++)
        if (*c < '0' || *c > '9')
            return false;
    for (const char *c = tid + 1; *c; c++)
        if (*c < '0' || *c > '9')
            return false;
    return tid > pid + 1 && tid[1];
}

static int meta_load_or_create(eng *db, bool read_only)
{
    char buf[512];
    int fd = openat(db->dirfd, META_FILE, O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
        ssize_t r = read(fd, buf, sizeof buf - 1);
        close(fd);
        if (r <= 0)
            return TSDB_ERR_CORRUPT;
        buf[r] = '\0';
        int version = 0;
        int64_t pms = 0;
        unsigned grows = 0;
        char *line = strstr(buf, "version=");
        if (line)
            version = atoi(line + 8);
        if ((line = strstr(buf, "partition_ms=")))
            pms = strtoll(line + 13, NULL, 10);
        if ((line = strstr(buf, "granule_rows=")))
            grows = (unsigned)strtoul(line + 13, NULL, 10);
        int classes = -1;
        if ((line = strstr(buf, "partition_classes=")))
            classes = atoi(line + 18);
        db->vol_num = 0;
        for (const char *l = buf; *l;) {
            if (strncmp(l, "volume=", 7) == 0) {
                long v = strtol(l + 7, NULL, 10);
                if (v >= 0 && v <= UINT32_MAX)
                    db->vol_num = (uint32_t)v;
                break;
            }
            const char *nl = strchr(l, '\n');
            l = nl ? nl + 1 : l + strlen(l);
        }
        if (version != FORMAT_VERSION) {
            /* the format may change in a 0.9.x release (docs/compatibility.md): another version is refused, never
             * read as if it were ours */
            if (version == EXPORT_ONLY_FORMAT_VERSION)
                fprintf(stderr,
                        "tsdb: %s/META: the database has disk format version %d; tsdb %s reads version %d only — "
                        "this release needs a maintenance window: see its CHANGELOG (docs/release.md), and %d is not "
                        "carried over in place. Export the data with the release that wrote it (0.10.x: `tsdb DIR "
                        "export`) and import it here (`tsdb DIR import`; docs/compatibility.md)\n",
                        db->dir, version, TSDB_VERSION, FORMAT_VERSION, version);
            else
                fprintf(stderr,
                        "tsdb: %s/META: the database has disk format version %d; tsdb %s reads version %d only — "
                        "this release needs a maintenance window: see its CHANGELOG (docs/release.md). Export the "
                        "data with the release that wrote it and import it here (docs/compatibility.md)\n",
                        db->dir, version, TSDB_VERSION, FORMAT_VERSION);
            return TSDB_ERR_CORRUPT;
        }
        {
            /* a feature this binary does not know changes what the files mean (markers to apply, links to keep):
             * the open refuses and names it. Known: "feed", "cluster", "replica", "tier", "ec" (feed.h). */
            char feat[96];
            unsigned feats;
            meta_requires_parse(buf, &feats, feat, sizeof feat);
            db->feed_req = feats & META_REQ_FEED;
            db->replica_req = feats & META_REQ_REPLICA;
            db->cluster_req = feats & META_REQ_CLUSTER;
            db->ec_req = feats & META_REQ_EC;
            db->ec_cluster = db->ec_req && db->cluster_req; /* R8: ppos and stripe_version in .ec records */
            atomic_store_explicit(&db->lossy_req, (feats & META_REQ_LOSSY) != 0, memory_order_release);
            atomic_store_explicit(&db->lossy_filter_req, (feats & META_REQ_LOSSYFILTER) != 0, memory_order_release);
            if (feat[0]) {
                fprintf(stderr,
                        "tsdb: META requires the feature(s) \"%s\", which tsdb %s does not know: the open "
                        "refuses (use a release that does)\n", feat, TSDB_VERSION);
                return TSDB_ERR_INVALID;
            }
            if ((feats & META_REQ_CLUSTER) && !meta_cluster_open_allowed()) {
                fprintf(stderr, "tsdb: META requires the feature \"cluster\": the directory is a cluster volume's, "
                                "opened only by the tsdbd that holds it (--cluster), never alone or as a volume\n");
                return TSDB_ERR_INVALID;
            }
            if ((feats & META_REQ_NFSHA) && !read_only && !meta_nfsha_open_allowed()) {
                fprintf(stderr, "tsdb: META requires the feature \"nfs-ha\": the directory is a shared-mode volume's, "
                                "opened for writing only by a shared-mode cluster tsdbd holding its OFD lock\n");
                return TSDB_ERR_INVALID;
            }
        }
        if (pms <= 0 || grows == 0 || grows > MAX_GRANULE_ROWS || classes < 0 || classes > 1)
            return TSDB_ERR_CORRUPT;
        db->partition_ms = pms;
        db->granule_rows = grows;
        cls_setup(db, classes);
        return 0;
    }
    if (errno != ENOENT || read_only)
        return TSDB_ERR_IO;
    db->partition_ms = db->opt.partition_ms > 0 ? db->opt.partition_ms : 86400000;
    db->granule_rows = db->opt.granule_rows ? db->opt.granule_rows : 8192;
    if (db->granule_rows > MAX_GRANULE_ROWS)
        return TSDB_ERR_INVALID;
    cls_setup(db, db->opt.partition_classes);
    return meta_write(db);
}

/* Every series a part holds rows or tombstones of is in SERIES: its record was synced before the series was used.
 * A part naming one beyond is damage to SERIES: records cut as a torn tail at its open, where damage to the last
 * records looks the same (a misdirected write once overwrote all four of a test's), or lost. The open fails rather
 * than serve those series as never created and their rows as gone. */
bool part_beyond_series(const part *p, uint32_t n, uint32_t *s)
{
    *s = p->ix.nruns ? p->ix.rser[p->ix.nruns - 1] : 0; /* runs are in series order: one per part */
    bool bad = p->ix.nruns && *s >= n;
    for (uint32_t t = 0; !bad && t < p->nt; t++)
        if ((bad = p->t[t].series >= n))
            *s = p->t[t].series;
    return bad;
}

static int parts_check_series(eng *db, bool read_only)
{
    uint32_t n = eng_series_count(db);
    bool reloaded = false;
    for (size_t i = 0; i < db->nparts; i++) {
        const part *p = db->parts[i];
        uint32_t s;
        bool bad = part_beyond_series(p, n, &s);
        if (bad && read_only && !reloaded) {
            /* A reader without MANIFEST read SERIES before it listed the parts: a writer that opened in between
             * may have created the series since (its record is synced before any part can hold it), so the file
             * is read again before it is judged. A writer holds the lock: its SERIES cannot grow meanwhile. */
            int rc = series_reload(&db->series, db->dirfd);
            if (rc != 0)
                return rc;
            n = eng_series_count(db);
            reloaded = true;
            i--;
            continue;
        }
        if (bad) {
            fprintf(stderr,
                    "tsdb: part %s holds series %u, but SERIES has only %u: SERIES is damaged. Nothing was changed: "
                    "restore SERIES from a backup or snapshot (a copy with at least %u records), then open again; "
                    "tsdb export cannot read the database either until then\n",
                    p->name, s, n, s + 1);
            return TSDB_ERR_CORRUPT;
        }
    }
    return 0;
}

static int dict_short(const char *file, const char *by, uint64_t named, uint32_t n)
{
    fprintf(stderr,
            "tsdb: %s, but %s has only %" PRIu32 " records: %s is damaged (its last records, cut as a torn tail, "
            "would be handed out again to new names). Nothing was changed: restore %s from a backup or snapshot (a "
            "copy with at least %" PRIu64 " records), then open again; tsdb export cannot read the database either "
            "until then\n",
            by, file, n, file, file, named);
    return TSDB_ERR_CORRUPT;
}

/* Besides parts and WAL rows (parts_check_series, wal_check_segment), these durable records name series and states,
 * and each was written after the record it names was synced: RETENTION (tsdb_set_retention takes ids SERIES has),
 * CLASSES (a class is decided for a series that exists), and the counts of a MANIFEST whose writer synced
 * (dict_append counts a record once it is synced). So one naming an id the dictionary lacks proves the dictionary
 * lost acknowledged records, typically its last ones, damaged at rest and taken for a torn tail; cut, their ids
 * would go to the next names, which would inherit a retention limit or a class, or (STATES) old rows' codes. State
 * values in parts and the WAL prove nothing: inserts take any code, not only those tsdb_state handed out. */
static int open_check_records(eng *db)
{
    uint32_t n = eng_series_count(db), ns = atomic_load(&db->states.count), ms, mst;
    char by[64];
    if (db->ret_ids > n) {
        snprintf(by, sizeof by, "RETENTION names series %" PRIu64, db->ret_ids - 1);
        return dict_short("SERIES", by, db->ret_ids, n);
    }
    if (db->cls_ids > n) {
        snprintf(by, sizeof by, "CLASSES names series %" PRIu64, db->cls_ids - 1);
        return dict_short("SERIES", by, db->cls_ids, n);
    }
    int rc = manifest_synced_counts(db, &ms, &mst);
    if (rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_CORRUPT)
        return 0; /* none, a writer's without fsync, or damaged: the writer rewrites it, and the parts were checked */
    if (rc)
        return rc;
    if (ms > n) {
        snprintf(by, sizeof by, "MANIFEST counts %" PRIu32 " series", ms);
        return dict_short("SERIES", by, ms, n);
    }
    if (mst > ns) {
        snprintf(by, sizeof by, "MANIFEST counts %" PRIu32 " states", mst);
        return dict_short("STATES", by, mst, ns);
    }
    return 0;
}

/* A writer's open cuts the torn tails it found (SERIES, STATES, CLASSES, RETENTION) only once every check that
 * could refuse the open passed: a part, a WAL row or another record can prove a "torn" record was acknowledged, and
 * a refused open must leave the files as they were, for the operator to repair. */
static int open_cut_tails(eng *db)
{
    int rc = open_check_records(db);
    if (rc == 0)
        rc = series_cut_tail(&db->series);
    if (rc == 0)
        rc = series_cut_tail(&db->states);
    if (rc == 0)
        rc = cls_cut_tail(db);
    if (rc == 0)
        rc = ret_cut_tail(db);
    if (rc == 0)
        rc = lossy_cut_tail(db);
    return rc;
}

/* test hook (tsdb_test_before_parts): runs in an open that lists the parts itself, just before it does */
static void (*test_before_parts)(void *);
static void *test_before_parts_arg;
void tsdb_test_before_parts(void (*fn)(void *), void *arg)
{
    test_before_parts_arg = arg;
    test_before_parts = fn;
}

/* Loads every part, removes leftovers of interrupted writes, and removes parts
 * that a merged part covers (a crash between publishing the merged part and
 * deleting its sources leaves both on disk). */

/* The highest block number in the name of a file that was a part and is not listed any more (retired_, settled_, or the
 * change feed's link to a large insert's part), 0 for any other name. */
static uint64_t gone_part_block(const char *name)
{
    int64_t partition;
    uint64_t lo, hi;
    const char *p = strncmp(name, "retired_", 8) == 0 || strncmp(name, "settled_", 8) == 0 ? name + 8 : NULL;
    if ((!p && !feed_link_file(name, NULL, &p)) || (!part_file_name(p) && !ec_file_name(p)) ||
        sscanf(p, "p%" SCNd64 "_%" SCNu64 "_%" SCNu64 "_", &partition, &lo, &hi) != 3 || hi >= FNO_BOUND_MAX - 1)
        return 0; /* (never handed out: the floor above it, hi + 1, would be past the limit; block_take) */
    return hi;
}

/* Removes a leftover of an earlier process, false (errno says why) when it is still there. A directory with such a name
 * was never one: every temporary of the engine is a file, and no intent can publish a directory as a part. It stays. */
static bool leftover_unlink(eng *db, const char *name)
{
    struct stat st;
    int r = -1;
    if (drop_test_eio_name && strcmp(name, drop_test_eio_name) == 0) /* tests/test_intents.c */
        errno = drop_test_mutant == DROP_MUT_EIO_AS_GONE ? ENOENT : EIO;
    else
        r = unlinkat(db->dirfd, name, 0);
    if (r == 0 || errno == ENOENT)
        return true;
    int err = errno;
    if (fstatat(db->dirfd, name, &st, AT_SYMLINK_NOFOLLOW) == 0 && S_ISDIR(st.st_mode))
        return true;
    errno = err;
    return false;
}

static int load_parts(eng *db, bool read_only, uint64_t min_block)
{
    uint64_t max_block = 0; /* of every name in the directory */
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    int rc = 0;
    db->meta_tier_cache = 1; /* cache meta_says_tier() across all .ec parts opened in this scan */
    /* errno is cleared before every readdir: NULL with errno set is a read error, never the end (a hung or failing
     * NFS server must not look like a directory with fewer parts) */
    for (errno = 0; (e = readdir(d)) != NULL; errno = 0) {
        const char *name = e->d_name;
        /* FNO has the floor of the block numbers, unless a release before the floors wrote it last: the names still on
         * disk then tell of the parts that a drop, a merge or a settle took. */
        if (eng_test_mutant != MUT_FLOOR_NONAMES)
            max_block = MAX(max_block, gone_part_block(name));
        /* Only names the engine writes: a volume may be a directory with the user's own files in it
         * (tsdb_volume_add_dir), and their tmp_notes.txt or retired_old.csv is not ours to delete. */
        if (part_tmp_name(name) || ec_tmp_name(name) || meta_tmp_name(name) || sess_tmp_name(name) ||
            strcmp(name, FNO_FILE ".tmp") == 0 || strcmp(name, "MANIFEST.tmp") == 0 ||
            strcmp(name, "SERIES.tmp") == 0 || strcmp(name, FEED_FILE ".tmp") == 0 ||
            strcmp(name, FEEDSLOTS_FILE ".tmp") == 0 || strcmp(name, "LOSSY.tmp") == 0 ||
            strcmp(name, "CLOCK.tmp") == 0 || strcmp(name, WAL_RELOG_TMP) == 0 ||
            strcmp(name, SESS_RELOG) == 0 || wal_relog_name(name)) {
            /* an interrupted fno_create, clk_create, `tsdb upgrade` or feed file, or a wal_relog that never came to its
             * RELOG (wal_relog_finish has run) */
            if (!read_only && !leftover_unlink(db, name)) {
                /* one that stays could be published under a name of this process's (below, at the directory's fsync) */
                fprintf(stderr, "tsdb: %s: removing the leftover %s: %s: the open fails\n", db->dir, name, strerror(errno));
                rc = TSDB_ERR_IO;
                break;
            }
            continue;
        }
        if (strncmp(name, "retired_", 8) == 0 && part_file_name(name + 8)) {
            /* replaced before the last shutdown: followers may still read it. Without a lifetime nobody is promised the
             * file, but it stays until the number in its name is in FNO as well (graveyard_purge): were it removed here and
             * the open refused, or the power lost, the next open would hand the number out again. */
            if (!read_only && db->ngraveyard < 1u << 20) {
                rc = graveyard_add(db, name, GY_PART,
                                   eng_mono_ms() + (int64_t)MAX(db->opt.obsolete_part_lifetime_s, 0) * 1000);
                if (rc)
                    break;
            }
            continue;
        }
        /* R7's names (src/ecpart.h): each to the file that owns it */
        if (ec_retired_name(name) || settled_part_name(name)) {
            rc = ec_retired_name(name) ? ecgc_load_retired(db, name, read_only)
                                       : eckeep_load_settled(db, name, read_only);
            if (rc)
                break;
            continue;
        }
        bool ec = ec_file_name(name);
        if (!ec && !part_file_name(name))
            continue;
        part *p = NULL;
        int r = ec ? ecpart_load(db, name, read_only, &p)
                   : part_open_as(db->dirfd, name, name, db->opt.pin_index, &p);
        if (r == TSDB_ERR_NOTFOUND || (r == 0 && !p))
            continue; /* removed while we listed the directory (or an .ec file its owner leaves alone) */
        if (r == 0 && p->grows != db->granule_rows) {
            part_unref(p);
            r = TSDB_ERR_CORRUPT;
        }
        if (r == 0 && !p->ec)
            p->verify = db->opt.verify_checksums; /* an .ec part's granules are always checked (E11) */
        if (r == TSDB_ERR_CORRUPT || r == TSDB_ERR_INVALID) {
            /* Never left out quietly: its rows would vanish and older values of
             * the same keys come back, and a merge would make that permanent.
             * Parts are synced before they are named, so this is damage or a bug
             * (or a power loss with fsync = 0, which leaves the same to an operator). */
            fprintf(stderr, "tsdb: part %s is broken (%s): the open fails; rename it to %s.broken to accept the "
                            "loss of its rows\n", name, tsdb_strerror(r), name);
            rc = TSDB_ERR_CORRUPT; /* not counted in st_broken_parts: nobody could read it */
            break;
        }
        if (r != 0) {
            rc = r;
            break;
        }
        if (db->nparts == db->parts_cap) {
            size_t cap = db->parts_cap ? db->parts_cap * 2 : 64;
            part **parts = realloc(db->parts, cap * sizeof *parts);
            if (!parts) {
                part_unref(p);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            db->parts = parts;
            db->parts_cap = cap;
        }
        db->parts[db->nparts++] = p;
        /* the sweeper walks it now, while the index pages part_open just hashed are in memory; a part a newer one
         * covers (below) is removed again by an event */
        stats_ev_add(db, p);
    }
    db->meta_tier_cache = 0;
    if (rc == 0 && errno != 0) {
        fprintf(stderr, "tsdb: reading the directory failed: %s: the open fails\n", strerror(errno));
        rc = TSDB_ERR_IO;
    }
    closedir(d);
    if (rc)
        return rc;

    if (db->nparts)
        qsort(db->parts, db->nparts, sizeof *db->parts, part_qsort_cmp);
    size_t kept = 0, total = db->nparts;
    for (size_t i = 0; i < total; i++) {
        part *p = db->parts[i];
        part *cover = kept ? db->parts[kept - 1] : NULL;
        if (cover && cover->partition == p->partition && p->max_block <= cover->max_block) {
            if (!read_only) {
                /* retire it like a merge would have: into the list, then out */
                db->parts[kept] = p;
                db->nparts = kept + 1;
                part_ref(p);
                db_retire_locked(db, p);
            } else {
                stats_ev_remove(db, p); /* a reader leaves it alone on disk, and does not list it */
            }
            part_unref(p);
            continue;
        }
        db->parts[kept++] = p;
        max_block = MAX(max_block, p->max_block);
    }
    db->nparts = kept;
    if (db->lossy.fd >= 0 || atomic_load_explicit(&db->has_summary, memory_order_acquire)) {
        for (size_t i = 0; i < kept; i++) {
            if (db->parts[i]->ng > 0 && gix_may_have_summary(db->parts[i]))
                summary_note_phys_part_locked(db, db->parts[i]);
        }
    }
    db_recompute_max_parts_locked(db);
    uint64_t next_blk = max_block + 1;
    if (min_block > next_blk)
        next_blk = min_block;
    atomic_store(&db->next_block, next_blk);
    if (read_only)
        return 0;
    /* Every tmp_ file and every intent of an earlier process is gone now, and must be gone on disk before this process
     * names one of its own. The names are made of the pid and a counter that starts at 0, and the pid can be the same (it
     * always is in a container): after a power cut an old intent could come back beside this process's temporaries, or an
     * old temporary under a name that this process's intent holds, and the next open would publish the wrong file. (With
     * the change feed an insert's intent can stay until the end of the open: it moves the counter past its own names.)
     * It makes the names listed above durable as well, which rs_settle_doing relies on. */
    if (db->opt.fsync && intents_test_mutant != INTENTS_MUT_NO_OPEN_SYNC && eng_test_mutant != MUT_REPLICA_DOING_NO_DIRSYNC &&
        tsdb_fsync(db->dirfd) != 0) {
        fprintf(stderr, "tsdb: %s: fsync of the directory: %s: the open fails\n", db->dir, strerror(errno));
        return TSDB_ERR_IO;
    }
    return 0;
}

/* ------------------------------------------------------------- open/close */

int eng_open(const char *dir, const tsdb_options *opts, eng **out) { return eng_open_sched(dir, opts, NULL, out); }

/* eng_open_min_block: optional minimum starting block number for the next eng_open on this thread (consumed at start). */
static __thread uint64_t open_min_block;
static __thread uint64_t open_min_seq; /* the same for the number of its WAL segment (eng_reopen) */

void eng_open_min_block(uint64_t min_block) { open_min_block = min_block; }

/* eng_open_replica asks the open below for a replica (replica.c): taken at its start, so a failed open never leaves it set */
static __thread bool replica_want;
static __thread uint64_t replica_floor;

/* Opens dir as a replica of a cluster volume (replica.c): `floor` is the commit floor the driver saved (every log
 * position up to it is applied at the open). */
int eng_open_replica(const char *dir, const tsdb_options *opts, uint64_t floor, eng **out)
{
    replica_want = true;
    replica_floor = floor;
    return eng_open_sched(dir, opts, NULL, out);
}

/* eng_open_leader: taken at the open's start as well */
static __thread bool leader_want;

int eng_open_leader(const char *dir, const tsdb_options *opts, eng **out)
{
    leader_want = true;
    return eng_open_sched(dir, opts, NULL, out);
}

static __thread int adopt_lockfd = -1;
static __thread eng *adopt_from;
/* A check of the opened engine (eng_reopen), run by the open once nothing can fail any more and before the engine's
 * own threads start: they change the parts list (a merge, a flush), which the check reads without a lock. */
static __thread void (*open_check)(const eng *, void *);
static __thread void *open_check_arg;
static __thread uint32_t open_cvol_num;

void eng_set_open_cvol_num_want(uint32_t vol) { open_cvol_num = vol; }

static uint32_t dict_adopt(series_dict *neu, series_dict *old);

int eng_reopen(eng *old, const char *dir, const tsdb_options *opts, sched *qs, eng **out,
               void (*check)(const eng *neu, void *arg), void *arg)
{
    open_check = check; /* taken by the open; cleared below when it failed before that */
    open_check_arg = arg;
    adopt_from = old;
    /* The storage may have lost anything of the last moments, the newest store of FNO as well: the numbers go on from the
     * old engine's all the same. Else the replay's flush could take the number of a part that was lost, and with it its
     * name, by which `check` would find it there: the loss would go unreported. */
    if (eng_test_mutant != MUT_FLOOR_NOREOPEN) {
        open_min_block = atomic_load(&old->next_block);
        open_min_seq = old->wal_seq + 1;
    }
    int rc;
    if (old->lockfd < 0) {
        rc = eng_open_sched(dir, opts, qs, out);
    } else {
        int fd = fcntl(old->lockfd, F_DUPFD_CLOEXEC, 3); /* the new engine owns this copy; the old one keeps its own */
        if (fd < 0) {
            open_check = NULL;
            adopt_from = NULL;
            open_min_block = open_min_seq = 0;
            return TSDB_ERR_IO;
        }
        adopt_lockfd = fd;
        rc = eng_open_sched(dir, opts, qs, out);
        if (adopt_lockfd >= 0) { /* the open failed before it took the fd */
            close(adopt_lockfd);
            adopt_lockfd = -1;
        }
    }
    open_check = NULL;
    adopt_from = NULL;
    return rc;
}

int eng_test_flusher_fail;
int eng_test_walsync_fail;

int eng_open_sched(const char *dir, const tsdb_options *opts, sched *qs, eng **out)
{
    *out = NULL;
    eng *old_eng = adopt_from;
    adopt_from = NULL;
    feed_opts feed_wanted; /* taken before any failure point: see eng_take_open_feed_want */
    int feed_want = eng_take_open_feed_want(&feed_wanted);
    bool replica = replica_want;
    uint64_t floor = replica_floor;
    replica_want = false;
    bool leader = leader_want;
    leader_want = false;
    uint64_t min_block = open_min_block, min_seq = open_min_seq;
    open_min_block = open_min_seq = 0;
    simd_init();
    /* 64-byte aligned: the hot fields of the write path are laid out in whole cache lines (internal.h, buf_lock) */
    _Static_assert(_Alignof(eng) == 64, "eng is aligned to a cache line");
    eng *db = aligned_alloc(64, (sizeof *db + 63) & ~(size_t)63);
    if (!db)
        return TSDB_ERR_NOMEM;
    memset(db, 0, sizeof *db);
    db->cvol_num = old_eng ? old_eng->cvol_num : open_cvol_num; /* before any replay/merge/flusher thread starts */
    db->leader_open = leader && eng_test_mutant != MUT_LEADER_SWITCH_UNATTACHED; /* before any of its threads start */
    db->ret_fd = -2; /* retention not opened yet */
    db->cls_fd = -2;
    db->lossy.fd = -1;
    if (opts)
        db->opt = *opts;
    else
        tsdb_options_init(&db->opt);
    if (db->opt.value_codec < TSDB_VALUES_AUTO || db->opt.value_codec > TSDB_VALUES_CHIMP) {
        /* other numbers are the codec's own modes (VALUES_FIXED_ONLY), never a choice for every granule */
        free(db);
        return TSDB_ERR_INVALID;
    }
    if (db->opt.follow)
        db->opt.read_only = 1;
    bool ro = db->opt.read_only;
    if (db->opt.max_part_bytes == 0)
        db->opt.max_part_bytes = 4ull << 30;
    if (db->opt.buffer_rows == 0)
        db->opt.buffer_rows = 1u << 20;
    if (db->opt.buffer_rows > TSDB_BUFFER_ROWS_MAX) {
        fprintf(stderr, "tsdb: buffer_rows %zu is above the most a volume takes (%zu)\n", db->opt.buffer_rows,
                (size_t)TSDB_BUFFER_ROWS_MAX);
        free(db);
        return TSDB_ERR_INVALID;
    }
    if (db->opt.wal_max_batch_rows == 0)
        db->opt.wal_max_batch_rows = 65536;
    if (db->opt.retention_merge_s == 0)
        db->opt.retention_merge_s = 3600;
    if (db->opt.merge_idle_s == 0) /* a zeroed struct: merging everything all the time is never meant */
        db->opt.merge_idle_s = 300;
    db->dirfd = db->lockfd = db->wal_fd = db->fno_fd = -1;
    db->fno_next = 1;
    db->series.fd = -1;
    db->clk_saved = INT64_MIN;
    db->clk_saved_exact = INT64_MIN;
    atomic_store(&db->clk_now_bound, INT64_MAX);
    db->lead_now_committed = INT64_MIN;
    if (replica && (ro || db->opt.wal_sync_ms != 0)) { /* a periodic sync would acknowledge before durability (5.1) */
        free(db);
        return TSDB_ERR_INVALID;
    }
    db->wal_enabled = !ro && db->opt.wal_sync_ms >= 0 && !replica;
    db->wal_seq_min = min_seq;
    db->latest_cache_asked = db->opt.latest_cache; /* replica_promote opens the writer with it */
    if (replica)
        db->opt.latest_cache = 0; /* its parts arrive whole (COMMIT): no fold lists to build the table from */
    if (latest_open(db) != 0) { /* the latest table (latest.c); a writer's only */
        free(db);
        return TSDB_ERR_NOMEM;
    }
    pthread_mutex_init(&db->lock, NULL);
    pthread_rwlock_init(&db->cap_rw, NULL);
    atomic_init(&db->cap_gen, UINT64_MAX);
    atomic_init(&db->cap_for, 0);
    pthread_mutex_init(&db->cc_lock, NULL);
    pthread_mutex_init(&db->buf_lock, NULL);
    pthread_mutex_init(&db->flush_lock, NULL);
    pthread_mutex_init(&db->wal_sync_lock, NULL);
    pthread_mutex_init(&db->manifest_lock, NULL);
    pthread_mutex_init(&db->publish_lock, NULL);
    pthread_mutex_init(&db->jr_serial.mu, NULL);
    pthread_cond_init(&db->jr_serial.cv, NULL);
    pthread_mutex_init(&db->lead_mu, NULL);
    pthread_mutex_init(&db->links_mu, NULL);
    pthread_mutex_init(&db->lrq_mu, NULL);
    pthread_mutex_init(&db->wsegs_mu, NULL);
    pthread_cond_init(&db->lead_cv, NULL);
    pthread_mutex_init(&db->refresh_lock, NULL);
    pthread_mutex_init(&db->fail_lock, NULL);
    pthread_mutex_init(&db->tl_mu, NULL);
    if (db->opt.stats >= 0 && tlist_make(db->opt.tenants, db->opt.ntenants, &db->tl) != 0)
        db->tl = NULL; /* too many prefixes: no tenants; the sweeper starts with an empty list */
    db->opt.tenants = NULL; /* the caller's strings are not ours past this call */
    db->opt.ntenants = 0;
    pthread_mutex_init(&db->fno_lock, NULL);
    pthread_mutex_init(&db->dir_sync_lock, NULL);
    pthread_cond_init(&db->dir_sync_cv, NULL);
    db->p2_grp = jr_p2_group_new();
    pthread_mutex_init(&db->feed_slot_write_lock, NULL);
    pthread_mutex_init(&db->feed_ckpt_lock, NULL);
    pthread_mutex_init(&db->feed_lock, NULL);
    atomic_init(&db->feed_data_fno, 0);
    tsdb_cond_init_mono(&db->feed_cv);
    feed_rw_init(db);
    pthread_mutex_init(&db->meta_lock, NULL);
    pthread_mutex_init(&db->lossy_lock, NULL);
    pthread_rwlock_init(&db->lossy_rw, NULL);
    pthread_cond_init(&db->lossy_cv, NULL);
    atomic_init(&db->has_lossy, false);
    atomic_init(&db->has_summary, false);
    atomic_init(&db->sum_gen, 1);
    atomic_init(&db->lossy_gen, 0);
    atomic_init(&db->lossy_finer_seq, 0);
    atomic_init(&db->lead_lossy_pin, 0);
    atomic_init(&db->feed_slot_pin, 0);
    atomic_init(&db->feed_isr_free_pct, 100);
    db->fs_fd = -1;
    pthread_cond_init(&db->wal_cv, NULL);
    tsdb_cond_init_mono(&db->merge_cv);
    tsdb_cond_init_mono(&db->merged_cv);
    tsdb_cond_init_mono(&db->flush_cv);
    tsdb_cond_init_mono(&db->walsync_cv);

    int rc;
    db->dir = strdup(dir);
    const bool made = !ro && mkdir(dir, 0755) == 0;
    db->dirfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (!db->dir || db->dirfd < 0) {
        rc = db->dir ? TSDB_ERR_IO : TSDB_ERR_NOMEM;
        goto fail;
    }
    /* A new database's own name, before anything goes into it: made here, or by a process that died before this (no META) */
    if (!ro && db->opt.fsync && (made || faccessat(db->dirfd, META_FILE, F_OK, 0) != 0) && (rc = ondisk_parent(dir, "parent")) != 0)
        goto fail;
    if (!ro && !meta_nfsha_open_allowed()) {
        if (adopt_lockfd >= 0) {
            /* a reopen of this directory by the process that holds its lock (eng_reopen_lockfd): the same open
             * file description, so the lock is never released between the old engine and the new one */
            db->lockfd = adopt_lockfd;
            adopt_lockfd = -1;
        } else {
            db->lockfd = openat(db->dirfd, "LOCK", O_RDWR | O_CREAT | O_CLOEXEC, 0644);
            if (db->lockfd < 0) {
                rc = TSDB_ERR_IO;
                goto fail;
            }
            if (flock(db->lockfd, LOCK_EX | LOCK_NB) != 0) {
                rc = TSDB_ERR_LOCKED;
                goto fail;
            }
        }
    }
    if (replica && faccessat(db->dirfd, META_FILE, F_OK, 0) != 0) { /* before meta_load_or_create would make one */
        fprintf(stderr, "tsdb: %s: no META (requires=replica): not opened as a replica\n", dir);
        rc = TSDB_ERR_INVALID;
        goto fail;
    }
    if ((rc = meta_load_or_create(db, ro)) != 0 || (rc = tier_engine_attach(db)) != 0) /* R7: after META */
        goto fail;
    /* Shared NFS mode (MUST-FIX 5): set db->shlock BEFORE series/lossy/wal_open so WAL segment creation and
     * replay flushes during open immediately take OFD locks and record ledger commits. */
    if (!ro) {
        struct shlock_grant *shg_early = meta_nfsha_open_grant_get();
        if (shg_early)
            atomic_store_explicit(&db->shlock, shg_early, memory_order_release);
    }
    if (replica && !db->replica_req) {
        /* a replica cuts its log to the leader's and skips what its links say: on a directory that was never made for
         * one (cvolfs writes requires=replica into a cluster volume's META) that would rewrite a stranger's data */
        fprintf(stderr, "tsdb: %s: META does not say requires=replica: not opened as a replica\n", dir);
        rc = TSDB_ERR_INVALID;
        goto fail;
    }
    if (!ro && (rc = wal_relog_finish(db->dirfd, dir)) != 0) /* before SESSIONS and any segment is read */
        goto fail;
    if ((rc = feed_open_reconcile(db, feed_want, &feed_wanted)) != 0)
        goto fail;
    if ((rc = series_open(&db->series, db->dirfd, "SERIES", ro, db->opt.fsync)) != 0 ||
        (rc = series_open(&db->states, db->dirfd, "STATES", ro, db->opt.fsync)) != 0 ||
        (rc = ret_open(db, ro)) != 0 || (rc = cls_open(db, ro)) != 0 || /* classes before the WAL replay */
        (rc = lossy_open(db, ro)) != 0 ||
        (rc = ecdiverge_open(db)) != 0) /* R8 (D8): a DIVERGED volume is refused from its first request on */
        goto fail;
    if (!ro) {
        db->sess = sess_tab_new(TSDB_SESSION_TAB_MAX);
        if (!db->sess) {
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
        if ((rc = sess_tab_load(db->sess, db->dirfd)) != 0)
            goto fail;
        if (old_eng && (rc = sess_tab_merge(db->sess, old_eng->sess)) != 0)
            goto fail;
    }
    db->series.before_append = jr_dict_series; /* a leader's marker first (jr_markers); nothing without one */
    db->series.before_arg = db;
    db->series.on_plain_create = lossy_on_plain_create;
    db->series.on_plain_create_arg = db;
    db->states.before_append = jr_dict_state;
    db->states.before_arg = db;
    uint32_t adopted_series = 0, adopted_states = 0;
    if (old_eng) {
        /* Adopt old_eng's handed-out name pointers before stats_start() or any other thread can read db->series
         * lock-free via series_name(). Until open succeeds, old_eng retains ownership of [0..adopted_*), so
         * eng_close(db) on any later failure leaves old_eng's strings untouched. */
        adopted_series = dict_adopt(&db->series, &old_eng->series);
        adopted_states = dict_adopt(&db->states, &old_eng->states);
        db->series.keep_prefix = adopted_series;
        db->states.keep_prefix = adopted_states;
    }
    if (db->opt.stats > 0)
        stats_start(db, false); /* follows the open: load_parts hands it each part as it reads it */
    bool has_manifest = faccessat(db->dirfd, "MANIFEST", F_OK, 0) == 0;
    if (ro && has_manifest) {
        /* a reader follows what the writer published, not the directory */
        /* a MANIFEST caught mid-rewrite is read again, but a damaged one is not an empty database */
        /* and parts naming series SERIES lacks are not an empty view either: the open waits as a follower would,
           then fails (follow_refresh); nor is a listed part under no name (follow_part_gone): the writer renamed or
           removed it after that MANIFEST, so the open reads the next one, and fails past the patience */
        while ((rc = follow_refresh(db)) == 0 && !db->follow_version &&
               (db->manifest_bad_since || db->series_gap_since || db->series_bad_since || db->part_gone_since))
            usleep(10000);
        bool cls_bad = false;
        if (rc == 0) { /* CLASSES was read again after MANIFEST: its records come before the parts that use them */
            rc = cls_check_parts(db);
            cls_bad = rc != 0;
        }
        /* CLASSES can also be newer than this MANIFEST: a merge after it may have deleted a series' newest rows,
         * and a switch then put its class change below rows this MANIFEST still lists. The writer published the
         * merge's MANIFEST before that switch, so a MANIFEST read again passes; on damage it stays the same. Only
         * then: a follow_refresh that failed past its patience above has waited already. */
        for (int i = 0; cls_bad && rc == TSDB_ERR_CORRUPT && i < 100; i++) {
            uint64_t seen = db->follow_check;
            usleep(10000);
            if ((rc = follow_refresh(db)) == 0)
                rc = db->follow_check != seen ? cls_check_parts(db) : TSDB_ERR_CORRUPT;
        }
        if (rc)
            goto fail;
    } else {
        if (!ro && (rc = intents_recover(db)) != 0) /* before tmp files are cleaned up */
            goto fail;
        if (!ro && (rc = snap_sweep(db)) != 0) /* no snapshot outlives the engine that made it (src/snapshot.c) */
            goto fail;
        if (test_before_parts)
            test_before_parts(test_before_parts_arg);
        if ((rc = load_parts(db, ro, min_block)) != 0 || (rc = parts_check_series(db, ro)) != 0 ||
            (rc = cls_check_parts(db)) != 0 || (rc = latest_build(db)) != 0 ||
            (rc = ppos_open(db)) != 0 || (rc = ecgcmk_open(db)) != 0) /* PPOS & GCMK before WAL/replica replay */
            goto fail;
        if (!ro && (rc = rs_settle_doing(db)) != 0) /* before the replay: its flushes take block numbers */
            goto fail;
        /* a follower takes WAL rows from the writer's manifest once there is one; a writer cuts torn tails only
           after the WAL's checks too, just before the replay writes anything */
        if (replica)
            rc = replica_open_log(db, floor, open_cut_tails);
        else if (!db->opt.follow)
            rc = wal_open(db, ro ? NULL : open_cut_tails);
        else if (!ro)
            rc = open_cut_tails(db);
        if (rc != 0)
            goto fail;
        /* R8 (r8f F4, r8k-gc): a promoted cluster EC leader pins its own lead epoch (wal_seq >> 40) on its coldvol,
         * so even if deposed with an up-to-date metadata copy, puts and deletes carry its own lead epoch, never the
         * new leader's. */
        if (!replica && db->ec_cluster && db->ecstate && db->ecstate->cold) {
            uint64_t le = db->wal_seq >> 40;
            if (le > 0)
                atomic_store_explicit(&db->ecstate->cold->lead_epoch, le, memory_order_release);
        }
    }
    if (db->wal_enabled) /* positions are log numbers: what the open found is the durable end (eng_leader_commit) */
        atomic_store_explicit(&db->wal_appended, db->fno_next - 1, memory_order_relaxed),
            atomic_store(&db->wal_durable, db->fno_next - 1),
            atomic_store_explicit(&db->feed_data_fno, db->fno_next - 1, memory_order_relaxed);
    if (!ro && (db->wal_enabled || db->rp) && atomic_load(&db->feed_on)) {
        if (!db->rp)
            feed_pos_note(db, db->wal_seq, db->wal_off, db->fno_next - 1, true);
        if ((rc = feedslot_replay_tail(db)) != 0)
            goto fail;
        uint64_t up_to = db->rp ? replica_applied_end(db) : (db->fno_next - 1);
        uint64_t dfno = feedslot_last_data_fno(db, up_to);
        atomic_store_explicit(&db->feed_data_fno, dfno, memory_order_release);
    }
    if (!ro) {
        if (!db->rp)
            db->wal_flushed = db->wal_seq - 1; /* the replay put every older segment into parts */
        /* and unlinked them, with a directory fsync: all but the ones a failed unlink or rename left (wal_open) */
        db->wal_removed = db->wal_removed_synced = db->wal_open_removed;
        if ((rc = manifest_publish(db)) != 0)
            goto fail;
    }

    if ((rc = ret_clock_init(db)) != 0)
        goto fail;
    if (qs) {
        db->sched = qs;
    } else {
        db->sched = sched_new(db->opt.query_threads, db->opt.request_threads);
        db->own_sched = true;
        if (!db->sched) {
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
    }
    stats_open_done(db); /* load_parts changed the list without db->lock: from here the sweeper may read it */
    tier_engine_ready(db); /* R15: parts & WAL loaded: attach/sweep worker may now inspect db->parts under db->lock */
    if (open_check) { /* a reopen's comparison with the engine it replaces: before any thread changes the parts */
        void (*check)(const eng *, void *) = open_check;
        open_check = NULL;
        check(db, open_check_arg);
    }
    if (!ro && atomic_load(&db->feed_on) && (rc = feed_open_finish(db)) != 0) /* F2: commits, drops, limits cut short */
        goto fail;
    if (!ro && db->tier && (rc = ecgc_open_sweep(db)) != 0) /* R7 (D6): orphan chunks, before any thread starts */
        goto fail;
    /* Shared NFS mode (F1, M15): attach grant and OFD-lock engine open fds BEFORE starting any background threads! */
    if (!ro) {
        struct shlock_grant *shg = meta_nfsha_open_grant_get();
        if (shg && (rc = eng_shlock_attach(db, shg)) != 0)
            goto fail;
    }
    if (!ro && db->opt.merge_threads > 0) {
        db->mergers = calloc((size_t)db->opt.merge_threads, sizeof *db->mergers);
        for (int i = 0; db->mergers && i < db->opt.merge_threads; i++)
            if (tsdb_thread_create(&db->mergers[db->nmergers], merge_thread_main, db) == 0)
                db->nmergers++;
    }
    /* The periodic WAL sync's clock starts here, before the walsync thread starts (a volume's reopen included): left at
     * 0, the first wake would find the sync overdue on any machine up longer than wal_sync_ms and sync (closing the
     * open rows record) at once instead of wal_sync_ms after the open. Taken before the thread starts, not by it, so
     * a row acknowledged right after the open waits no longer than wal_sync_ms either. */
    db->last_wal_sync_ms = eng_mono_ms();
    if (eng_test_mutant == MUT_WALSYNC_FROM_ZERO) /* planted: the old clock from 0 on a machine up for a period */
        db->last_wal_sync_ms -= db->opt.wal_sync_ms;
    if (!ro) {
        int trc = eng_test_flusher_fail > 0 ? (eng_test_flusher_fail--, EAGAIN)
                                            : tsdb_thread_create(&db->flusher, flusher_main, db);
        if (trc != 0) {
            fprintf(stderr, "tsdb: %s: cannot start flusher thread: %s\n", dir, strerror(trc));
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
        db->has_flusher = true;
        if (db->wal_enabled && db->opt.wal_sync_ms > 0) {
            trc = eng_test_walsync_fail > 0 ? (eng_test_walsync_fail--, EAGAIN)
                                            : tsdb_thread_create(&db->walsync, walsync_main, db);
            if (trc != 0) {
                fprintf(stderr, "tsdb: %s: cannot start walsync thread: %s\n", dir, strerror(trc));
                rc = TSDB_ERR_NOMEM;
                goto fail;
            }
            db->has_walsync = true;
        }
    }
    if (!ro && atomic_load(&db->feed_on) && (rc = feed_cleaner_start(db)) != 0)
        goto fail;
    atomic_store(&db->follow_ok_ms, eng_mono_ms());
    if (db->opt.follow && tsdb_thread_create(&db->follower, follower_main, db) == 0)
        db->has_follower = true;
    latest_start(db);
    if (!ro && db->tier) {
        ecsettle_eng_ready(db); /* R7: the settle thread may take this engine from here on */
        ecgc_eng_ready(db);     /* R8: the GC worker may take this cluster EC engine from here on */
    }
    if (!ro && db->opt.obsolete_part_lifetime_s <= 0) /* what earlier processes retired: nobody is promised the files, and
                                                       * FNO has the numbers of their names now (load_parts) */
        graveyard_purge(db, false);
    if (old_eng) {
        /* Commit name ownership transfer: db now owns [0..adopted_*); old_eng skips freeing them. */
        db->series.keep_prefix = 0;
        db->states.keep_prefix = 0;
        old_eng->adopted_series = adopted_series;
        old_eng->adopted_states = adopted_states;
        old_eng->series.keep_prefix = adopted_series;
        old_eng->states.keep_prefix = adopted_states;
    }
    *out = db;
    return 0;
fail:
    eng_close(db);
    return rc;
}

/* Stops and joins the threads of the engine, which then does nothing on its own: for a volume that is about to be
 * opened again (ha.md 15.5), so no thread of the old engine writes beside the new one. No flush: what was durable
 * is in the WAL, which the new open replays. A thread inside a hung call keeps this waiting: no deadline. There is no
 * way back into service, and the close of a halted engine writes nothing (eng_hands_off). */
void eng_halt(eng *db)
{
    atomic_store(&db->halted, true);
    if (db->has_flusher || db->has_walsync) {
        pthread_mutex_lock(&db->buf_lock);
        db->flusher_stop = true;
        pthread_cond_broadcast(&db->flush_cv);
        pthread_cond_broadcast(&db->walsync_cv);
        pthread_mutex_unlock(&db->buf_lock);
        if (db->has_walsync) {
            pthread_join(db->walsync, NULL);
            db->has_walsync = false;
        }
        if (db->has_flusher) {
            pthread_join(db->flusher, NULL);
            db->has_flusher = false;
        }
    }
    if (db->has_follower) {
        pthread_mutex_lock(&db->buf_lock);
        db->follower_stop = true;
        pthread_cond_broadcast(&db->flush_cv);
        pthread_mutex_unlock(&db->buf_lock);
        pthread_join(db->follower, NULL);
        db->has_follower = false;
    }
    feed_cleaner_stop(db);
    latest_stop(db);
    pthread_mutex_lock(&db->lock);
    atomic_store(&db->stop, true);
    pthread_cond_broadcast(&db->merge_cv);
    pthread_cond_broadcast(&db->merged_cv);
    pthread_mutex_unlock(&db->lock);
    for (int i = 0; i < db->nmergers; i++)
        pthread_join(db->mergers[i], NULL);
    db->nmergers = 0;
    if (settle_mutant != SETTLE_MUT_NOHALTSTOP)
        ecsettle_eng_stop(db); /* R7: no settle of this engine runs from here on (abandoned or waited for) */
    tierctl_eng_stop(db);      /* R15: no shrink re-encode of this engine runs from here on */
    ecgc_eng_stop(db);         /* R8: no cluster GC round of this engine runs from here on */
    if (eckeep_mutant != ECKEEP_MUT_NOHALTSTOP)
        eckeep_eng_stop(db); /* R7: the digest thread holds part references and takes db->lock */
}

/* The names of `old` that `neu` also holds at the same index become `neu`'s: it frees its own copy and keeps the
 * pointer the old engine handed out. Only a prefix (the dictionaries are append-only, so a recovered one is the same
 * names): the first difference stops it, and the rest is kept by eng_retire as before. Returns how many.
 * Runs single-threaded on `neu` inside eng_open_sched before any thread starts (and after series_open discarded
 * open-time older snapshots), so lock-free series_name() readers on `neu` cannot race with it. */
static uint32_t dict_adopt(series_dict *neu, series_dict *old)
{
    if (!neu->file || !old->file)
        return 0;
    pthread_mutex_lock(&old->lock); /* both are leaf locks taken only here together: no order to keep */
    pthread_mutex_lock(&neu->lock);
    uint32_t n = MIN(atomic_load_explicit(&old->count, memory_order_acquire),
                     atomic_load_explicit(&neu->count, memory_order_relaxed)),
             i = 0;
    for (; i < n && strcmp(old->names[i], neu->names[i]) == 0; i++) {
        if (old->names[i] != neu->names[i]) {
            free(neu->names[i]);
            neu->names[i] = old->names[i];
        }
    }
    pthread_mutex_unlock(&neu->lock);
    pthread_mutex_unlock(&old->lock);
    return i;
}

/* Appends the name strings of d from index `from` on to *vec (freed by the owner of the vector, at tsdb_close). */
static void names_take(series_dict *d, uint32_t from, char ***vec, size_t *n, size_t *cap)
{
    uint32_t cnt = atomic_load(&d->count);
    if (!d->file || cnt <= from)
        return;
    cnt -= from;
    if (*n + cnt > *cap) {
        size_t nc = (*n + cnt) * 2;
        char **v = realloc(*vec, nc * sizeof *v);
        if (!v)
            return; /* the strings stay allocated and are never freed: a leak of a few bytes, not a dangling name */
        *vec = v;
        *cap = nc;
    }
    for (uint32_t i = 0; i < cnt; i++)
        (*vec)[(*n)++] = d->names[from + i];
}

int eng_retire(eng *db, pthread_mutex_t *mu, char ***kept, size_t *nkept, size_t *capkept)
{
    if (!db)
        return 0;
    db->retiring = true;
    pthread_mutex_lock(mu); /* retires of several volumes run at once; the close below may be slow and is outside */
    names_take(&db->series, db->adopted_series, kept, nkept, capkept);
    names_take(&db->states, db->adopted_states, kept, nkept, capkept);
    pthread_mutex_unlock(mu);
    return eng_close(db);
}

void (*eng_test_close_hook)(eng *db);

int eng_close(eng *db)
{
    if (!db)
        return 0;
    int rc = 0;
    /* A leader steps down before it closes: its flushes wait for the commit point, which may never move again (the ISR
     * is gone), and what it holds above the commit point is not its to make durable in parts (C7). The WAL keeps every
     * row; the directory opens as a replica (or a writer again) and replays it (internal.h, eng_leader_attach). */
    if (eng_jr(db) && eng_test_mutant != MUT_LEADER_CLOSE_WAIT)
        eng_leader_depose(db);
    if (db->has_flusher || db->has_walsync) {
        pthread_mutex_lock(&db->buf_lock);
        db->flusher_stop = true;
        pthread_cond_broadcast(&db->flush_cv);
        pthread_cond_broadcast(&db->walsync_cv);
        pthread_mutex_unlock(&db->buf_lock);
        if (db->has_walsync) {
            pthread_join(db->walsync, NULL);
            db->has_walsync = false;
        }
        if (db->has_flusher) {
            pthread_join(db->flusher, NULL);
            db->has_flusher = false;
        }
    }
    if (db->has_follower) {
        pthread_mutex_lock(&db->buf_lock);
        db->follower_stop = true;
        pthread_cond_broadcast(&db->flush_cv);
        pthread_mutex_unlock(&db->buf_lock);
        pthread_join(db->follower, NULL);
    }
    feed_cleaner_stop(db); /* before the final flush and wal_close: it unlinks and syncs the directory */
    const bool hands_off = eng_hands_off(db);
    bool deposed = eng_jr(db) && atomic_load(&db->lead_deposed) && eng_test_mutant != MUT_LEADER_CLOSE_FLUSH;
    if (!db->opt.read_only && db->active && !hands_off && !deposed && db->wal_enabled && atomic_load(&db->feed_on))
        feedslot_flush_due(db, true);
    if (!db->opt.read_only && db->active && !hands_off && !deposed)
        rc = eng_flush(db);
    else if (hands_off && !db->retiring)
        rc = eng_check(db); /* a failed engine's close fails, halted or not */

    pthread_mutex_lock(&db->lock);
    atomic_store(&db->stop, true);
    pthread_cond_broadcast(&db->merge_cv);
    pthread_cond_broadcast(&db->merged_cv);
    pthread_mutex_unlock(&db->lock);
    for (int i = 0; i < db->nmergers; i++)
        pthread_join(db->mergers[i], NULL);
    free(db->mergers);
    tier_engine_unreg(db); /* R15: remove from tier->engs and drain attach/sweep before parts/ecgc/locks go */
    ecsettle_eng_stop(db); /* R7: before the parts go: a settle of this engine is abandoned or waited for */
    ecgc_eng_stop(db);     /* R8: before the parts and GCMK go */
    eckeep_eng_stop(db); /* R7: before the parts go (the digest thread references them and takes db->lock) */
    stats_stop(db);
    latest_close(db); /* after the final flush: it folds into the table too */
    if (db->own_sched)
        sched_free(db->sched);
    /* the replica's now, before wal_close frees its state (a clock read after it is the wall clock's) */
    int64_t clk_log_now = db->rp ? MAX(atomic_load(&db->clock_floor), replica_now_ms(db)) : INT64_MIN;
    wal_close(db);
    if (db->sess) {
        sess_tab_free(db->sess);
        db->sess = NULL;
    }
    for (size_t i = 0; i < db->ntails; i++)
        mt_unref(db->tails[i].m);
    db->ntails = 0;
    if (db->dirfd >= 0 && !db->opt.read_only && !hands_off)
        graveyard_purge(db, false); /* the rest is collected at the next open */
    if (eng_test_close_hook)
        eng_test_close_hook(db);
    free(db->graveyard);

    for (size_t i = 0; i < db->nparts; i++)
        part_unref(db->parts[i]);
    free(db->parts);
    db->series.keep_names = db->states.keep_names = db->retiring;
    if (db->series.file)
        series_close(&db->series);
    if (db->states.file)
        series_close(&db->states);
    if (db->ret_fd != -2 && !db->opt.read_only && !hands_off && rc == 0)
        (void)ret_clock_close(db, clk_log_now); /* every reader of the clock is joined: CLOCK gets the newest now (a
                                                 * failure loses nothing for the next writer: its now never passed
                                                 * clk_durable; a read-only open takes the lead off, design.md) */
    if (db->ret_fd != -2)
        ret_close(db);
    if (db->cls_fd != -2)
        cls_close(db);
    lossy_close(db);
    ppos_close(db);
    ecgcmk_close(db);
    while (db->cc_free) {
        codec_ctx *c = db->cc_free;
        db->cc_free = c->next;
        codec_free(c);
    }
    if (db->fno_fd >= 0)
        close(db->fno_fd);
    fslots_close(db);
    feed_index_free(db);
    if (db->lockfd >= 0)
        close(db->lockfd);
    if (db->dirfd >= 0)
        close(db->dirfd);
    pthread_mutex_destroy(&db->lock);
    pthread_rwlock_destroy(&db->cap_rw);
    free(db->cap_pks);
    free(db->cap_cnts);
    pthread_mutex_destroy(&db->cc_lock);
    pthread_mutex_destroy(&db->buf_lock);
    pthread_mutex_destroy(&db->flush_lock);
    pthread_mutex_destroy(&db->wal_sync_lock);
    pthread_mutex_destroy(&db->manifest_lock);
    pthread_mutex_destroy(&db->publish_lock);
    pthread_mutex_destroy(&db->jr_serial.mu);
    pthread_cond_destroy(&db->jr_serial.cv);
    pthread_mutex_destroy(&db->lead_mu);
    pthread_mutex_destroy(&db->links_mu);
    pthread_mutex_destroy(&db->lrq_mu);
    free(db->lrq);
    pthread_mutex_destroy(&db->wsegs_mu);
    free(db->wsegs);
    pthread_cond_destroy(&db->lead_cv);
    pthread_mutex_destroy(&db->refresh_lock);
    pthread_mutex_destroy(&db->fail_lock);
    pthread_mutex_destroy(&db->tl_mu);
    tlist_unref(db->tl);
    pthread_mutex_destroy(&db->fno_lock);
    pthread_mutex_destroy(&db->dir_sync_lock);
    pthread_cond_destroy(&db->dir_sync_cv);
    jr_p2_group_free(db->p2_grp);
    db->p2_grp = NULL;
    pthread_mutex_destroy(&db->feed_lock);
    pthread_mutex_destroy(&db->feed_ckpt_lock);
    pthread_mutex_destroy(&db->feed_slot_write_lock);
    pthread_cond_destroy(&db->feed_cv);
    feed_rw_destroy(db);
    feed_replay_free(db);
    pthread_mutex_destroy(&db->meta_lock);
    pthread_mutex_destroy(&db->lossy_lock);
    pthread_rwlock_destroy(&db->lossy_rw);
    pthread_cond_destroy(&db->lossy_cv);
    pthread_cond_destroy(&db->wal_cv);
    pthread_cond_destroy(&db->merge_cv);
    pthread_cond_destroy(&db->merged_cv);
    pthread_cond_destroy(&db->flush_cv);
    pthread_cond_destroy(&db->walsync_cv);
    tier_engine_detach(db); /* R7: after the parts went (an .ec part reaches the tier through its engine) */
    ecdiverge_close(db); /* after the tier's threads stopped (eckeep's digest appends to it) */
    free(db->dir);
    free(db);
    return rc;
}

/* ---------------------------------------------------------------- series */

/* ---------------------------------------------------------- fail-stop */

void eng_fail(eng *db, const char *what, int err)
{
    pthread_mutex_lock(&db->fail_lock);
    if (!atomic_load(&db->failed)) {
        snprintf(db->fail_msg, sizeof db->fail_msg, "%s: %s failed: %s", db->dir, what, strerror(err ? err : EIO));
        fprintf(stderr, "tsdb: %s; no more writes until the database is reopened\n", db->fail_msg);
        atomic_store_explicit(&db->failed, true, memory_order_release);
    }
    pthread_mutex_unlock(&db->fail_lock);
    if (eng_jr(db)) { /* a leader's waits for the commit point end (indeterminate); lead_mu, a leaf, after the store */
        pthread_mutex_lock(&db->lead_mu);
        pthread_cond_broadcast(&db->lead_cv);
        pthread_mutex_unlock(&db->lead_mu);
    }
}

/* Every WAL segment unlinked before a directory fsync stays unlinked after a power loss: wal_removed_synced
 * follows each one (the WAL tail kept for class switches, and empty merge outputs, shrink with it). */
static void removed_synced_to(eng *db, uint64_t removed)
{
    uint64_t cur = atomic_load(&db->wal_removed_synced);
    while (cur < removed && !atomic_compare_exchange_weak(&db->wal_removed_synced, &cur, removed)) {
    }
}

int eng_sync_dir(eng *db, const char *what)
{
    uint64_t removed = atomic_load(&db->wal_removed); /* unlinked before the fsync below */
    if (!db->opt.fsync) {
        int rc = eng_check(db);
        if (rc == 0) {
            removed_synced_to(db, removed);
            pthread_mutex_lock(&db->dir_sync_lock);
            uint64_t seq = ++db->dsync_want;
            atomic_store(&db->dsync_started, seq);
            atomic_store(&db->dsync_done, seq);
            pthread_mutex_unlock(&db->dir_sync_lock);
        }
        return rc;
    }
    pthread_mutex_lock(&db->dir_sync_lock);
    uint64_t want = ++db->dsync_want; /* covers every rename/link made before this call */
    int rc = 0;
    while (atomic_load_explicit(&db->dsync_done, memory_order_acquire) < want) {
        if (db->dsync_active) {
            pthread_cond_wait(&db->dir_sync_cv, &db->dir_sync_lock);
            if (eng_check(db)) {
                rc = TSDB_ERR_IO;
                break;
            }
            continue;
        }
        if (eng_check(db)) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint64_t target = db->dsync_want;
        atomic_store_explicit(&db->dsync_started, target, memory_order_release);
        db->dsync_active = true;
        pthread_mutex_unlock(&db->dir_sync_lock);

        int fr = tsdb_fsync(db->dirfd);
        int ferr = fr != 0 ? errno : 0;

        pthread_mutex_lock(&db->dir_sync_lock);
        db->dsync_active = false;
        if (fr != 0) {
            /* Fail-stop for every caller, never just the one that ran this fsync: the kernel reports the error once,
             * and a caller it covered (its entries named before this fsync began) would run the next fsync, get 0 and
             * report durable names that may never reach the disk. The waiters see the failed engine and return
             * TSDB_ERR_IO. */
            rc = TSDB_ERR_IO;
            eng_fail(db, what, ferr);
            pthread_cond_broadcast(&db->dir_sync_cv);
            break;
        }
        atomic_store_explicit(&db->dsync_done, target, memory_order_release);
        pthread_cond_broadcast(&db->dir_sync_cv);
    }
    pthread_mutex_unlock(&db->dir_sync_lock);
    if (rc == 0)
        removed_synced_to(db, removed);
    return rc;
}

int eng_failed_msg(eng *db, char *msg, size_t len)
{
    if (!eng_check(db))
        return 0;
    if (msg && len) {
        pthread_mutex_lock(&db->fail_lock);
        snprintf(msg, len, "%s", db->fail_msg);
        pthread_mutex_unlock(&db->fail_lock);
    }
    return TSDB_ERR_IO;
}

/* A failed dictionary append may leave a torn record, which ends the file for
 * the next open: nothing may be appended after it. After a failure, existing
 * names are still found. */
static int dict_get_hook(eng *db, series_dict *d, const char *what, const char *name, bool create, int type,
                         uint8_t flags, uint32_t *id, bool *created, int (*pre_sync)(void *ctx, uint32_t id),
                         void (*post_sync)(void *ctx, int rc), void *pre_ctx)
{
    if (created)
        *created = false;
    if (create && eng_check(db)) {
        int rc = series_get_ex(d, name, false, type, flags, id);
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_IO : rc;
    }
    errno = 0;
    int rc = series_get_ex_hook(d, name, create, type, flags, id, created, pre_sync, post_sync, pre_ctx);
    /* errno 0: refused because an earlier append failed. That creator fails the engine with the real cause; this
     * one knows none, and the first eng_fail names the failure. */
    if (rc == TSDB_ERR_IO && create && !db->opt.read_only && errno != 0)
        eng_fail(db, what, errno);
    /* The engine worked when a creation began (above). A leader's marker of the name is committed before the record is
     * written, so the replicas may have the name although this append failed. */
    return leader_outcome(db, create, rc);
}

static int dict_get(eng *db, series_dict *d, const char *what, const char *name, bool create, int type, uint8_t flags,
                    uint32_t *id)
{
    return dict_get_hook(db, d, what, name, create, type, flags, id, NULL, NULL, NULL, NULL);
}

/* A replica makes names only as its log says (replica.c): the entry with this id is the next one of the dictionary, or
 * one it holds already (a replay after a restart); anything else means its history is not the leader's. */
static int dict_apply(eng *db, series_dict *d, const char *what, const char *name, size_t len, int type, uint8_t flags,
                      bool is_state, uint32_t id)
{
    char *s = malloc(len + 1);
    if (!s)
        return TSDB_ERR_NOMEM;
    memcpy(s, name, len);
    s[len] = 0;
    uint32_t have = 0;
    int rc;
    uint32_t count = atomic_load(&d->count);
    if (id < count) {
        rc = series_get_ex(d, s, false, 0, 0, &have);
        rc = rc == 0 && (have != id || (!is_state && (series_type(d, id) != type || series_flags(d, id) != flags)))
                 ? TSDB_ERR_CORRUPT
             : rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT
                                       : rc;
    } else if (id == count) {
        rc = dict_get(db, d, what, s, true, is_state ? 0 : type, is_state ? 0 : flags, &have);
        if (rc == 0 && have != id)
            rc = TSDB_ERR_CORRUPT;
    } else {
        rc = TSDB_ERR_CORRUPT;
    }
    if (rc == TSDB_ERR_CORRUPT)
        fprintf(stderr, "tsdb: %s: the %s entry %" PRIu32 " (\"%s\") does not follow this replica's dictionary of %" PRIu32
                        " entries: its history is not the leader's\n", db->dir, is_state ? "STATES" : "SERIES", id, s, count);
    free(s);
    return rc;
}

int eng_series_apply(eng *db, const char *name, size_t len, int type, uint8_t flags, uint32_t id)
{
    return dict_apply(db, &db->series, "append to the series dictionary", name, len, type, flags, false, id);
}

int eng_state_apply(eng *db, const char *name, size_t len, uint32_t id)
{
    return dict_apply(db, &db->states, "append to the state dictionary", name, len, 0, 0, true, id);
}

int eng_series_apply_hook(eng *db, const char *name, size_t len, int type, uint8_t flags, uint32_t id,
                          int (*pre_sync)(void *ctx, uint32_t id), void (*post_sync)(void *ctx, int rc), void *pre_ctx)
{
    char *s = malloc(len + 1);
    if (!s)
        return TSDB_ERR_NOMEM;
    memcpy(s, name, len);
    s[len] = 0;
    uint32_t have = 0;
    int rc;
    uint32_t count = atomic_load(&db->series.count);
    if (id < count) {
        rc = series_get_ex(&db->series, s, false, type, flags, &have);
        if (rc != 0 || have != id)
            rc = TSDB_ERR_CORRUPT;
    } else if (id > count) {
        rc = TSDB_ERR_CORRUPT;
    } else {
        rc = dict_get_hook(db, &db->series, "append to the series dictionary", s, true, type, flags, &have, NULL,
                           pre_sync, post_sync, pre_ctx);
        if (rc == 0 && have != id)
            rc = TSDB_ERR_CORRUPT;
    }
    if (rc == TSDB_ERR_CORRUPT)
        fprintf(stderr, "tsdb: %s: the SERIES entry %" PRIu32 " (\"%s\") does not follow this replica's dictionary of %" PRIu32
                        " entries: its history is not the leader's\n", db->dir, id, s, count);
    free(s);
    return rc;
}

int eng_series_ex_hook(eng *db, const char *name, int type, uint8_t flags, uint32_t *id, bool *created,
                       int (*pre_sync)(void *ctx, uint32_t id), void (*post_sync)(void *ctx, int rc), void *pre_ctx)
{
    if (created)
        *created = false;
    if (!type_valid(type) || !series_flags_valid(type, flags))
        return TSDB_ERR_INVALID;
    if (db->rp) { /* names are made by the leader's SERIES records */
        int rc = series_get_ex(&db->series, name, false, type, flags, id);
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_READONLY
               : rc == 0 && (series_type(&db->series, *id) != type || series_flags(&db->series, *id) != flags)
                   ? TSDB_ERR_INVALID
                   : rc;
    }
    return dict_get_hook(db, &db->series, "append to the series dictionary", name, true, type, flags, id, created,
                         pre_sync, post_sync, pre_ctx);
}

int eng_series_ex(eng *db, const char *name, int type, uint8_t flags, uint32_t *id)
{
    return eng_series_ex_hook(db, name, type, flags, id, NULL, NULL, NULL, NULL);
}

int eng_series(eng *db, const char *name, int type, uint32_t *id) { return eng_series_ex(db, name, type, 0, id); }
int eng_series_lookup(eng *db, const char *name, uint32_t *id) { return series_get(&db->series, name, false, 0, id); }
uint32_t eng_series_count(eng *db) { return atomic_load(&db->series.count); }
const char *eng_series_name(eng *db, uint32_t id) { return series_name(&db->series, id); }
int eng_series_type(eng *db, uint32_t id) { return series_type(&db->series, id); }
int eng_series_flags(eng *db, uint32_t id) { return series_flags(&db->series, id); }

/* State codes are dictionary ids + 1: code 0 is null. */
int eng_state(eng *db, const char *name, bool create, uint32_t *code)
{
    uint32_t id;
    bool refuse = create && db->rp; /* a replica's names come from STATE records */
    int rc = dict_get(db, &db->states, "append to the state dictionary", name, create && !db->rp, 0, 0, &id);
    if (refuse && rc == TSDB_ERR_NOTFOUND)
        return TSDB_ERR_READONLY;
    if (rc == TSDB_ERR_NOTFOUND && db->opt.read_only) {
        series_reload(&db->states, db->dirfd); /* the writer may have made it a moment ago */
        rc = series_get(&db->states, name, false, 0, &id);
    }
    if (rc == 0)
        *code = id + 1;
    return rc;
}

const char *eng_state_name(eng *db, uint32_t code)
{
    if (code == 0)
        return NULL;
    const char *name = series_name(&db->states, code - 1);
    if (!name && db->opt.read_only) {
        series_reload(&db->states, db->dirfd);
        name = series_name(&db->states, code - 1);
    }
    return name;
}

/* ---------------------------------------------------------------- writes */

/* Small batches go through the WAL into the memtable; large ones become
 * parts directly. A non-empty memtable is flushed first, so its rows get
 * older block numbers than the new part and "last write wins" holds. */
static int write_rows_inner(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v,
                            size_t n, int ucls, uint64_t gen, uint32_t write_flags)
{
    bool do_quant = !(write_flags & TSDB_WRITE_EXACT);
    bool has_idemp = cur_write_idemp && cur_write_idemp->seq && db->sess;
    bool col_fits = !has_idemp || !db->wal_enabled ||
                    (n < atomic_load_explicit(&wal_rec_max_rows, memory_order_relaxed) &&
                     (uint64_t)n * ((series ? 4u : 0u) + 8u + type_width(type)) <= WAL_COL_MAX_UNCOMP);
    bool small = n < db->opt.wal_max_batch_rows && (!eng_jr(db) || n < atomic_load(&jr_rec_max_rows)) && col_fits;
    /* Small writes check the summary horizon atomically under buf_lock inside mem_insert_ex (zero double-check).
     * Large writes fast-reject here before flushing/fencing, then re-check under lw_fence below. */
    if (!small) {
        int sum_rc = summary_check_write(db, series, cs, ts, n);
        if (sum_rc)
            return sum_rc;
    }
    /* For a large insert with fresh undecided series (ucls == -2), cls_classify_insert decides their real class
     * below before any rows are written; check the cap after classification so a new slow series is not falsely
     * refused against a capped class 0 partition. */
    if (small || ucls != -2) {
        int cap_rc = eng_check_part_cap(db, series, cs, ts, n, ucls, gen);
        if (cap_rc)
            return cap_rc;
    }
    if (small) {
        /* a small batch: one pass that vectorizes costs nothing beside its WAL record (large ones check it in
           the passes the sort makes anyway, insert.c) */
        bool unreachable = false;
        for (size_t i = 0; i < n; i++)
            unreachable |= ts[i] == TS_UNREACHABLE;
        if (unreachable)
            return TSDB_ERR_INVALID;
        return mem_insert_ex(db, series, cs, ts, v, type_width(type), n, type, write_flags);
    }
    if (eng_jr(db) && ucls != -2 && !db->test_precommit && !db->test_midplace)
        return insert_rows_leader_parallel_ex(db, type, series, cs, ts, v, n, ucls, gen, do_quant);
    /* small writes to these keys wait from here until the parts are published (lw_fence) */
    lw_fence f;
    int rc;
    if ((rc = lw_fence_rows(&f, series, cs, ts, n)) != 0)
        return rc;
    feed_commit fc;
    bool fw = feed_write_begin(db, &fc, MK_OP_INSERT, 0, 0, 0); /* above every lock the write takes */
    rc = lw_enter(db, &f) ? leader_unappended(mt_flush(db)) : 0; /* nothing of this insert is appended yet */
    if (rc == 0)
        rc = summary_check_write(db, series, cs, ts, n); /* re-check under lw_fence (summary_select_locked skips while lw_head != NULL) */
    if (rc == 0 && ucls == -2) { /* fresh series: their class comes from these rows */
        rc = cls_classify_insert(db, series, cs, ts, n);
        ucls = -1;
        if (rc == 0)
            rc = eng_check_part_cap(db, series, cs, ts, n, -1, 0);
    }
    if (rc)
        lw_leave(db, &f);
    else
        rc = insert_rows_ex(db, type, series, cs, ts, v, n, 0, NULL, true, ucls, &gen, &f, do_quant);
    feed_write_end(db, fw);
    return rc;
}

static int write_rows(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v,
                      size_t n, int ucls, uint64_t gen, uint32_t write_flags)
{
    int rc = eng_check(db);
    if (rc || n == 0)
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
    rc = write_rows_inner(db, type, series, cs, ts, v, n, ucls, gen, write_flags);
    /* before the session is let go of: the same write sent again waits there, and is not answered ahead of this one */
    rc = leader_answer(db, rc);
    if (idemp) {
        if (rc == 0)
            sess_tab_record(db->sess, idemp->session, idemp->seq);
        sess_tab_unlock_session(db->sess, &sg);
    }
    return rc;
}

int eng_insert_ex(eng *db, int type, const uint32_t *series, const int64_t *ts, const void *values, size_t n,
                  uint32_t write_flags)
{
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if ((write_flags & ~(uint32_t)TSDB_WRITE_EXACT) != 0)
        return TSDB_ERR_INVALID;
    if (n && (!series || !ts || !values))
        return TSDB_ERR_INVALID;
    int ucls = -1;
    uint64_t gen = cls_gen_now(db); /* before any class is looked up */
    if (n && !series_check(&db->series, series, 0, n, type, atomic_load_explicit(&db->cls_tab, memory_order_acquire),
                           &ucls))
        return TSDB_ERR_INVALID;
    return write_rows(db, type, series, 0, ts, values, n, ucls, gen, write_flags);
}

int eng_insert(eng *db, int type, const uint32_t *series, const int64_t *ts, const void *values, size_t n)
{
    return eng_insert_ex(db, type, series, ts, values, n, 0);
}

int eng_insert_series_ex(eng *db, int type, uint32_t series, const int64_t *ts, const void *values, size_t n,
                         uint32_t write_flags)
{
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if ((write_flags & ~(uint32_t)TSDB_WRITE_EXACT) != 0)
        return TSDB_ERR_INVALID;
    int ucls = -1;
    uint64_t gen = cls_gen_now(db);
    if (!series_check(&db->series, NULL, series, 0, type, atomic_load_explicit(&db->cls_tab, memory_order_acquire),
                      &ucls) ||
        (n && (!ts || !values)))
        return TSDB_ERR_INVALID;
    return write_rows(db, type, NULL, series, ts, values, n, ucls, gen, write_flags);
}

int eng_insert_series(eng *db, int type, uint32_t series, const int64_t *ts, const void *values, size_t n)
{
    return eng_insert_series_ex(db, type, series, ts, values, n, 0);
}

int eng_commit(eng *db)
{
    if (db->opt.read_only)
        return 0;
    pthread_mutex_lock(&db->buf_lock);
    uint64_t target = atomic_load_explicit(&db->wal_appended, memory_order_relaxed);
    int rc = db->bg_error;
    db->bg_error = 0;
    pthread_mutex_unlock(&db->buf_lock);
    if (rc == 0)
        rc = eng_check(db); /* even with nothing pending: the caller learns of the failure */
    return rc ? rc : wal_commit(db, target);
}

int eng_flush(eng *db)
{
    if (db->opt.read_only)
        return 0;
    int rc = eng_commit(db);
    int rc2 = leader_unappended(mt_flush(db)); /* a flush is a request of its own: refused, not indeterminate */
    return rc ? rc : rc2;
}

/* ----------------------------------------------------------- maintenance */

void (*eng_test_drop_hook)(eng *db, int at); /* 0: the merges waited for, flush_lock not taken; 1: marker to retire */

static void drop_settle_locked(eng *db, int64_t ts);

int eng_drop_before(eng *db, int64_t ts)
{
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    /* memtable rows become parts first, so they are dropped with them. A replicated leader's jr_intent does it: its
     * marker is the first record of the segment after the flush, and rows written since are not flushed here (a
     * replica has them in its active memtable too, and keeps them) */
    /* On a leader the drop is ordered with the large writes (jr_serial, above flush_lock): one that has appended its
     * COMMIT and waits for its commit point publishes its parts first, or this DROP's marker would come after the
     * COMMIT in every replica's log while the leader retired the partition before the publish (a replica would drop
     * the rows the leader keeps) */
    const bool serial = eng_jr(db) && eng_test_mutant != MUT_REPLICA_NO_DROP_SERIAL;
    if (serial)
        jr_serial_lock(db);
    /* A leader holds flush_lock from its marker's flush (leader_drop, mt_flush_held) to the retire: rows written after
     * the marker stay in the memtable meanwhile. A flush between the two would put them into parts the retire then
     * takes away on the leader, while every replica keeps them in its active memtable (the marker begins its
     * segment): the leader would lose acknowledged rows. Lock order: jr_serial > flush_lock. */
    /* With the change feed on it is the same with a DROP marker of its own (feedlog.c): it is in the log, durable, before
     * anything is retired, and an open that finds it does the drop again. */
    bool feed = false, frw = !eng_jr(db);
    if (frw) {
        feed_rdlock(db);
        if (atomic_load(&db->feed_on)) { /* the large writes out as well: their parts and markers fall on one side */
            feed_rwunlock(db);
            feed_wrlock(db);
            feed = atomic_load(&db->feed_on);
        }
    }
    const bool held = feed || (eng_jr(db) && eng_test_mutant != MUT_LEADER_DROP_UNHELD);
    if (held) {
        /* The merges of the partitions it drops are waited for (seconds for a big one) before flush_lock, so the
         * leader's flushes do not wait for them too (r3g REVIEW F4); the intent stays set, so no new one starts, and
         * drop_retire looks again */
        pthread_mutex_lock(&db->lock);
        drop_settle_locked(db, ts);
        pthread_mutex_unlock(&db->lock);
        if (eng_test_drop_hook)
            eng_test_drop_hook(db, 0);
        pthread_mutex_lock(&db->flush_lock);
    }
    int rc = jr_intent(db, JR_DROP, &ts);
    if (rc == 0 && feed)
        rc = feed_drop_marker(db, ts); /* flushes too */
    else if (rc == 0 && !eng_jr(db))
        rc = eng_flush(db);
    const bool marked = rc == 0;
    if (rc == 0 && eng_test_drop_hook)
        eng_test_drop_hook(db, 1);
    if (rc == 0)
        rc = drop_retire(db, ts);
    else if (held) {
        pthread_mutex_lock(&db->lock);
        db->drop_pending = false; /* drop_retire did not run: it clears the intent on its every other way out */
        db->drop_settled = false;
        pthread_cond_broadcast(&db->merged_cv);
        pthread_mutex_unlock(&db->lock);
    }
    if (held)
        pthread_mutex_unlock(&db->flush_lock);
    if (feed && marked && rc != 0) /* the marker is durable: the parts go at the next open, whatever stopped this */
        eng_fail(db, "a drop after its marker in the change feed", EIO);
    if (frw)
        feed_rwunlock(db);
    if (rc == 0 && eng_jr(db))
        rc = leader_rs_drop(db, ts); /* RSTATE says the DROP is done (replica.c) */
    /* On a leader the marker is committed: the replicas drop these partitions. A leader that kept them (no memory for
     * the list of them) went on serving what the replicas had dropped, and its answers changed at the next failover */
    if (marked)
        rc = leader_marked(db, rc, "a drop after its committed marker");
    if (serial)
        jr_serial_unlock(db);
    return leader_answer(db, rc);
}

/* The part of tsdb_drop_before after the flush: retires every partition that ends at or before ts. A replica runs
 * it when it applies the DROP marker (replica.c), after it has flushed its sealed memtables. */
/* db->lock held: publishes the drop's intent (no merge or re-encode of a partition ending at or before ts is selected
 * while it is set) and waits until the merges and R10 re-encodes of those partitions already in flight have listed
 * their outputs. R7: never for a 1-to-1 settle (p->settling without p->reencoding) of a single server's tier. Its
 * encode can take minutes on a slow store and is nobody's acknowledgement: the drop retires the settling part like
 * any other, and the single-server swap (r7-swap items 2-4) lists nothing: it checks under db->lock, in the hold of
 * its renames, that every input is still listed and not dropped, and its recovery rolls back an intent whose sources
 * are retired or gone (the intent is durable before that check, and a drop takes no publish_lock: the window that
 * makes drops wait for merges). R10 re-encode (p->reencoding) replaces multiple parts with a new-stem output, so like
 * a merge it must finish before drop_intent_prepare runs unlocked. A cluster settle is different
 * (design-cluster-data.md 2.3): there the drop waits at the settle gate for steps 3-6. */
static void drop_settle_locked(eng *db, int64_t ts)
{
    db->drop_pending = true;
    db->drop_pending_end = ts;
    for (bool busy = true; busy && !eng_check(db);) {
        busy = false;
        for (size_t i = 0; i < db->nparts && !busy; i++) {
            int64_t lo, end;
            partition_range(db, db->parts[i]->partition, &lo, &end);
            busy = end <= ts && (db->parts[i]->merging || db->parts[i]->reencoding ||
                                 (ecskip_mutant == ECSKIP_MUT_DROPWAITSETTLE && db->parts[i]->settling));
        }
        if (busy)
            pthread_cond_wait(&db->merged_cv, &db->lock);
    }
}

/* Collects the listed parts whose partition ends at or before ts (in list order: partition + block order).
 * Caller holds db->lock. Returns 0 on success (*out = NULL when *nout == 0), or TSDB_ERR_NOMEM. */
static int drop_collect_locked(eng *db, int64_t ts, part ***out, size_t *nout)
{
    size_t n = 0;
    for (size_t i = 0; i < db->nparts; i++) {
        int64_t lo, end;
        partition_range(db, db->parts[i]->partition, &lo, &end);
        n += end <= ts;
    }
    *nout = n;
    if (n == 0) {
        *out = NULL;
        return 0;
    }
    part **ps = eng_test_fails(db, TF_DROP_RETIRE) ? NULL : malloc(n * sizeof *ps);
    if (!ps)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0, j = 0; i < db->nparts; i++) {
        int64_t lo, end;
        partition_range(db, db->parts[i]->partition, &lo, &end);
        if (end <= ts)
            ps[j++] = db->parts[i];
    }
    *out = ps;
    return 0;
}

static int drop_copy_names(part *const *ps, size_t n, char (**out)[96], size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (!drop_needs_intent(n))
        return 0;
    char (*names)[96] = malloc(n * sizeof *names);
    if (!names)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < n; i++)
        snprintf(names[i], sizeof names[i], "%s", ps[i]->name);
    *out = names;
    *nout = n;
    return 0;
}

static bool drop_names_match(part *const *ps, size_t n, char (*const names)[96], size_t nnames)
{
    if (n != nnames)
        return false;
    for (size_t i = 0; i < n; i++)
        if (strcmp(ps[i]->name, names[i]) != 0)
            return false;
    return true;
}

int drop_retire(eng *db, int64_t ts)
{
    int rc = 0;
    size_t done = 0;
    char intent[64] = "";
    char (*inames)[96] = NULL;
    size_t in = 0;
    bool unlinked_stale = false;
    const bool fail_stop = drop_marker_logged(db);

    pthread_mutex_lock(&db->lock);
    /* A merge or re-encode of a partition being dropped names its output (durably) before it takes db->lock to list
     * it. Dropped meanwhile, its sources are gone and the output is the only part with their rows: a crash after the
     * acknowledgement would list it alone. So wait until the merge/re-encode has listed it (the loop below retires it
     * with the rest, by rename, before the fsync) and look again: the wait released db->lock. The intent is published
     * first, so that no further merge or re-encode of those partitions is selected meanwhile (select_merge_locked,
     * ttl_select_locked, eng_optimize, eng_reencode): the wait ends with those already in flight. Drops are serialized
     * by drop_lock (tsdb_drop_before), so there is one intent at a time; it is cleared on every way out below. */
    drop_settle_locked(db, ts);
    /* Once merges and re-encodes in partitions <= ts have settled, block new standalone publishers touching partitions
     * <= ts (db_pub_begin) and drain any already-active standalone publisher touching <= ts before collecting the
     * target part set and writing the unlocked drop intent. */
    db->drop_settled = true;
    while (!eng_jr(db) && !db->rp && db->pub_active && db->pub_min_end <= ts && !eng_check(db))
        pthread_cond_wait(&db->merged_cv, &db->lock);
    if (eng_check(db)) {
        rc = TSDB_ERR_IO;
        goto fail_locked;
    }
    part **ps = NULL;
    size_t n = 0;
    rc = drop_collect_locked(db, ts, &ps, &n);
    if (rc == 0)
        rc = drop_copy_names(ps, n, &inames, &in);
    free(ps);
    if (rc != 0)
        goto fail_locked;
    pthread_mutex_unlock(&db->lock);

    /* The retiring and the latest table's drop floor are one section (latest_rw > db->lock, design-latest.md 3.6),
     * entered after the wait and after the drop intent's write, fdatasync and pre-rename directory fsync: those two
     * syncs run without holding latest_rw or db->lock so NFS round trips do not stall snapshots, latest lookups, or
     * writes to newer partitions. Once latest_rw and db->lock are acquired we check that the target part set (in list
     * order, i.e. block order within a partition) is unchanged; if a concurrent R7 1-to-1 settle swap changed it, we
     * unlink the unused intent and retry (falling back to the locked write after 8 retries to prevent starvation).
     * R7: an .ec part goes the same way (db_retire_locked renames it retired_<name>.ec, its object goes with it,
     * r7-gc), and so does a settling one: a single server's swap sees `dropped` under db->lock and lists nothing
     * (drop_settle_locked). */
    for (int tries = 0;; tries++) {
        if (in > 0 && intent[0] == '\0') {
            rc = drop_intent_prepare(db, inames, in, intent, fail_stop);
            if (rc != 0)
                goto fail_unlocked;
            unlinked_stale = false;
        }

        lt_sec lsec;
        lt_begin(db, &lsec);
        pthread_mutex_lock(&db->lock);
        if (eng_check(db)) {
            rc = TSDB_ERR_IO;
            pthread_mutex_unlock(&db->lock);
            lt_end(db, &lsec);
            goto fail_unlocked;
        }
        ps = NULL;
        n = 0;
        rc = drop_collect_locked(db, ts, &ps, &n);
        if (rc != 0) {
            pthread_mutex_unlock(&db->lock);
            lt_end(db, &lsec);
            goto fail_unlocked;
        }

        bool match = intent[0] ? drop_names_match(ps, n, inames, in) : !drop_needs_intent(n);
        if (!match && tries < 8) {
            char (*next_names)[96] = NULL;
            size_t next_n = 0;
            rc = drop_copy_names(ps, n, &next_names, &next_n);
            free(ps);
            if (rc != 0) {
                pthread_mutex_unlock(&db->lock);
                lt_end(db, &lsec);
                goto fail_unlocked;
            }
            pthread_mutex_unlock(&db->lock);
            lt_end(db, &lsec);
            if (intent[0]) {
                drop_intent_done(db, intent);
                intent[0] = '\0';
                unlinked_stale = true;
            }
            free(inames);
            inames = next_names;
            in = next_n;
            continue;
        }

        if (!match) {
            if (intent[0]) {
                drop_intent_done(db, intent);
                intent[0] = '\0';
                unlinked_stale = true;
            }
            rc = drop_retire_parts_locked(db, ps, n, intent, &done, fail_stop);
            free(ps);
            if (rc != 0) {
                pthread_mutex_unlock(&db->lock);
                lt_end(db, &lsec);
                goto fail_unlocked;
            }
        } else {
            drop_retire_prepared_locked(db, ps, n, intent, &done);
            free(ps);
            rc = 0;
        }
        db->drop_pending = false;
        db->drop_settled = false;
        pthread_cond_broadcast(&db->merged_cv);
        jr_commit(db, JR_DROP, &ts);
        pthread_mutex_unlock(&db->lock);
        if (done)
            lt_drop_floor(db, ts);
        lt_end(db, &lsec);
        free(inames);
        break;
    }

    if ((rc = eng_sync_dir(db, "fsync of the directory after retiring dropped parts")) != 0)
        return rc; /* failed since the flush, here or elsewhere: the intent stays, the open finishes the drop */
    drop_intent_done(db, intent);
    return manifest_publish_done(db);

fail_unlocked:
    /* Remove any durable stale drop intent and sync the directory BEFORE clearing drop_pending/drop_settled, so no
     * merge, re-encode, or standalone publisher can mutate these partitions while an unsynced unlink could be undone
     * by a power cut. */
    if (!eng_check(db)) {
        if (intent[0]) {
            drop_intent_done(db, intent);
            intent[0] = '\0';
            unlinked_stale = true;
        }
        if (unlinked_stale)
            (void)eng_sync_dir(db, "fsync of the directory after discarding a stale drop intent");
    }
    pthread_mutex_lock(&db->lock);
fail_locked:
    db->drop_pending = false;
    db->drop_settled = false;
    pthread_cond_broadcast(&db->merged_cv);
    jr_commit(db, JR_DROP, &ts);
    pthread_mutex_unlock(&db->lock);
    free(inames);
    return rc;
}

int drop_redo(eng *db, uint64_t seq, uint64_t block, int64_t ts)
{
    lt_sec lsec;
    size_t n = 0, k = 0, done = 0;
    char intent[64] = "";
    lt_begin(db, &lsec);
    pthread_mutex_lock(&db->lock);
    part **ps = NULL;
    int rc = drop_collect_locked(db, ts, &ps, &n);
    for (size_t i = 0; i < n; i++) {
        /* Written before the drop: by a flush of an earlier segment (the drop's own flush included), or by a direct
         * commit, whose blocks are below the marker's. A part with rows of the marker's segment or a later one, and a
         * commit after it, stay. Nothing older than the drop can sit in a merged part with something newer: until the
         * drop had retired everything it saw, flushes, large writes and merges of these partitions waited. */
        const part *p = ps[i];
        if ((p->wal_seq > 0 ? p->wal_seq < seq : p->min_block < block) || feedlog_test_mutant == FL_MUT_DROP_ALL)
            ps[k++] = ps[i];
    }
    if (rc == 0 && k)
        rc = drop_retire_parts_locked(db, ps, k, intent, &done, true);
    free(ps);
    pthread_mutex_unlock(&db->lock);
    if (done)
        lt_drop_floor(db, ts);
    lt_end(db, &lsec);
    if (rc || !k)
        return rc;
    if ((rc = eng_sync_dir(db, "fsync of the directory after retiring dropped parts")) != 0)
        return rc;
    drop_intent_done(db, intent);
    fprintf(stderr, "tsdb: %s: a drop that a crash cut short is finished from its marker: %zu parts retired\n", db->dir,
            done);
    return manifest_publish(db);
}

/* The numbers of tsdb_stats in one pass over the parts; the volume statistics ask for the granule
 * and merging counts in the same pass (granules and rows then come from one snapshot). */
static void stats_walk(eng *db, tsdb_stats *st, uint64_t *granules, uint64_t *merging, uint64_t *pinned)
{
    memset(st, 0, sizeof *st);
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        part *p = db->parts[i];
        if (pinned)
            *pinned += p->pinned;
        if (granules)
            *granules += p->ng;
        if (merging)
            *merging += p->merging || p->reencoding;
        part_count_fault(db, p); /* a fault that nothing with the engine at hand has counted yet (busguard.h) */
        st->parts++;
        st->rows += p->rows;
        st->bytes += p->ec ? eccache_part_bytes(p) : p->map_len; /* R7: what an .ec part counts as its file */
        if (i == 0 || db->parts[i - 1]->partition != p->partition)
            st->partitions++;
    }
    for (size_t i = 0; i < db->nflushing; i++)
        st->memtable_rows += db->flushing[i]->rows;
    pthread_mutex_lock(&db->buf_lock);
    if (db->active)
        st->memtable_rows += db->active->rows;
    for (size_t i = 0; i < db->ntails; i++)
        st->memtable_rows += db->tails[i].m->rows;
    pthread_mutex_unlock(&db->buf_lock);
    pthread_mutex_unlock(&db->lock);
    st->merges = atomic_load(&db->st_merges);
    st->merged_rows = atomic_load(&db->st_merged_rows);
    st->passthrough_granules = atomic_load(&db->st_passthrough);
    st->broken_parts = atomic_load(&db->st_broken_parts);
    st->follow_errors = atomic_load(&db->st_follow_errors);
}

int eng_get_stats(eng *db, tsdb_stats *st)
{
    stats_walk(db, st, NULL, NULL, NULL);
    return 0;
}

int eng_get_volume_stats(eng *db, tsdb_volume_stats *vs)
{
    memset(vs, 0, sizeof *vs);
    tsdb_stats st;
    stats_walk(db, &st, &vs->granules, &vs->merging_parts, &vs->pinned_bytes);
    vs->parts = st.parts;
    vs->partitions = st.partitions;
    vs->rows = st.rows;
    vs->bytes = st.bytes;
    vs->memtable_rows = st.memtable_rows;
    vs->merges = st.merges;
    vs->merged_rows = st.merged_rows;
    vs->broken_parts = st.broken_parts;
    vs->follow_errors = st.follow_errors;
    vs->wal_bytes = atomic_load_explicit(&db->st_wal_bytes, memory_order_relaxed);
    vs->wal_syncs = atomic_load_explicit(&db->st_wal_syncs, memory_order_relaxed);
    vs->failed = atomic_load(&db->failed) ? 1 : 0;
    stats_fill(db, vs);
    if (db->opt.follow) {
        int64_t lag = eng_mono_ms() - atomic_load(&db->follow_ok_ms);
        vs->follow_refresh_age_ms = lag > 0 ? lag : 0;
    }
    return 0;
}

int eng_foreach_part(eng *db, void (*fn)(void *ctx, const tsdb_part_info *info), void *ctx)
{
    size_t n;
    part **ps = db_snapshot(db, INT64_MIN, INT64_MAX, &n);
    if (!ps)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < n; i++) {
        part *p = ps[i];
        tsdb_part_info info = {.name = p->name, .partition = p->partition, .min_ts = p->min_ts, .max_ts = p->max_ts,
                               .rows = p->rows, .bytes = p->ec ? eccache_part_bytes(p) : p->map_len, /* R7 */
                               .granules = p->ng, .level = p->level,
                               .created_s = p->created, .written_s = p->written,
                               .cls = partition_class(db, p->partition)};
        partition_range(db, p->partition, &info.start_ms, &info.end_ms);
        info.partition = floor_div(p->partition, db->cls_kmul); /* the base partition it starts in, as before */
        fn(ctx, &info);
    }
    db_release(ps, n);
    return 0;
}

#ifdef TSDB_TEST_HOOKS
static atomic_int g_disk_fill_no_release;
static atomic_int g_disk_fill_merge_on;
#endif

void eng_set_disk_fill_mutants(int no_release, int merge_on)
{
#ifdef TSDB_TEST_HOOKS
    atomic_store_explicit(&g_disk_fill_no_release, no_release ? 1 : 0, memory_order_release);
    atomic_store_explicit(&g_disk_fill_merge_on, merge_on ? 1 : 0, memory_order_release);
#else
    (void)no_release;
    (void)merge_on;
#endif
}

bool eng_disk_fill_no_release(void)
{
#ifdef TSDB_TEST_HOOKS
    return atomic_load_explicit(&g_disk_fill_no_release, memory_order_acquire) != 0;
#else
    return false;
#endif
}

bool eng_disk_fill_merge_on(void)
{
#ifdef TSDB_TEST_HOOKS
    return atomic_load_explicit(&g_disk_fill_merge_on, memory_order_acquire) != 0;
#else
    return false;
#endif
}

void eng_set_disk_full(eng *db, bool full)
{
    if (!db)
        return;
    bool prev = atomic_exchange_explicit(&db->disk_full, full, memory_order_acq_rel);
    if (full && !prev) {
        /* E53: wake the flush thread so already-matched retired settle parts are purged immediately
         * on the engine's own joined thread (never doing blocking unlink/fsync I/O on the detachable sampler). */
        pthread_mutex_lock(&db->buf_lock);
        pthread_cond_signal(&db->flush_cv);
        pthread_mutex_unlock(&db->buf_lock);
    } else if (!full && prev) {
        /* Lift merge hold promptly when disk drops below the hysteresis clear mark. */
        pthread_mutex_lock(&db->lock);
        pthread_cond_broadcast(&db->merge_cv);
        pthread_mutex_unlock(&db->lock);
    }
}

bool eng_disk_full(const eng *db)
{
    return db && atomic_load_explicit(&db->disk_full, memory_order_acquire);
}

uint64_t eng_early_releases(const eng *db)
{
    return db ? atomic_load_explicit(&db->st_early_releases, memory_order_relaxed) : 0;
}

uint64_t eng_merges_held(const eng *db)
{
    return db ? atomic_load_explicit(&db->st_merges_held, memory_order_relaxed) : 0;
}
