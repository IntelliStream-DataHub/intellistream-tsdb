/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The settle: a part becomes an object (R7, r7-settle; design-cluster-data.md E5-E7, E26, §2.3 steps 1-2 and 6).
 *
 * eng_settle pins its parts (`settling`, under db->lock: no merge, rewrite or TTL selection takes them from then on;
 * a drop still may, and the swap's check under db->lock sees it), then encodes each part's file unchanged (E7) into
 * an object of the tier's chunk store, in ONE pass over the map (E26, chunk_be_put_stream): every stripe is copied out
 * of the map once, and the copy is what is checked and what is encoded. Two reads of a mapping can see two different
 * pages (a misdirected write, a torn page that the page cache drops and reads again), so a check that read the map and
 * an encode that read it again could pass damage into an object that then carries a fresh, valid set of sums. In fill:
 *
 *  - every granule whose bytes end in the stripe is checked against the crc of the index (a granule that straddles
 *    two stripes is assembled from both copies first);
 *  - the header, index, tombstones and footer were copied out and hashed before the encode (their hash must be the
 *    one the part's open checked, p->index_hash, and the footer's own): the stripes that hold them must hand over
 *    the same bytes (a byte compare against that early copy), so the hash checked is the hash of what is encoded;
 *  - the rows are judged against CLASSES as the open's cls_check_parts would (src/classes.c check_granule): from the
 *    granule bounds, and where a granule spans a switch of its series, from its timestamps, decoded from the copy.
 *    An .ec part's granules are never decoded at open: the record's class_check (EC_CLS_PASSED) stands for this.
 *    A switch after the check cannot contradict the part: a switch's T lies past every row of its series in parts;
 *  - the object's xxh64 is folded stripe by stripe (a running hash: the object is never in memory whole).
 * A mismatch aborts the put (no chunk is committed before the last stripe), marks the part damaged with
 * part_mark_payload's rules (in memory: out of merges and drops; a restart reads it again) and logs.
 *
 * Then: the geometry of E7 (chunk_geom_derive: cell = clamp(L / 8k, 64 KiB, 1 MiB) in 4 KiB, k' = min(k, cells), m from
 * the tier), a random oid, epoch 1 (D4), the record (settle_ms from eng_now_ms, class_check PASSED), ec_index_write's
 * tmp_*.ec, part_open_ec of it, and one ec_swap_commit for all the parts. Crash points of TSDB_SETTLE_CRASH_AT:
 * after-put (the chunks are durable) and after-ec-tmp (the tmp_*.ec too), read by r7-swap's helper. A settle that does
 * not swap clears `settling` and hands its objects to r7-gc (ecgc_unlisted_object): the open's sweep (D6) is the
 * backstop for a crash in between.
 *
 * The thread (D11): one per tier, nice 19, one settle at a time over the tier's engines (registered by
 * ecsettle_eng_ready at the end of a writer's open, never a read-only engine, a follower, a cluster or a replica
 * volume; a cluster ec volume registers too and settles only while its member leads it). On one server it never holds
 * jr_serial, flush_lock or cls_rw: a settle takes db->lock only to pin and to unpin, and the swap takes publish_lock >
 * latest_rw > db->lock like a publisher. On a cluster leader (R8, src/eccold.c) the settle puts its objects with no
 * lock held, then takes the gate (lw_enter: jr_serial, a fence over the key's days for every series) and holds it
 * across a flush of the memtable (flush_lock, cls_rw), the wait for the commit point, the MK_COLD marker and the
 * swap, as a large write holds it; writes into the key's days wait for it, others do not. Elsewhere inserts never wait for it (a settling part still
 * counts towards a partition's parts: src/db.c). eng_halt and eng_close stop it for their engine (ecsettle_eng_stop):
 * db->stop is set by then, which the next fill sees (STOPPED: the put leaves no chunk), and the stop waits for the
 * settle to unwind before the parts go.
 */
#define _GNU_SOURCE
#include "settle.h"
#include "busguard.h"
#include "chunk.h"
#include "chunk_priv.h"
#include "eccache.h"
#include "eccold.h"
#include "ecdigest.h"
#include "ecgc.h"
#include "ecpart.h"
#include "ecskip.h"
#include "ecswap.h"
#include "marker.h"
#include "coldops.h"
#include "tier.h"
#include "tierfill.h"

#include <errno.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/statvfs.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/resource.h>
#include <sys/syscall.h>
#endif

atomic_int settle_poll_ms = 1000;
atomic_bool settle_reencode_pause;
void (*_Atomic settle_fill_hook)(eng *db, const part *p, uint64_t stripe);
atomic_uint_fast64_t settle_done, settle_failed, settle_abandoned, settle_rounds;
atomic_uint_fast64_t reencode_done, reencode_failed, reencode_abandoned;
atomic_uint_fast64_t ecpolicy_fill_samples;
atomic_int settle_test_fail_at, settle_test_fail_skip;
atomic_int settle_test_fail_rc;

static atomic_uint settle_workers_opt = ECSETTLE_WORKERS_DEFAULT;

void ecsettle_set_workers(unsigned n)
{
    if (n == 0)
        n = ECSETTLE_WORKERS_DEFAULT;
    if (n > ECSETTLE_WORKERS_MAX)
        n = ECSETTLE_WORKERS_MAX;
    atomic_store_explicit(&settle_workers_opt, n, memory_order_relaxed);
}

unsigned ecsettle_workers(void)
{
    unsigned n = atomic_load_explicit(&settle_workers_opt, memory_order_relaxed);
    if (n == 0)
        return ECSETTLE_WORKERS_DEFAULT;
    return n > ECSETTLE_WORKERS_MAX ? ECSETTLE_WORKERS_MAX : n;
}

static __thread const char *settle_why;
static __thread bool settle_deg_waiting;
void settle_note_why(const char *why)
{
    settle_why = why;
}
void settle_note_waiting(bool w)
{
    settle_deg_waiting = w;
}
int settle_mutant;

static inline int settle_mut(void)
{
#ifdef TSDB_TEST_HOOKS
    return settle_mutant;
#else
    return 0;
#endif
}

int settle_mutant_parse(const char *name)
{
    static const char *const names[] = {"none", "ecrankdown", "settlenocheck", "settletwopass", "settlebusy",
                                        "coarsewhole", "gcskipput", "gcskipindex", "gcskipopen", "gcskipelse",
                                        "gcskipswap", "gcskipdiscard", "gccommitted", "gcdouble", "gcearly",
                                        "nullnosync",  "syncfailgo",  "nohaltstop",
                                        "reencodedroptomb", "reencoderankdown", "reencodemarkunavail",
                                        "afterignored", "highnotoldest", "settledegraded", "backoffhour",
                                        "putnogiveup", "reencodehour", "reencodenoforget"};
    if (strcmp(name, "droptomb") == 0)
        return SETTLE_MUT_DROPTOMB;
    for (int i = 0; i < (int)(sizeof names / sizeof *names); i++)
        if (strcmp(name, names[i]) == 0)
            return i;
    return -1;
}

#ifdef TSDB_TEST_HOOKS
static atomic_int ecpolicy_test_fill_pct = -1;
static pthread_once_t fill_env_once = PTHREAD_ONCE_INIT;
static void fill_env_init(void)
{
    const char *v = getenv("TSDB_TEST_FILL_PCT");
    if (!v || !*v)
        return;
    char *end = NULL;
    errno = 0;
    long n = strtol(v, &end, 10);
    if (errno == 0 && end != v && *end == '\0' && n >= 0 && n <= 100) {
        int cur = -1;
        atomic_compare_exchange_strong(&ecpolicy_test_fill_pct, &cur, (int)n);
    }
}
void ecpolicy_set_test_fill_pct(int pct)
{
    pthread_once(&fill_env_once, fill_env_init);
    atomic_store(&ecpolicy_test_fill_pct, pct < 0 ? -1 : pct > 100 ? 100 : pct);
}
static int fill_test_override(void)
{
    pthread_once(&fill_env_once, fill_env_init);
    return atomic_load(&ecpolicy_test_fill_pct);
}
#else
void ecpolicy_set_test_fill_pct(int pct) { (void)pct; }
static inline int fill_test_override(void) { return -1; }
#endif

#ifdef TSDB_TEST_HOOKS
static pthread_once_t mut_once = PTHREAD_ONCE_INIT;
static void mut_env(void)
{
    const char *v = getenv("TSDB_SETTLE_MUTANT");
    int m = v && *v ? settle_mutant_parse(v) : 0;
    if (m < 0) {
        fprintf(stderr, "tsdb: TSDB_SETTLE_MUTANT=%s names no mutant: exiting with status 2\n", v);
        _exit(2);
    }
    if (m > 0)
        settle_mutant = m;
}
static inline void mut_init(void) { pthread_once(&mut_once, mut_env); }
#else
static inline void mut_init(void) {}
#endif

/* ------------------------------------------------------------ a streaming xxh64 (the same digest as xxh64()) */

#define P1 11400714785074694791ULL
#define P2 14029467366897019727ULL
#define P3 1609587929392839161ULL
#define P4 9650029242287828579ULL
#define P5 2870177450012600261ULL

typedef struct xxs {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
} xxs;

static inline uint64_t rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
static inline uint64_t xround(uint64_t acc, uint64_t in) { return rotl64(acc + in * P2, 31) * P1; }
static inline uint64_t xmerge(uint64_t acc, uint64_t v) { return (acc ^ xround(0, v)) * P1 + P4; }
static inline uint64_t rd64le(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}
static inline uint32_t rd32le(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}

static void xxs_init(xxs *s)
{
    memset(s, 0, sizeof *s);
    s->v[0] = P1 + P2;
    s->v[1] = P2;
    s->v[2] = 0;
    s->v[3] = (uint64_t)0 - P1;
}

static void xxs_block(xxs *s, const uint8_t *p)
{
    for (int i = 0; i < 4; i++)
        s->v[i] = xround(s->v[i], rd64le(p + 8 * i));
}

static void xxs_update(xxs *s, const uint8_t *p, size_t n)
{
    s->total += n;
    if (s->nbuf) {
        size_t take = MIN(n, 32 - s->nbuf);
        memcpy(s->buf + s->nbuf, p, take);
        s->nbuf += take;
        p += take;
        n -= take;
        if (s->nbuf < 32)
            return;
        xxs_block(s, s->buf);
        s->nbuf = 0;
    }
    for (; n >= 32; p += 32, n -= 32)
        xxs_block(s, p);
    memcpy(s->buf, p, n);
    s->nbuf = n;
}

static uint64_t xxs_digest(const xxs *s)
{
    uint64_t h;
    if (s->total >= 32) {
        h = rotl64(s->v[0], 1) + rotl64(s->v[1], 7) + rotl64(s->v[2], 12) + rotl64(s->v[3], 18);
        for (int i = 0; i < 4; i++)
            h = xmerge(h, s->v[i]);
    } else {
        h = P5;
    }
    h += s->total;
    const uint8_t *p = s->buf, *end = s->buf + s->nbuf;
    for (; p + 8 <= end; p += 8)
        h = rotl64(h ^ xround(0, rd64le(p)), 27) * P1 + P4;
    if (p + 4 <= end) {
        h = rotl64(h ^ ((uint64_t)rd32le(p) * P1), 23) * P2 + P3;
        p += 4;
    }
    for (; p < end; p++)
        h = rotl64(h ^ (*p * P5), 11) * P1;
    h ^= h >> 33;
    h *= P2;
    h ^= h >> 29;
    h *= P3;
    h ^= h >> 32;
    return h;
}

uint64_t settle_xxh64_pieces(const uint8_t *buf, const size_t *lens, size_t n)
{
    xxs s;
    xxs_init(&s);
    for (size_t i = 0; i < n; i++) {
        xxs_update(&s, buf, lens[i]);
        buf += lens[i];
    }
    return xxs_digest(&s);
}

/* ------------------------------------------------------------ state */

struct settle_warg {
    struct ecsettle_tier *st;
    unsigned wid;
};

struct ecsettle_tier {
    tier *t;
    pthread_mutex_t mu; /* a leaf: never held across a settle */
    pthread_cond_t cv;
    pthread_cond_t drain_cv; /* signalled when se->active hits 0 while stopping or when tier_stop finishes joining;
                                only ecsettle_eng_stop and concurrent tier_stop wait on it */
    pthread_t th[ECSETTLE_WORKERS_MAX];
    struct settle_warg wargs[ECSETTLE_WORKERS_MAX];
    unsigned nworkers;
    bool stop;
    bool stopping; /* true while a tier_stop caller is joining workers; concurrent callers wait on drain_cv */
    eng **engs;
    size_t neng, cap;
    size_t next_rr; /* round-robin cursor across engs[] */
    uint32_t round_mask; /* protected by mu: bit wid set when worker wid finishes a full pass */
    atomic_uint_fast64_t settles_waiting; /* R15 D6: due settles deferred while < k'+m / not all stores UP */
};

enum {
    SETTLE_WAIT_NONE = 0,
    SETTLE_WAIT_STORES = 1,     /* fewer than k'+m (or not all) directory stores are UP */
    SETTLE_WAIT_HALTED = 2,     /* tier->halted latched until reopen */
    SETTLE_WAIT_UNWRITABLE = 3, /* cold backend ops->writable() returned false */
    SETTLE_WAIT_FULL = 4,       /* R15 D7: at least one store exceeds CHUNK_STORE_PUT_MAX_PCT (95%) */
};

struct ecsettle_eng {
    ecpolicy_state pol;
    eccold_deg_wait deg;  /* R9 (E10): degraded-settle wait tracking (protected by deg.mu) */
    unsigned active;      /* protected by tier->settle->mu: workers currently inside settle_engine(db) */
    union { atomic_bool stopping; uint64_t stopping_word_; }; /* ecsettle_eng_stop ran: a settle of this engine unwinds */
    union { int give_up; uint64_t give_up_word_; }; /* the same as the abandon flag of a put (__atomic builtins only) */
    atomic_uint_fast32_t fill_pct;        /* R15 D6: last sampled volume fs used % (0..100) */
    atomic_int_fast64_t fill_sample_ms;   /* R15 D6: eng_mono_ms() of last fstatvfs sample (0: none yet) */
    union { atomic_bool fill_sampled; uint64_t fill_sampled_word_; }; /* true once at least one sample stored fill_pct */
    atomic_uint_fast64_t settles_waiting; /* R15 D6: rounds with a due settle deferred (stores down or tier halted) */
    union { atomic_bool is_waiting; uint64_t is_waiting_word_; }; /* R15 D6: gauge flag, true while most recent round had a waiting settle */
    union { atomic_int wait_state; uint64_t wait_state_word_; };  /* SETTLE_WAIT_* (atomic_exchange: log once per transition) */
};

ecpolicy_state *ecpolicy_of(eng *db)
{
    return db->ecstate && db->ecstate->settle ? &db->ecstate->settle->pol : NULL;
}

eccold_deg_wait *ecsettle_deg_wait(eng *db)
{
    return db->ecstate && db->ecstate->settle ? &db->ecstate->settle->deg : NULL;
}

int ecpolicy_test_fill_override(void) { return fill_test_override(); }

bool ecpolicy_fill_due(const eng *db)
{
    if (!db || !db->ecstate || !db->ecstate->settle)
        return false;
    int64_t last = atomic_load_explicit(&db->ecstate->settle->fill_sample_ms, memory_order_relaxed);
    if (last == 0)
        return true;
    int64_t mono = eng_mono_ms();
    return mono < last || mono - last >= ECPOLICY_FILL_SAMPLE_MS;
}

void ecpolicy_record_fill(eng *db, uint32_t pct, bool real_sample)
{
    if (!db || !db->ecstate || !db->ecstate->settle)
        return;
    struct ecsettle_eng *se = db->ecstate->settle;
    if (pct > 100u)
        pct = 100u;
    atomic_store_explicit(&se->fill_pct, pct, memory_order_relaxed);
    atomic_store_explicit(&se->fill_sampled, true, memory_order_release);
    if (real_sample) {
        int64_t mono = eng_mono_ms();
        atomic_store_explicit(&se->fill_sample_ms, mono ? mono : 1, memory_order_relaxed);
    }
}

uint32_t ecpolicy_sample_fill(eng *db)
{
    if (!db || !db->ecstate || !db->ecstate->settle)
        return 0;
    struct ecsettle_eng *se = db->ecstate->settle;
    int ov = fill_test_override();
    if (ov >= 0) {
        uint32_t pct = (uint32_t)ov;
        atomic_store_explicit(&se->fill_pct, pct, memory_order_relaxed);
        atomic_store_explicit(&se->fill_sampled, true, memory_order_release);
        return pct;
    }
    int64_t mono = eng_mono_ms();
    int64_t last = atomic_load_explicit(&se->fill_sample_ms, memory_order_relaxed);
    if (last != 0 && mono >= last && mono - last < ECPOLICY_FILL_SAMPLE_MS)
        return atomic_load_explicit(&se->fill_pct, memory_order_relaxed);
    int64_t stamp = mono ? mono : 1;
    if (!atomic_compare_exchange_strong_explicit(&se->fill_sample_ms, &last, stamp, memory_order_acq_rel,
                                                 memory_order_relaxed))
        return atomic_load_explicit(&se->fill_pct, memory_order_relaxed);
    uint32_t pct = atomic_load_explicit(&se->fill_pct, memory_order_relaxed);
    struct statvfs sv;
    /* Use f_bavail (unprivileged available blocks, matching src/feedclean.c:223) so root-reserved blocks count as
     * unavailable to an unprivileged writer before ENOSPC. */
    if (db->dirfd >= 0 && fstatvfs(db->dirfd, &sv) == 0 && sv.f_blocks > 0) {
        uint64_t total = (uint64_t)sv.f_blocks;
        uint64_t avail = (uint64_t)sv.f_bavail < total ? (uint64_t)sv.f_bavail : total;
        uint64_t used = total - avail;
        pct = used > UINT64_MAX / 100u ? (uint32_t)(used / (total / 100u)) : (uint32_t)((used * 100u) / total);
        if (pct > 100u)
            pct = 100u;
        atomic_fetch_add_explicit(&ecpolicy_fill_samples, 1, memory_order_relaxed);
    }
    atomic_store_explicit(&se->fill_pct, pct, memory_order_relaxed);
    atomic_store_explicit(&se->fill_sampled, true, memory_order_release);
    return pct;
}

uint32_t ecpolicy_fill_pct(const eng *db)
{
    int ov = fill_test_override();
    if (ov >= 0)
        return (uint32_t)ov;
    if (!db || !db->ecstate || !db->ecstate->settle)
        return 0;
    return atomic_load_explicit(&db->ecstate->settle->fill_pct, memory_order_relaxed);
}

uint64_t eng_tier_settles_waiting(const eng *db)
{
    if (!db || !db->ecstate || !db->ecstate->settle)
        return 0;
    return atomic_load_explicit(&db->ecstate->settle->settles_waiting, memory_order_relaxed);
}

uint64_t ecsettle_tier_waiting(const struct tier *t)
{
    if (!t || !t->settle)
        return 0;
    return atomic_load_explicit(&t->settle->settles_waiting, memory_order_relaxed);
}

uint64_t ecsettle_tier_waiting_now(const struct tier *t)
{
    if (!t || !t->settle)
        return 0;
    struct ecsettle_tier *st = t->settle;
    uint64_t n = 0;
    pthread_mutex_lock(&st->mu);
    for (size_t i = 0; i < st->neng; i++)
        if (eng_tier_settle_is_waiting(st->engs[i]))
            n++;
    pthread_mutex_unlock(&st->mu);
    return n;
}

bool eng_tier_settle_is_waiting(const eng *db)
{
    if (!db || !db->ecstate || !db->ecstate->settle)
        return false;
    return atomic_load_explicit(&db->ecstate->settle->is_waiting, memory_order_relaxed);
}

/* Single-server directory tier store availability check (R15 D6, E55): requires every directory store (and at least
 * k + m) to be CHUNK_STORE_UP (neither DOWN_* nor REPLACING). Returns true for non-directory backends (cluster EC). */
static bool stores_ready_for_settle(const eng *db, int *up_out, int *total_out, int *need_out)
{
    if (up_out)
        *up_out = 0;
    if (total_out)
        *total_out = 0;
    if (need_out)
        *need_out = 0;
    if (!db || db->ec_cluster || !db->tier)
        return true;
    chunk_backend *be = tier_backend(db->tier);
    if (!be)
        return true;
    const tier_settings *cfg = tier_eng_settings(db);
    int n = chunk_be_nstores(be);
    int elig = 0, up = 0;
    for (int i = 0; i < n; i++) {
        if (chunk_be_store_excluded(be, i))
            continue;
        elig++;
        if (chunk_be_store_state(be, i) == CHUNK_STORE_UP)
            up++;
    }
    int km = cfg ? cfg->k + cfg->m : elig;
    int need = elig > km ? elig : km;
    if (up_out)
        *up_out = up;
    if (total_out)
        *total_out = elig;
    if (need_out)
        *need_out = need;
    return elig > 0 && up >= need;
}

static bool eng_stopping(eng *db)
{
    return atomic_load(&db->stop) || (db->ecstate && db->ecstate->settle && atomic_load(&db->ecstate->settle->stopping));
}

bool ecsettle_stopping(eng *db) { return eng_stopping(db); }

/* ------------------------------------------------------------ the one pass */

typedef struct gran {
    uint64_t off;
    uint32_t len, crc, idx;
    bool decode; /* spans a class switch of its series: judged by its rows */
} gran;

typedef struct sfill {
    eng *db;
    part *p;
    part *shadow;   /* ix: the index parsed from the early copy */
    uint8_t *early; /* [0, hl) the header, then [toff, map_len) the index, tombstones and footer */
    size_t hl;
    uint64_t toff, tlen;
    gran *g;
    uint32_t ng, gi;
    uint8_t *asmb; /* the granule being assembled, with BLK_SLACK zero bytes after the longest */
    codec_ctx *cc;
    int64_t *ts;
    int pc;
    xxs h;
    uint64_t hash;
    bool aborted; /* fill returned non-zero: the put committed nothing */
} sfill;

static int fail_part(sfill *f, int rc, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static int fail_part(sfill *f, int rc, const char *fmt, ...)
{
    char why[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(why, sizeof why, fmt, ap);
    va_end(ap);
    fprintf(stderr, "tsdb: %s: settle of part %s refused: %s\n", f->db->dir, f->p->name, why);
    if (rc == TSDB_ERR_CORRUPT)
        part_mark_payload(f->db, f->p, "settle");
    return rc;
}

/* the class check of check_granule (src/classes.c) on the decoded timestamps of granule x */
static int judge_rows(sfill *f, const gran *x)
{
    granule g;
    gx_load(f->shadow, x->idx, GW_LOC | GW_TIME, &g);
    uint32_t s = gx_series(f->shadow, x->idx);
    int rc = granule_decode(f->cc, f->p, &g, f->asmb, 0, f->ts, NULL, f->p->grows, false);
    if (rc)
        return rc == TSDB_ERR_NOMEM ? rc : fail_part(f, TSDB_ERR_CORRUPT, "a granule of series %u does not decode", s);
    bool strict = eng_series_mode(f->db, s) != TS_MODE_DUP;
    int64_t flo, fhi = INT64_MIN;
    for (uint32_t r = 0; r < g.count; r++) {
        int64_t t = f->ts[r];
        if (t < g.ts_min || t > g.ts_max || (r && (strict ? t <= f->ts[r - 1] : t < f->ts[r - 1])))
            return fail_part(f, TSDB_ERR_CORRUPT, "series %u: a row outside its granule's bounds or out of order",
                             s);
        if (t < fhi || fhi == INT64_MAX)
            continue;
        if (cls_at(f->db, s, t, &flo, &fhi) != f->pc)
            return fail_part(f, TSDB_ERR_CORRUPT,
                             "series %u: a row at %" PRId64 " in a partition of another class than CLASSES gives it",
                             s, t);
    }
    return 0;
}

/* checks the stripe bytes b = object [off, off + len) */
static int check_stripe(sfill *f, const uint8_t *b, uint64_t off, size_t len)
{
    uint64_t end = off + len;
    if (off < f->hl && memcmp(b, f->early + off, MIN(end, f->hl) - off) != 0)
        return fail_part(f, TSDB_ERR_CORRUPT, "its header changed since it was checked");
    if (end > f->toff) {
        uint64_t a = MAX(off, f->toff);
        if (memcmp(b + (a - off), f->early + f->hl + (a - f->toff), end - a) != 0)
            return fail_part(f, TSDB_ERR_CORRUPT, "its index, tombstones or footer changed since they were checked");
    }
    for (; f->gi < f->ng && f->g[f->gi].off < end; f->gi++) {
        gran *x = &f->g[f->gi];
        uint64_t ge = x->off + x->len;
        const uint8_t *gbuf;
        if (x->off >= off && ge <= end) {
            /* fast path: granule lies wholly inside the current stripe buffer b; hash directly without memcpy */
            gbuf = b + (x->off - off);
        } else {
            uint64_t a = MAX(off, x->off), z = MIN(end, ge);
            memcpy(f->asmb + (a - x->off), b + (a - off), (size_t)(z - a));
            if (ge > end)
                break; /* the rest comes with the next stripe */
            gbuf = f->asmb;
        }
        if ((uint32_t)xxh64(gbuf, x->len, 0) != x->crc)
            return fail_part(f, TSDB_ERR_CORRUPT, "granule %u at %" PRIu64 " does not match its checksum", x->idx,
                             x->off);
        if (x->decode) {
            /* judge_rows decodes from f->asmb, which always carries BLK_SLACK trailing readable bytes */
            if (gbuf != f->asmb)
                memcpy(f->asmb, gbuf, x->len);
            int rc = judge_rows(f, x);
            if (rc != 0)
                return rc;
        }
    }
    return 0;
}

static int settle_fill(void *ctx, uint64_t s, uint64_t off, uint8_t *buf, size_t len)
{
    sfill *f = ctx;
    if (eng_stopping(f->db)) {
        f->aborted = true;
        return TSDB_ERR_STOPPED;
    }
    void (*hook)(eng *, const part *, uint64_t) = atomic_load(&settle_fill_hook);
    int rc = 0;
    if (settle_mutant == SETTLE_MUT_TWOPASS) { /* the bug: the check and the encode read the map apart */
        rc = check_stripe(f, f->p->map + off, off, len);
        if (hook)
            hook(f->db, f->p, s);
        memcpy(buf, f->p->map + off, len);
    } else if ((rc = bg_copy(f->p, "settle", buf, f->p->map + off, len)) != 0) {
        /* the mapping failed (busguard.h): the settle fails like a failed read, the part is marked damaged and stays */
    } else {
        if (hook)
            hook(f->db, f->p, s);
        if (settle_mutant != SETTLE_MUT_NOCHECK)
            rc = check_stripe(f, buf, off, len);
    }
    if (rc == 0 && off + len == f->p->map_len && f->gi < f->ng && settle_mutant != SETTLE_MUT_NOCHECK)
        rc = fail_part(f, TSDB_ERR_CORRUPT, "granule %u lies past the object", f->g[f->gi].idx);
    if (rc) {
        f->aborted = true;
        return rc;
    }
    xxs_update(&f->h, buf, len);
    if (off + len == f->p->map_len)
        f->hash = xxs_digest(&f->h);
    return 0;
}

static int gran_cmp(const void *a, const void *b)
{
    const gran *x = a, *y = b;
    return x->off < y->off ? -1 : x->off > y->off;
}

static void sfill_free(sfill *f)
{
    free(f->early);
    free(f->g);
    free(f->asmb);
    free(f->ts);
    free(f->shadow);
    if (f->cc)
        codec_free(f->cc);
}

/* Before the encode: the early copy of the header and of [index_off, end), its hash, the index parsed from it, the
 * granules in object order (checked to lie apart, inside the data), and the class check from the bounds. */
static int sfill_prepare(sfill *f)
{
    eng *db = f->db;
    part *p = f->p;
    f->hl = sizeof(part_header);
    f->toff = p->index_off;
    f->tlen = p->map_len - p->index_off;
    if (p->map_len < f->hl + sizeof(part_footer) || f->toff < f->hl || f->tlen < sizeof(part_footer) + p->index_len)
        return fail_part(f, TSDB_ERR_CORRUPT, "its layout does not hold together");
    if (!(f->early = malloc(f->hl + f->tlen)) || !(f->shadow = calloc(1, sizeof *f->shadow)) ||
        !(f->cc = codec_new()) || !(f->ts = malloc((size_t)MAX(p->grows, 1) * sizeof *f->ts)))
        return TSDB_ERR_NOMEM;
    int crc;
    if ((crc = bg_copy(p, "settle", f->early, p->map, f->hl)) != 0 ||
        (crc = bg_copy(p, "settle", f->early + f->hl, p->map + f->toff, f->tlen)) != 0)
        return crc; /* the mapping failed (busguard.h): the part is marked damaged; f->early is freed by sfill_free */
    const uint8_t *idx = f->early + f->hl, *foot = idx + (f->tlen - sizeof(part_footer));
    size_t il = (size_t)p->index_len, tl = (size_t)(f->tlen - sizeof(part_footer) - il);
    part_footer ft;
    memcpy(&ft, foot, sizeof ft);
    uint64_t x = xxh64(f->early, f->hl, 0);
    x = xxh64(idx, il, x);
    if (tl)
        x = xxh64(idx + il, tl, x);
    x = xxh64(foot, offsetof(part_footer, index_hash), x);
    if (settle_mutant != SETTLE_MUT_NOCHECK && (x != ft.index_hash || x != p->index_hash))
        return fail_part(f, TSDB_ERR_CORRUPT, "its header, index or footer no longer match the checksum its open "
                                              "checked");
    if (gix_parse(idx, il, p->ng, &f->shadow->ix) != 0)
        return fail_part(f, TSDB_ERR_CORRUPT, "its index does not parse");
    f->shadow->ng = p->ng;
    if (p->ng && !(f->g = calloc(p->ng, sizeof *f->g)))
        return TSDB_ERR_NOMEM;
    f->pc = partition_class(db, p->partition);
    int64_t lo, hi;
    partition_range(db, p->partition, &lo, &hi);
    uint32_t maxlen = 0, ng_pay = 0;
    const gix *ix = &f->shadow->ix;
    for (uint32_t r = 0; r < ix->nruns; r++) {
        uint32_t s = ix->rser[r], i = gix_rstart(ix, r), j = r + 1 < ix->nruns ? gix_rstart(ix, r + 1) : p->ng;
        bool strict = eng_series_mode(db, s) != TS_MODE_DUP;
        for (uint32_t k = i; k < j; k++) {
            granule g;
            gx_load(f->shadow, k, GW_LOC | GW_TIME | GW_SUM, &g);
            bool is_sum = granule_is_summary(&g);
            gran *e = NULL;
            if (is_sum) {
                if (!granule_summary_valid(&g))
                    return fail_part(f, TSDB_ERR_CORRUPT, "series %u: summary granule %u is invalid", s, k);
            } else {
                e = &f->g[ng_pay++];
                *e = (gran){.off = g.off, .len = g.ts_len + g.val_len, .crc = g.crc, .idx = k};
                maxlen = MAX(maxlen, e->len);
            }
            if (g.ts_min > g.ts_max ||
                (k > i && (strict ? g.ts_min <= gx_ts_max(f->shadow, k - 1) : g.ts_min < gx_ts_max(f->shadow, k - 1))))
                return fail_part(f, TSDB_ERR_CORRUPT, "series %u: granules out of time order", s);
            if (g.ts_min < lo || (hi != INT64_MAX && g.ts_max >= hi))
                return fail_part(f, TSDB_ERR_CORRUPT, "series %u: rows outside the partition", s);
            if (settle_mutant == SETTLE_MUT_NOCHECK)
                continue;
            int64_t flo, fhi;
            int c = cls_at(db, s, g.ts_min, &flo, &fhi);
            if (c == f->pc && (g.ts_max < fhi || fhi == INT64_MAX))
                continue;
            if (c != f->pc || cls_at(db, s, g.ts_max, &flo, &fhi) != f->pc)
                return fail_part(f, TSDB_ERR_CORRUPT,
                                 "series %u: rows %" PRId64 " .. %" PRId64 " in a partition of another class than "
                                 "CLASSES gives them", s, g.ts_min, g.ts_max);
            if (!is_sum)
                e->decode = true;
        }
    }
    f->ng = ng_pay;
    if (f->ng)
        qsort(f->g, f->ng, sizeof *f->g, gran_cmp);
    for (uint32_t k = 0; k < f->ng; k++) {
        const gran *e = &f->g[k];
        if (e->len == 0 || e->off < f->hl || e->off + e->len > f->toff ||
            (k && e->off < f->g[k - 1].off + f->g[k - 1].len))
            return fail_part(f, TSDB_ERR_CORRUPT, "its index places granule %u where it cannot be", e->idx);
    }
    if (!(f->asmb = calloc(1, (size_t)maxlen + BLK_SLACK)))
        return TSDB_ERR_NOMEM;
    xxs_init(&f->h);
    void (*hook)(eng *, const part *, uint64_t) = atomic_load(&settle_fill_hook);
    if (hook)
        hook(db, p, SETTLE_HOOK_PREPARED);
    return 0;
}

/* hands the chunks of an object that no .ec part names to r7-gc (ecgc_unlisted_object reads only the record) */
void ecsettle_gc_object(eng *db, const ec_record *r)
{
    part *fake = calloc(1, sizeof *fake);
    struct ecpart *e = calloc(1, sizeof *e);
    if (fake && e) {
        e->rec = *r;
        e->tier = db->tier;
        e->volume = db->tier_vol;
        atomic_store(&fake->ec, e);
        snprintf(fake->name, sizeof fake->name, "%.*s.ec", (int)strlen(r->source) - 5, r->source);
        ecgc_unlisted_object(db, fake);
    }
    free(e);
    free(fake);
}

/* the failure planted for this settle_one, taken once; ecsettle_put takes only PUT and ecsettle_index only INDEX and
 * OPEN (a = b = 0: any), so the cold path's index failures can be planted too */
static int fail_take_of(int a, int b)
{
    int fail_at = atomic_load(&settle_test_fail_at); /* tests: one planted failure (settle.h) */
    if (fail_at && a && fail_at != a && fail_at != b)
        return SETTLE_FAIL_NONE;
    if (fail_at && atomic_fetch_sub(&settle_test_fail_skip, 1) > 0)
        fail_at = SETTLE_FAIL_NONE;
    else if (fail_at)
        atomic_store(&settle_test_fail_at, SETTLE_FAIL_NONE);
    return fail_at;
}
static int fail_take(void) { return fail_take_of(0, 0); }

static bool settle_hit_store_cap(const eng *db)
{
    return !db->ec_cluster && db->tier && tier_backend(db->tier) &&
           chunk_be_any_store_full(tier_backend(db->tier));
}

static _Thread_local bool settle_in_reencode;

static int settle_put_as(eng *db, part *p, ec_record *r, uint64_t *epoch_out, uint32_t posmask,
                         uint32_t *written_mask_out, int fail_at)
{
    memset(r, 0, sizeof *r);
    if (written_mask_out)
        *written_mask_out = 0;
    coldvol *cv = tier_cold(db);
    if (!cv)
        return TSDB_ERR_UNAVAILABLE;
    chunk_geom g;
    int sk = 0, sm = 0;
    tier_settings_get_km(&cv->set, &sk, &sm);
    int rc = chunk_geom_derive(&g, (unsigned)sk, (unsigned)sm, p->map_len);
    if (rc)
        return rc;
    uint64_t epoch = coldvol_epoch(cv); /* the volume's provider (D4: 1 on a single server) */
    if (epoch == 0)
        return TSDB_ERR_UNAVAILABLE;
    if (epoch_out)
        *epoch_out = epoch;
    r->version = EC_RECORD_VERSION;
    r->class_check = EC_CLS_PASSED;
    if ((rc = chunk_random(r->oid, sizeof r->oid)) != 0)
        return rc;
    r->key = p->partition;
    r->min_block = p->min_block;
    r->max_block = p->max_block;
    r->level = p->level;
    r->k = g.k;
    r->m = g.m;
    r->cell_bytes = g.cell;
    r->object_len = p->map_len;
    r->writer_epoch = epoch;
    snprintf(r->source, sizeof r->source, "%s", p->name);
    r->nsums = chunk_sums_total(&g);
    if (!(r->sums = malloc(r->nsums * sizeof *r->sums)))
        return TSDB_ERR_NOMEM;
    sfill f = {.db = db, .p = p};
    if ((rc = sfill_prepare(&f)) != 0)
        goto out;
    chunk_put_src src = {.ctx = &f, .fill = settle_fill};
    unsigned npos = chunk_npos(&g);
    uint32_t full = npos < 32 ? ((1u << npos) - 1u) : ~0u;
    uint32_t written = full;
#ifdef TSDB_TEST_HOOKS
    if (!posmask && !db->ec_cluster && settle_mutant == SETTLE_MUT_SETTLEDEGRADED && db->tier) {
        chunk_backend *be = tier_backend(db->tier);
        if (be) {
            uint32_t upmask = 0;
            for (unsigned pos = 0; pos < npos; pos++) {
                int st = chunk_be_store_state(be, chunk_be_place(be, r->oid, pos));
                if (st == CHUNK_STORE_UP || st == CHUNK_STORE_REPLACING)
                    upmask |= 1u << pos;
            }
            if (upmask != full)
                posmask = upmask;
        }
    }
#endif
    /* A put waits for stripe members, and a stop of the engine (ecsettle_eng_stop waits for this settle) must not: it
     * raises the flag, and the put fails as for a member that is away. Around the put only: what a settle does after it
     * (the cut, the marker, the swap) looks at the stop itself, at the steps where it may still turn back. */
    const volatile int *was = cur_abandon;
    if (settle_mutant != SETTLE_MUT_PUTNOGIVEUP)
        cur_abandon = &db->ecstate->settle->give_up;
    if (posmask && cv->ops->put_stream_pos)
        rc = cv->ops->put_stream_pos(cv->ctx, r->oid, &g, r->writer_epoch, &src, posmask, &written, r->sums);
    else if (posmask && (posmask & full) != full)
        rc = TSDB_ERR_UNAVAILABLE;
    else
        rc = cv->ops->put_stream(cv->ctx, r->oid, &g, r->writer_epoch, &src, r->sums);
    cur_abandon = was;
    if (rc == 0 && fail_at == SETTLE_FAIL_PUT) {
        int frc = atomic_load(&settle_test_fail_rc);
        rc = frc ? frc : TSDB_ERR_IO;
    }
    if (rc) {
        if (!f.aborted) {
            if (rc != CHUNK_ERR_FULL || !settle_hit_store_cap(db))
                fprintf(stderr, "tsdb: %s: settle of part %s: the put failed (%d)\n", db->dir, p->name, rc);
            if (settle_mutant != SETTLE_MUT_GCSKIPPUT)
                ecsettle_gc_object(db, r); /* a failure while committing leaves the positions committed before it */
        }
        goto out;
    }
    if (written_mask_out)
        *written_mask_out = written;
    ecswap_crash_point(ECSWAP_CRASH_AFTER_PUT);
    if (settle_in_reencode)
        ecswap_crash_point(ECSWAP_CRASH_REENCODE_AFTER_PUT);
    r->object_xxh64 = f.hash;
    r->settle_ms = eng_now_ms(db);
out:
    sfill_free(&f);
    if (rc)
        ec_record_free(r);
    return rc;
}

static int settle_index_as(eng *db, part *p, const ec_record *r, part **out, int fail_at)
{
    *out = NULL;
    int rc;
    char tmp[96];
    if ((rc = fail_at == SETTLE_FAIL_INDEX ? TSDB_ERR_IO : ec_index_write(db, p, r, tmp)) != 0) {
        if (settle_mutant != SETTLE_MUT_GCSKIPINDEX)
            ecsettle_gc_object(db, r);
        return rc;
    }
    ecswap_crash_point(ECSWAP_CRASH_AFTER_EC_TMP);
    if (settle_in_reencode)
        ecswap_crash_point(ECSWAP_CRASH_REENCODE_AFTER_EC_TMP);
    char name[96];
    snprintf(name, sizeof name, "%.*s.ec", (int)strlen(p->name) - 5, p->name);
    part *e = NULL;
    if ((rc = fail_at == SETTLE_FAIL_OPEN ? TSDB_ERR_IO : part_open_ec(db, tmp, name, &e)) != 0) {
        unlinkat(db->dirfd, tmp, 0);
        if (settle_mutant != SETTLE_MUT_GCSKIPOPEN)
            ecsettle_gc_object(db, r);
        return rc;
    }
    if (!e->pending && (rc = part_set_pending(e, tmp)) != 0) {
        part_unref(e);
        unlinkat(db->dirfd, tmp, 0);
        if (settle_mutant != SETTLE_MUT_GCSKIPOPEN)
            ecsettle_gc_object(db, r);
        return rc;
    }
    *out = e;
    return 0;
}

int ecsettle_put(eng *db, part *p, ec_record *r, uint64_t *epoch)
{
    return settle_put_as(db, p, r, epoch, 0, NULL, fail_take_of(SETTLE_FAIL_PUT, SETTLE_FAIL_PUT));
}

int ecsettle_put_pos(eng *db, part *p, ec_record *r, uint64_t *epoch, uint32_t posmask, uint32_t *written_mask_out)
{
    return settle_put_as(db, p, r, epoch, posmask, written_mask_out, fail_take_of(SETTLE_FAIL_PUT, SETTLE_FAIL_PUT));
}

int ecsettle_index(eng *db, part *p, const ec_record *r, part **out)
{
    return settle_index_as(db, p, r, out, fail_take_of(SETTLE_FAIL_INDEX, SETTLE_FAIL_OPEN));
}

/* p: pinned. *out: the .ec part opened from its tmp_*.ec (pending names it). */
static int settle_one(eng *db, part *p, part **out)
{
    *out = NULL;
    int fail_at = fail_take();
    ec_record r;
    int rc = settle_put_as(db, p, &r, NULL, 0, NULL, fail_at);
    if (rc)
        return rc;
    rc = settle_index_as(db, p, &r, out, fail_at);
    ec_record_free(&r);
    return rc;
}

static bool listed_locked(eng *db, const part *p)
{
    for (size_t i = 0; i < db->nparts; i++)
        if (db->parts[i] == p)
            return true;
    return false;
}

static void settle_mark_store_full(eng *db);
static void settle_note_failed(eng *db, bool reencode, int64_t key, int64_t at, int rc, const char *why);

static int eng_settle_ex(eng *db, int64_t partition, part **sel, size_t n, size_t *settled, bool pre_pinned)
{
    mut_init();
    if (settled)
        *settled = 0;
    /* D1: R7 settles on one server only; R8 (D21) also on the leader of a cluster ec volume, through eccold_settle */
    bool cold = eccold_leader(db);
    int early = 0;
    if (!db->tier || !db->ecstate || !db->ecstate->settle ||
        (!cold && (db->replica_req || db->cluster_req || eng_jr(db))))
        early = TSDB_ERR_INVALID;
    else if (db->opt.read_only || db->opt.follow)
        early = TSDB_ERR_READONLY;
    else if (eng_check(db))
        early = TSDB_ERR_IO;
    else if (!cold && !stores_ready_for_settle(db, NULL, NULL, NULL) && settle_mut() != SETTLE_MUT_SETTLEDEGRADED) {
        settle_note_why("a tier store is not UP");
        early = TSDB_ERR_UNAVAILABLE;
    } else if (!tier_cold_writable(db) && settle_mut() != SETTLE_MUT_SETTLEDEGRADED) {
        settle_note_why("the cold backend is not writable");
        early = TSDB_ERR_UNAVAILABLE;
    } else if (eng_stopping(db))
        early = TSDB_ERR_STOPPED;
    if (early) {
        if (pre_pinned && n) {
            if (early == CHUNK_ERR_FULL && settle_hit_store_cap(db))
                settle_mark_store_full(db);
            else if (early != TSDB_ERR_STOPPED && early != TSDB_ERR_NOTFOUND && !settle_deg_waiting)
                settle_note_failed(db, false, partition, eng_now_ms(db), early, settle_why);
            pthread_mutex_lock(&db->lock);
            for (size_t i = 0; i < n; i++)
                sel[i]->settling = false;
            pthread_mutex_unlock(&db->lock);
        }
        return early;
    }
    part **pin = calloc(n ? n : 1, sizeof *pin), **ec = calloc(n ? n : 1, sizeof *ec);
    if (!pin || !ec) {
        free(pin);
        free(ec);
        if (pre_pinned && n) {
            if (!settle_deg_waiting)
                settle_note_failed(db, false, partition, eng_now_ms(db), TSDB_ERR_NOMEM, settle_why);
            pthread_mutex_lock(&db->lock);
            for (size_t i = 0; i < n; i++)
                sel[i]->settling = false;
            pthread_mutex_unlock(&db->lock);
        }
        return TSDB_ERR_NOMEM;
    }
    size_t np = 0;
    bool merges_held = atomic_load_explicit(&db->disk_full, memory_order_acquire) && !eng_disk_fill_merge_on();
    pthread_mutex_lock(&db->lock);
    if (!partition_dropping(db, partition)) {
        for (size_t i = 0; i < n; i++) {
            part *p = sel[i];
            bool dup = false;
            for (size_t j = 0; j < np; j++)
                dup |= pin[j] == p;
            if (dup || p->partition != partition || p->merging || (!pre_pinned && p->settling) || p->dropped ||
                part_is_ec(p) || atomic_load(&p->damaged) || p->ng == 0 ||
                p->pending || (cold && p->level == 0 && !merges_held) || !listed_locked(db, p)) {
                if (pre_pinned && !dup)
                    p->settling = false;
                continue;
            }
            p->settling = true;
            part_ref(p);
            pin[np++] = p;
        }
    } else if (pre_pinned) {
        for (size_t i = 0; i < n; i++)
            sel[i]->settling = false;
    }
    pthread_mutex_unlock(&db->lock);
    int rc = np ? 0 : TSDB_ERR_NOTFOUND;
    size_t nec = 0;
    if (cold && rc == 0) {
        rc = eccold_settle(db, partition, pin, np, ec); /* the gate, the cut, Y, MK_COLD and the swap (src/eccold.c) */
        nec = np;
        goto unpin;
    }
    for (; rc == 0 && nec < np; nec++)
        if ((rc = settle_one(db, pin[nec], &ec[nec])) != 0)
            break;
    if (rc == 0) {
        rc = ec_swap_commit(db, pin, ec, np);
        if (rc == 0 && settle_mutant == SETTLE_MUT_RANKDOWN) { /* the bug: in memory, ranked below the others */
            pthread_mutex_lock(&db->lock);
            for (size_t i = 0; i < np; i++)
                ec[i]->min_block = ec[i]->max_block = 0;
            pthread_mutex_unlock(&db->lock);
        }
        if (rc == TSDB_ERR_INVALID || rc == TSDB_ERR_NOMEM || rc == TSDB_ERR_READONLY)
            for (size_t i = 0; i < np; i++) { /* nothing written: the temporaries and objects are ours to remove */
                if (ec[i]->pending)
                    unlinkat(db->dirfd, ec[i]->pending, 0);
                if (settle_mutant != SETTLE_MUT_GCSKIPSWAP)
                    ecgc_unlisted_object(db, ec[i]);
            }
        if (rc == 0 && settle_mutant == SETTLE_MUT_GCCOMMITTED) /* the bug: the chunks of listed parts go */
            for (size_t i = 0; i < np; i++)
                ecgc_unlisted_object(db, ec[i]);
        /* STOPPED: the swap unlinked the temporaries and handed their objects to r7-gc; IO: the next open decides */
    } else {
        for (size_t i = 0; i < nec; i++) { /* the ones written before the failure */
            if (ec[i]->pending)
                unlinkat(db->dirfd, ec[i]->pending, 0);
            if (settle_mutant != SETTLE_MUT_GCSKIPELSE)
                ecgc_unlisted_object(db, ec[i]);
        }
    }
unpin:
    /* Record failure backoff BEFORE clearing settling=false under db->lock so sibling workers cannot re-pick the same
     * failed key before its backoff is visible in ps->fail. The wait counts from the settle's end, not its start, so a
     * slow store or stripe wait is not retried immediately. */
    bool store_cap = rc == CHUNK_ERR_FULL && settle_hit_store_cap(db);
    if (pre_pinned) {
        if (rc == 0)
            ecpolicy_forget(db, partition);
        else if (store_cap)
            settle_mark_store_full(db);
        else if (rc != TSDB_ERR_STOPPED && rc != TSDB_ERR_NOTFOUND && !settle_deg_waiting)
            settle_note_failed(db, false, partition, eng_now_ms(db), rc, settle_why);
    }
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < np; i++)
        pin[i]->settling = false;
    pthread_mutex_unlock(&db->lock);
    for (size_t i = 0; i < np; i++) {
        part_unref(pin[i]);
        if (ec[i])
            part_unref(ec[i]);
    }
    free(pin);
    free(ec);
    if (rc == 0) {
        atomic_fetch_add(&settle_done, 1);
        if (settled)
            *settled = np;
        /* one line per settle (a key at rest settles once; the eager policy caps itself a minute): operators see what
         * moved to the tier, and jepsen's tier_check counts these lines ("settled ", JEPSEN_SETTLE_LINE) */
        fprintf(stderr, "tsdb: %s: settled %zu part%s of partition %lld into the tier\n", db->dir, np,
                np == 1 ? "" : "s", (long long)partition);
    } else if (rc == TSDB_ERR_STOPPED) {
        atomic_fetch_add(&settle_abandoned, 1);
    } else if (rc != TSDB_ERR_NOTFOUND && !store_cap) {
        atomic_fetch_add(&settle_failed, 1);
    }
    return rc;
}

int eng_settle(eng *db, int64_t partition, part **sel, size_t n, size_t *settled)
{
    return eng_settle_ex(db, partition, sel, n, settled, false);
}

/* ------------------------------------------------------------ R10 re-encode */

static int cmp_part_block(const void *a, const void *b)
{
    const part *x = *(part *const *)a, *y = *(part *const *)b;
    return x->min_block < y->min_block ? -1 : x->min_block > y->min_block;
}

static int eng_reencode_ex(eng *db, int64_t partition, part **sel, size_t n, size_t *reencoded, bool take_refs)
{
    mut_init();
    if (reencoded)
        *reencoded = 0;
    int early = 0;
    bool cold = eccold_leader(db);
    if (!db->tier || !db->ecstate || !db->ecstate->settle ||
        (!cold && (db->ec_cluster || db->replica_req || db->cluster_req || eng_jr(db))))
        early = TSDB_ERR_INVALID;
    else if (db->opt.read_only || db->opt.follow)
        early = TSDB_ERR_READONLY;
    else if (eng_check(db))
        early = TSDB_ERR_IO;
    else if (eng_stopping(db))
        early = TSDB_ERR_STOPPED;
    else if (!sel || n == 0 || n > MAX_MERGE_PARTS)
        early = n == 0 ? TSDB_ERR_NOTFOUND : TSDB_ERR_INVALID;
    else if ((!cold && !stores_ready_for_settle(db, NULL, NULL, NULL)) || !tier_cold_writable(db)) {
        if (settle_mut() == SETTLE_MUT_MARKUNAVAIL) {
            for (size_t i = 0; i < n; i++)
                if (sel[i] && part_is_ec(sel[i]))
                    part_mark_payload(db, sel[i], "reencode");
        }
        early = TSDB_ERR_UNAVAILABLE;
    }
    if (early) {
        if (take_refs) {
            int64_t at = eng_now_ms(db);
            if (early == CHUNK_ERR_FULL && settle_hit_store_cap(db))
                settle_mark_store_full(db);
            else if (early != TSDB_ERR_STOPPED && early != TSDB_ERR_NOTFOUND && early != TSDB_ERR_INDETERMINATE &&
                     !ecpolicy_reencode_backed_off(db, partition, at))
                settle_note_failed(db, true, partition, at, early, settle_why);
            if (sel)
                for (size_t i = 0; i < n; i++)
                    if (sel[i])
                        part_unref(sel[i]);
        }
        return early;
    }

    part **pin = calloc(n, sizeof *pin);
    if (!pin) {
        if (take_refs) {
            settle_note_failed(db, true, partition, eng_now_ms(db), TSDB_ERR_NOMEM, settle_why);
            for (size_t i = 0; i < n; i++)
                if (sel[i])
                    part_unref(sel[i]);
        }
        return TSDB_ERR_NOMEM;
    }
    size_t np = 0;
    int rc = 0;
    pthread_mutex_lock(&db->lock);
    if (!partition_dropping(db, partition) && (!take_refs || !ecpolicy_reencode_backed_off(db, partition, eng_now_ms(db)))) {
        for (size_t i = 0; i < n; i++) {
            part *p = sel[i];
            struct ecpart *ep = p ? atomic_load_explicit(&p->ec, memory_order_acquire) : NULL;
            if (!p || p->partition != partition || p->merging || p->settling || p->dropped ||
                atomic_load(&p->damaged) || p->pending || (ep && ep->test_mark)) {
                np = 0;
                break;
            }
            bool dup = false;
            for (size_t j = 0; j < np; j++)
                dup |= pin[j] == p;
            if (dup) {
                np = 0;
                break;
            }
            pin[np++] = p;
        }
        if (np == n) {
            qsort(pin, np, sizeof *pin, cmp_part_block);
            size_t base = db->nparts;
            for (size_t j = 0; j < db->nparts; j++)
                if (db->parts[j] == pin[0]) {
                    base = j;
                    break;
                }
            bool contig = base + np <= db->nparts, has_ec = false;
            for (size_t i = 0; i < np && contig; i++) {
                contig = db->parts[base + i] == pin[i];
                has_ec |= part_is_ec(pin[i]);
            }
            if (contig && cold) {
                /* Cluster suffix invariant (r10-crepl): replicas renumber new_EC and Y above existing .ec parts,
                 * so no non-.ec part of this key may lie below pin[0] and no .ec part may lie above pin[np-1]. */
                for (size_t i = 0; i < base && contig; i++)
                    if (db->parts[i]->partition == partition && !db->parts[i]->dropped && !part_is_ec(db->parts[i]))
                        contig = false;
                for (size_t i = base + np; i < db->nparts && contig; i++)
                    if (db->parts[i]->partition == partition && !db->parts[i]->dropped && part_is_ec(db->parts[i]))
                        contig = false;
            }
            if (!contig || !has_ec) {
                np = 0;
            } else {
                for (size_t i = 0; i < np; i++) {
                    pin[i]->settling = true;
                    pin[i]->reencoding = true;
                    if (!take_refs)
                        part_ref(pin[i]);
                }
            }
        } else {
            np = 0;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (np == 0) {
        if (take_refs)
            for (size_t i = 0; i < n; i++)
                if (sel[i])
                    part_unref(sel[i]);
        free(pin);
        return TSDB_ERR_NOTFOUND;
    }
    part *merged = NULL, *out = NULL;
    bool tombs_below = false;
    if (cold) {
        rc = eccold_reencode(db, partition, pin, np);
        goto unpin;
    }

    /* Freeze retention cutoffs and whether any listed part of this key lies below the re-encode window so the merge
     * and the logical digest comparison use the exact same cutoffs and tombstone decision. Lock order: ret_lock >
     * db->lock (src/ecdigest.c ecdigest_leader). */
    ecd_cut *cuts = NULL;
    size_t ncuts = 0;
    pthread_mutex_lock(&db->ret_lock);
    int64_t now = eng_now_ms(db);
    rc = ecd_freeze(db, pin, np, partition, now, &cuts, &ncuts);
    if (rc == 0) {
        uint64_t lo_block = pin[0]->min_block;
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < db->nparts && !tombs_below; i++) {
            part *p = db->parts[i];
            tombs_below = p->partition == partition && !p->dropped && p->max_block < lo_block;
        }
        pthread_mutex_unlock(&db->lock);
    }
    pthread_mutex_unlock(&db->ret_lock);

    sum_sel_plan sum_plan = {0};
    bool sum_rewrote = false;
    ec_ldigest d_expect = {0};
    if (rc == 0 && atomic_load_explicit(&db->has_summary, memory_order_acquire))
        rc = sum_build_plan_for_parts(db, pin, np, now, &sum_plan, &sum_rewrote);
    if (rc == 0 && sum_rewrote) {
        bool sw = false;
        pthread_mutex_lock(&db->flush_lock);
        cls_wtail_sort_listed(db);
        pthread_mutex_lock(&db->lock);
        size_t key_parts = 0, matched = 0;
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            if (p->partition != partition)
                continue;
            key_parts++;
            for (size_t j = 0; j < np; j++) {
                if (pin[j] == p && !p->dropped) {
                    matched++;
                    break;
                }
            }
        }
        if (key_parts != np || matched != np || sum_key_is_open_locked(db, pin, np, now, &sum_plan, &sw)) {
            /* Summarize only when re-encoding every listed part of the key with no open candidate interval. */
            sum_rewrote = false;
            sum_sel_plan_free(&sum_plan);
        }
        pthread_mutex_unlock(&db->lock);
        pthread_mutex_unlock(&db->flush_lock);
    }
    if (rc == 0) {
        if (sum_rewrote)
            rc = merge_parts_reencode_summary(db, pin, np, cuts, ncuts, tombs_below, &sum_plan, &merged);
        else
            rc = merge_parts_reencode(db, pin, np, cuts, ncuts, tombs_below, &merged);
    }
    if (rc == 0 && merged && sum_rewrote) {
        part *one[1] = {merged};
        rc = ec_logical_digest_frozen(db, one, 1, partition, cuts, ncuts, tombs_below, &d_expect);
    }
    if (rc == 0 && merged) {
        if (merged->ng > 0) {
            settle_in_reencode = true;
            rc = settle_one(db, merged, &out);
            settle_in_reencode = false;
            if (merged->pending)
                unlinkat(db->dirfd, merged->pending, 0);
            if (rc == 0 && out)
                out->written = merged->written;
            part_unref(merged);
            merged = NULL;
        } else {
            /* All rows were deleted by tombstones or expired by retention: an empty .part needs no chunk object. */
            out = merged;
            merged = NULL;
        }
    }
    /* Verify the logical digest of the combined output (read back through the chunk store seam for .ec) against the
     * inputs before swapping or retiring any old object. */
    if (rc == 0 && out) {
        ec_ldigest d_in = {0}, d_out = {0};
        if (sum_rewrote) {
            d_in = d_expect;
        } else {
            rc = ec_logical_digest_frozen(db, pin, np, partition, cuts, ncuts, tombs_below, &d_in);
        }
        if (rc == 0) {
            part *one[1] = {out};
            rc = ec_logical_digest_frozen(db, one, 1, partition, cuts, ncuts, tombs_below, &d_out);
        }
        if (rc == 0 && (d_in.rows != d_out.rows || d_in.series != d_out.series || d_in.xxh64 != d_out.xxh64)) {
            fprintf(stderr, "tsdb: %s: re-encode of partition %lld aborted: logical digest mismatch (in %" PRIu64
                            " rows / %" PRIu64 " series / %016" PRIx64 ", out %" PRIu64 " / %" PRIu64 " / %016" PRIx64
                            ")\n",
                    db->dir, (long long)partition, d_in.rows, d_in.series, d_in.xxh64, d_out.rows, d_out.series,
                    d_out.xxh64);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (rc == 0 && sum_rewrote && sum_plan_is_stale_pub(db, &sum_plan))
        rc = TSDB_ERR_STOPPED;
    free(cuts);
    sum_sel_plan_free(&sum_plan);

    if (rc == 0 && out) {
        rc = ec_swap_reencode(db, pin, np, out);
        if (rc == 0 && settle_mutant == SETTLE_MUT_RERANKDOWN) { /* planted: rank output below every other part */
            pthread_mutex_lock(&db->lock);
            out->min_block = out->max_block = 0;
            pthread_mutex_unlock(&db->lock);
        }
        if (rc == TSDB_ERR_INVALID || rc == TSDB_ERR_NOMEM || rc == TSDB_ERR_READONLY) {
            if (out->pending)
                unlinkat(db->dirfd, out->pending, 0);
            struct ecpart *ep = atomic_load(&out->ec);
            if (ep) {
                eccache_forget(db->tier, db->tier_vol, ep->rec.oid);
                ecgc_unlisted_object(db, out);
            }
        }
    } else if (out) {
        if (out->pending)
            unlinkat(db->dirfd, out->pending, 0);
        struct ecpart *ep = atomic_load(&out->ec);
        if (ep) {
            eccache_forget(db->tier, db->tier_vol, ep->rec.oid);
            ecgc_unlisted_object(db, out);
        }
    }
    if (merged) {
        if (merged->pending)
            unlinkat(db->dirfd, merged->pending, 0);
        part_unref(merged);
    }

unpin:
    /* Record failure backoff BEFORE clearing settling=false under db->lock so sibling workers cannot re-pick the same
     * failed key before its backoff is visible in ps->rfail. */
    bool store_cap = rc == CHUNK_ERR_FULL && settle_hit_store_cap(db);
    if (take_refs) {
        if (rc == 0 && settle_mut() != SETTLE_MUT_REENCODENOFORGET)
            ecpolicy_reencode_forget(db, partition);
        if (store_cap)
            settle_mark_store_full(db);
        else if (rc != 0 && rc != TSDB_ERR_STOPPED && rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_INDETERMINATE)
            settle_note_failed(db, true, partition, eng_now_ms(db), rc, settle_why);
    }
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < np; i++) {
        if (!pin[i])
            continue;
        pin[i]->settling = false;
        pin[i]->reencoding = false;
    }
    if (rc != 0)
        pthread_cond_broadcast(&db->merged_cv); /* wake db_wait_merges if it waited on this re-encode */
    pthread_mutex_unlock(&db->lock);
    for (size_t i = 0; i < np; i++)
        if (pin[i])
            part_unref(pin[i]);
    if (out)
        part_unref(out);
    free(pin);

    if (rc == 0) {
        atomic_fetch_add(&reencode_done, 1);
        if (reencoded)
            *reencoded = np;
        fprintf(stderr, "tsdb: %s: re-encoded %zu parts of partition %lld into 1%s\n", db->dir, np,
                (long long)partition, tombs_below ? " (below)" : "");
    } else if (rc == TSDB_ERR_STOPPED) {
        atomic_fetch_add(&reencode_abandoned, 1);
    } else if (rc != TSDB_ERR_NOTFOUND && !store_cap) {
        atomic_fetch_add(&reencode_failed, 1);
    }
    return rc;
}

int eng_reencode(eng *db, int64_t partition, part **sel, size_t n, size_t *reencoded)
{
    return eng_reencode_ex(db, partition, sel, n, reencoded, false);
}

/* ------------------------------------------------------------ the thread */

/* R14 (r14-progress, D23): leaf-locked per-volume settle backlog cache for cluster EC volumes, updated on the
 * settle thread so the cluster heartbeat thread and metrics thread never take db->lock or t->lock. */
static pthread_mutex_t cbl_mu = PTHREAD_MUTEX_INITIALIZER;
struct cbl_ent {
    uint32_t vol;
    uint32_t keys;
    uint64_t oldest_s;
};
static struct cbl_ent *cbl_tab;
static size_t cbl_n, cbl_cap;

static void cluster_backlog_set(uint32_t vol, uint32_t keys, uint64_t oldest_s)
{
    if (!vol)
        return;
    pthread_mutex_lock(&cbl_mu);
    for (size_t i = 0; i < cbl_n; i++) {
        if (cbl_tab[i].vol == vol) {
            if (keys == 0 && oldest_s == 0) {
                cbl_tab[i] = cbl_tab[--cbl_n];
            } else {
                cbl_tab[i].keys = keys;
                cbl_tab[i].oldest_s = oldest_s;
            }
            pthread_mutex_unlock(&cbl_mu);
            return;
        }
    }
    if (keys == 0 && oldest_s == 0) {
        pthread_mutex_unlock(&cbl_mu);
        return;
    }
    if (cbl_n == cbl_cap) {
        size_t nc = cbl_cap ? cbl_cap * 2 : 16;
        struct cbl_ent *nt = realloc(cbl_tab, nc * sizeof *nt);
        if (!nt) {
            pthread_mutex_unlock(&cbl_mu);
            return;
        }
        cbl_tab = nt;
        cbl_cap = nc;
    }
    cbl_tab[cbl_n++] = (struct cbl_ent){.vol = vol, .keys = keys, .oldest_s = oldest_s};
    pthread_mutex_unlock(&cbl_mu);
}

void ecpolicy_cluster_backlog_get(uint32_t vol, uint32_t *keys_waiting, uint64_t *oldest_wait_s)
{
    if (keys_waiting)
        *keys_waiting = 0;
    if (oldest_wait_s)
        *oldest_wait_s = 0;
    if (!vol)
        return;
    pthread_mutex_lock(&cbl_mu);
    for (size_t i = 0; i < cbl_n; i++) {
        if (cbl_tab[i].vol == vol) {
            if (keys_waiting)
                *keys_waiting = cbl_tab[i].keys;
            if (oldest_wait_s)
                *oldest_wait_s = cbl_tab[i].oldest_s;
            break;
        }
    }
    pthread_mutex_unlock(&cbl_mu);
}

/* Test knob (TSDB_TEST_HOOKS only): hold automatic settles while TSDB_SETTLE_HOLD is "1" or names an existing file. */
static bool settle_test_held(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *h = getenv("TSDB_SETTLE_HOLD");
    if (!h || !*h)
        return false;
    if (strcmp(h, "1") == 0)
        return true;
    return access(h, F_OK) == 0;
#else
    return false;
#endif
}

static bool reencode_test_held(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *h = getenv("TSDB_REENCODE_HOLD");
    if (!h || !*h)
        return false;
    if (strcmp(h, "1") == 0)
        return true;
    return access(h, F_OK) == 0;
#else
    return false;
#endif
}

static void settle_mark_store_full(eng *db)
{
    struct ecsettle_eng *se = db->ecstate ? db->ecstate->settle : NULL;
    if (se) {
        if (atomic_exchange_explicit(&se->wait_state, SETTLE_WAIT_FULL, memory_order_relaxed) != SETTLE_WAIT_FULL) {
            fprintf(stderr, "tsdb: %s: settle waiting: tier store above %u%% full\n", db->dir,
                    CHUNK_STORE_PUT_MAX_PCT);
        }
        atomic_store_explicit(&se->is_waiting, true, memory_order_relaxed);
        atomic_fetch_add_explicit(&se->settles_waiting, 1, memory_order_relaxed);
    }
    if (db->tier && db->tier->settle)
        atomic_fetch_add_explicit(&db->tier->settle->settles_waiting, 1, memory_order_relaxed);
}

static void settle_wake_siblings(eng *db)
{
    struct ecsettle_tier *st = db->tier ? db->tier->settle : NULL;
    /* Worker-only caller (via settle_engine): writes to st->nworkers are ordered by st->mu before worker entry and
     * happen again only after pthread_join in tier_stop, so this unlocked read cannot race. */
    if (!st || st->nworkers <= 1)
        return;
    pthread_mutex_lock(&st->mu);
    pthread_cond_broadcast(&st->cv);
    pthread_mutex_unlock(&st->mu);
}

/* A settle (or a re-encode) of key gave up with rc at `at`: how long the key is left alone, and one log line. A
 * transient refusal is no fault of the key: seconds, then minutes, never the hour of a real failure. why:
 * settle_note_why's. */
static void settle_note_failed(eng *db, bool reencode, int64_t key, int64_t at, int rc, const char *why)
{
    int hour = reencode ? SETTLE_MUT_REENCODEHOUR : SETTLE_MUT_BACKOFFHOUR;
    bool transient = ecpolicy_transient(rc) && settle_mut() != hour, again = false;
    int64_t wait = ECPOLICY_BACKOFF_MS;
    if (transient)
        wait = reencode ? ecpolicy_reencode_refused(db, key, at, rc, &again)
                        : ecpolicy_settle_refused(db, key, at, rc, &again);
    else if (reencode)
        ecpolicy_reencode_failed(db, key, at);
    else
        ecpolicy_failed(db, key, at);
    if (again) /* a refusal that goes on is said while its wait doubles and once at the cap, not every few minutes */
        return;
    bool capped = transient && wait == ECPOLICY_RETRY_MAX_MS;
    fprintf(stderr, "tsdb: %s: settle: %skey %lld %s (%d%s%s): tried again %s %lld s%s\n", db->dir,
            reencode ? "the re-encode of " : "", (long long)key, transient ? "refused for now" : "failed", rc,
            why ? ", " : "", why ? why : "", capped ? "every" : "in", (long long)(wait / 1000),
            capped ? " while it is refused (said once)" : "");
}

/* one settle or re-encode of db, if the policy has one due: whether it completed one */
static bool settle_engine(eng *db)
{
    if (eng_check(db) || eng_stopping(db)) {
        if (db->ec_cluster)
            cluster_backlog_set(db->tier_vol, 0, 0);
        return false;
    }
    if (db->cluster_req && !eccold_leader(db)) { /* a cluster volume settles only while this member leads it (D21) */
        if (db->ec_cluster)
            cluster_backlog_set(db->tier_vol, 0, 0);
        return false;
    }
    if (db->ec_cluster) {
        uint32_t bk = 0;
        uint64_t bo = 0;
        ecpolicy_backlog(db, &bk, &bo);
        cluster_backlog_set(db->tier_vol, bk, bo);
    }
    if (settle_test_held())
        return false;
    int64_t now = eng_now_ms(db), key = 0;
    bool stores_ready = true;
    if (db->ec_cluster) {
        /* Cluster EC leaders have their own stripe-position wait in eccold.c and use MK_FILES_MAX (4096) cap; never
         * probe them with the single-server 64-part waiting check (which would mark >64-part keys failed for 1h). */
        if (!tier_cold_writable(db))
            return false;
    } else {
        /* R15 (D6, D7): sample volume filesystem fill at most once per second on the settle thread (never on the append
         * path), for single-server TIERS volumes with a tier_high_pct or young_high_pct policy active, and update the
         * volume's atomic FULL hysteresis flag. */
        const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
        if (cfg && cfg->from_tiers && ((cfg->tier_high_pct > 0 && !cfg->eager) || cfg->young_high_pct > 0)) {
            uint32_t pct = ecpolicy_sample_fill(db);
            struct ecsettle_eng *se_f = db->ecstate ? db->ecstate->settle : NULL;
            if (se_f && atomic_load_explicit(&se_f->fill_sampled, memory_order_acquire))
                tierfill_update(db, pct);
        }
        int n_up = 0, n_total = 0, n_need = 0;
        stores_ready = stores_ready_for_settle(db, &n_up, &n_total, &n_need);
        /* Only ask tier_cold_writable when stores_ready is true so a transient DOWN/REPLACING store does not cause
         * tier_writable() to permanently latch tier->halted. If tier->halted was already set (e.g. store DOWN at open
         * or tripped by ecgc), writable is false and we keep reporting the wait rather than claiming resume. */
        bool writable = stores_ready ? tier_cold_writable(db) : false;
        /* Conservative wait: pause settles whenever any open store exceeds the 95% regular-put cap (even if
         * nstores > k'+m, placement hashes uniformly across all stores so most objects would hit the full store). */
        bool stores_full = stores_ready && writable && db->tier && tier_backend(db->tier) &&
                           chunk_be_any_store_full(tier_backend(db->tier));
        struct ecsettle_eng *se = db->ecstate ? db->ecstate->settle : NULL;
        bool wait_avail = (!stores_ready || !writable) && settle_mut() != SETTLE_MUT_SETTLEDEGRADED;
        if (wait_avail || stores_full) {
            int want_state = !stores_ready
                                 ? SETTLE_WAIT_STORES
                                 : !writable ? (db->tier && atomic_load(&db->tier->halted) ? SETTLE_WAIT_HALTED
                                                                                           : SETTLE_WAIT_UNWRITABLE)
                                             : SETTLE_WAIT_FULL;
            part *sel64[64];
            pthread_mutex_lock(&db->lock);
            size_t n = ecpolicy_pick_locked(db, now, &key, sel64, 64);
            pthread_mutex_unlock(&db->lock);
            for (size_t i = 0; i < n; i++)
                part_unref(sel64[i]);
            if (n > 0) {
                if (se) {
                    if (atomic_exchange_explicit(&se->wait_state, want_state, memory_order_relaxed) != want_state) {
                        if (want_state == SETTLE_WAIT_STORES)
                            fprintf(stderr, "tsdb: %s: settle waiting: %d of %d tier stores UP (need %d)\n", db->dir,
                                    n_up, n_total, n_need);
                        else if (want_state == SETTLE_WAIT_HALTED)
                            fprintf(stderr, "tsdb: %s: settle waiting: tier halted until reopen\n", db->dir);
                        else if (want_state == SETTLE_WAIT_FULL)
                            fprintf(stderr, "tsdb: %s: settle waiting: tier store above %u%% full\n", db->dir,
                                    CHUNK_STORE_PUT_MAX_PCT);
                        else
                            fprintf(stderr, "tsdb: %s: settle waiting: cold backend not writable\n", db->dir);
                    }
                    atomic_store_explicit(&se->is_waiting, true, memory_order_relaxed);
                    atomic_fetch_add_explicit(&se->settles_waiting, 1, memory_order_relaxed);
                }
                if (db->tier && db->tier->settle)
                    atomic_fetch_add_explicit(&db->tier->settle->settles_waiting, 1, memory_order_relaxed);
            } else if (se) {
                atomic_store_explicit(&se->is_waiting, false, memory_order_relaxed);
            }
            return false;
        }
        if (se) {
            atomic_store_explicit(&se->is_waiting, false, memory_order_relaxed);
            if (atomic_exchange_explicit(&se->wait_state, SETTLE_WAIT_NONE, memory_order_relaxed) != SETTLE_WAIT_NONE) {
                if (n_total > 0)
                    fprintf(stderr, "tsdb: %s: settle resuming: %d of %d tier stores UP\n", db->dir, n_up, n_total);
                else
                    fprintf(stderr, "tsdb: %s: settle resuming: cold backend writable\n", db->dir);
            }
        }
    }
    /* R10: check E6 re-encode triggers first on tiered volumes and cluster EC leaders (skip under settledegraded when
     * a store is down on a single server so only eng_settle runs degraded). */
    if ((db->ec_cluster || stores_ready) && !atomic_load(&settle_reencode_pause) && !reencode_test_held()) {
        part *rsel[MAX_MERGE_PARTS];
        size_t rn = ecpolicy_pick_reencode(db, now, &key, rsel, MAX_MERGE_PARTS);
        if (rn) {
            if (!ecpolicy_eager_reencode_reserve(db, now)) {
                for (size_t i = 0; i < rn; i++)
                    part_unref(rsel[i]);
            } else {
                settle_wake_siblings(db);
                settle_why = NULL;
                int rc = eng_reencode_ex(db, key, rsel, rn, NULL, true);
                ecpolicy_eager_reencode_done(db, now, rc == 0);
                settle_why = NULL;
                if (db->ec_cluster) {
                    uint32_t bk = 0;
                    uint64_t bo = 0;
                    ecpolicy_backlog(db, &bk, &bo);
                    cluster_backlog_set(db->tier_vol, bk, bo);
                }
                if (rc != TSDB_ERR_NOTFOUND)
                    return rc == 0;
            }
        }
    }
    /* a cluster leader settles whole keys (D21): as many parts as a marker may name, never the first 64 of a key */
    part *sel64[64], **sel = sel64;
    size_t cap = 64;
    if (db->ec_cluster) {
        if (!(sel = malloc(MK_FILES_MAX * sizeof *sel)))
            return false;
        cap = MK_FILES_MAX;
    }
    bool reserved = false;
    pthread_mutex_lock(&db->lock);
    size_t n = ecpolicy_pick_locked(db, now, &key, sel, cap);
    if (n && !(reserved = ecpolicy_eager_reserve(db, now))) {
        /* Eager per-minute cap reached by a concurrent worker. */
    } else {
        for (size_t i = 0; i < n; i++)
            sel[i]->settling = true; /* claim immediately under db->lock so sibling workers pick the next due key */
    }
    pthread_mutex_unlock(&db->lock);
    if (n && !reserved) {
        for (size_t i = 0; i < n; i++)
            part_unref(sel[i]);
        if (sel != sel64)
            free(sel);
        return false;
    }
    if (n)
        settle_wake_siblings(db);
    settle_deg_waiting = false;
    settle_why = NULL;
    int rc = n ? eng_settle_ex(db, key, sel, n, NULL, true) : 0;
    for (size_t i = 0; i < n; i++)
        part_unref(sel[i]);
    if (sel != sel64)
        free(sel);
    if (!n)
        return false;
    ecpolicy_eager_done(db, now, rc == 0);
    if (rc == 0 && !db->ec_cluster) {
        const tier_settings *cfg = db->tier ? tier_eng_settings(db) : NULL;
        if (cfg && cfg->from_tiers && cfg->young_high_pct > 0)
            tierfill_update(db, ecpolicy_sample_fill(db));
    }
    settle_why = NULL;
    if (db->ec_cluster) {
        uint32_t bk = 0;
        uint64_t bo = 0;
        ecpolicy_backlog(db, &bk, &bo);
        cluster_backlog_set(db->tier_vol, bk, bo);
    }
    return rc == 0;
}

static void *settle_main(void *arg)
{
    struct settle_warg *wa = arg;
    struct ecsettle_tier *st = wa->st;
    unsigned wid = wa->wid;
    mut_init();
#ifdef __linux__
    setpriority(PRIO_PROCESS, (id_t)syscall(SYS_gettid), 19); /* this thread only (D11) */
#endif
    pthread_mutex_lock(&st->mu);
    while (!st->stop) {
        bool any = false;
        size_t n = st->neng;
        size_t start = n ? (st->next_rr++ % n) : 0;
        for (size_t step = 0; !st->stop && step < n; step++) {
            if (st->neng == 0)
                break;
            size_t idx = (start + step) % st->neng;
            eng *db = st->engs[idx];
            struct ecsettle_eng *se = db->ecstate ? db->ecstate->settle : NULL;
            if (!se || atomic_load_explicit(&se->stopping, memory_order_acquire))
                continue;
            se->active++;
            pthread_mutex_unlock(&st->mu);
            bool did = settle_engine(db);
            pthread_mutex_lock(&st->mu);
            se->active--;
            if (se->active == 0 && atomic_load_explicit(&se->stopping, memory_order_acquire))
                pthread_cond_broadcast(&st->drain_cv);
            any |= did;
        }
        if (wid < 32u)
            st->round_mask |= 1u << wid;
        uint32_t all_mask = st->nworkers >= 32u ? ~0u : ((1u << st->nworkers) - 1u);
        if (all_mask && (st->round_mask & all_mask) == all_mask) {
            st->round_mask = 0;
            atomic_fetch_add(&settle_rounds, 1);
        }
        if (any || st->stop)
            continue;
        tsdb_cond_timedwait_ms(&st->cv, &st->mu, atomic_load(&settle_poll_ms));
    }
    pthread_mutex_unlock(&st->mu);
    return NULL;
}

static void tier_stop(struct ecsettle_tier *st)
{
    pthread_mutex_lock(&st->mu);
    while (st->stopping)
        pthread_cond_wait(&st->drain_cv, &st->mu);
    unsigned n = st->nworkers;
    if (n == 0) {
        pthread_mutex_unlock(&st->mu);
        return;
    }
    st->stopping = true;
    st->stop = true;
    pthread_cond_broadcast(&st->cv);
    pthread_mutex_unlock(&st->mu);
    for (unsigned i = 0; i < n; i++)
        pthread_join(st->th[i], NULL);
    pthread_mutex_lock(&st->mu);
    st->nworkers = 0;
    st->stopping = false;
    pthread_cond_broadcast(&st->drain_cv);
    pthread_mutex_unlock(&st->mu);
}

int ecsettle_tier_open(struct tier *t)
{
    EC_CALLED(EC_CALL_TIER_OPEN);
    struct ecsettle_tier *st = calloc(1, sizeof *st);
    if (!st)
        return TSDB_ERR_NOMEM;
    st->t = t;
    pthread_mutex_init(&st->mu, NULL);
    tsdb_cond_init_mono(&st->cv);
    pthread_cond_init(&st->drain_cv, NULL);
    t->settle = st;
    unsigned want = ecsettle_workers();
    /* Hold st->mu across thread creation so workers cannot read st->nworkers in settle_main before the final
     * count is published (and cannot prematurely complete a settle_rounds mask before all workers are spawned). */
    pthread_mutex_lock(&st->mu);
    for (unsigned i = 0; i < want; i++) {
        st->wargs[i] = (struct settle_warg){.st = st, .wid = i};
        if (tsdb_thread_create(&st->th[i], settle_main, &st->wargs[i]) != 0) {
            pthread_mutex_unlock(&st->mu);
            return TSDB_ERR_NOMEM; /* tier_put -> ecsettle_tier_close joins the i already-created workers */
        }
        st->nworkers = i + 1;
    }
    pthread_mutex_unlock(&st->mu);
    return 0;
}

void ecsettle_tier_quiesce(struct tier *t)
{
    EC_CALLED(EC_CALL_TIER_QUIESCE);
    if (t && t->settle)
        tier_stop(t->settle);
}

/* Lifetime rule: called only from the final tier_put() when no other thread holds a reference to `t` or can be
 * inside ecsettle_tier_quiesce()/tier_stop() — otherwise a concurrent tier_stop() waiter woken from drain_cv would
 * re-acquire st->mu after it is destroyed below. */
void ecsettle_tier_close(struct tier *t)
{
    EC_CALLED(EC_CALL_TIER_CLOSE);
    struct ecsettle_tier *st = t ? t->settle : NULL;
    if (!st)
        return;
    tier_stop(st);
    pthread_mutex_destroy(&st->mu);
    pthread_cond_destroy(&st->cv);
    pthread_cond_destroy(&st->drain_cv);
    free(st->engs);
    free(st);
    t->settle = NULL;
}

int ecsettle_eng_open(eng *db)
{
    EC_CALLED(EC_CALL_ENG_OPEN);
    struct ecsettle_eng *e = calloc(1, sizeof *e);
    if (!e)
        return TSDB_ERR_NOMEM;
    pthread_mutex_init(&e->pol.pmu, NULL);
    pthread_mutex_init(&e->deg.mu, NULL);
    db->ecstate->settle = e;
    eccold_mutant_init(); /* the TTL pass's planted bug (ttlsettling) before any settle ran */
    return 0;
}

void ecsettle_eng_ready(eng *db)
{
    struct ecsettle_tier *st = db->tier ? db->tier->settle : NULL;
    /* a cluster ec volume registers whatever its role now: settle_engine asks eccold_leader at every round (a writer
     * becomes a leader at eng_leader_attach, after its open, and a deposed one stops) */
    if (!st || !db->ecstate || !db->ecstate->settle || db->opt.read_only || db->opt.follow ||
        ((db->replica_req || db->cluster_req) && !db->ec_cluster))
        return;
    pthread_mutex_lock(&st->mu);
    if (st->neng == st->cap) {
        size_t cap = st->cap ? 2 * st->cap : 8;
        eng **a = realloc(st->engs, cap * sizeof *a);
        if (!a) { /* the engine is not settled: nothing else depends on it */
            pthread_mutex_unlock(&st->mu);
            fprintf(stderr, "tsdb: %s: out of memory: no settles for this volume until it is opened again\n", db->dir);
            return;
        }
        st->engs = a;
        st->cap = cap;
    }
    st->engs[st->neng++] = db;
    pthread_cond_broadcast(&st->cv);
    pthread_mutex_unlock(&st->mu);
}

void ecsettle_eng_stop(eng *db)
{
    if (db->ec_cluster)
        cluster_backlog_set(db->tier_vol, 0, 0);
    if (!db->ecstate || !db->ecstate->settle)
        return;
    struct ecsettle_eng *se = db->ecstate->settle;
    atomic_store_explicit(&se->stopping, true, memory_order_release);
    __atomic_store_n(&se->give_up, 1, __ATOMIC_RELEASE); /* a put that waits for a stripe member ends now */
    struct ecsettle_tier *st = db->tier ? db->tier->settle : NULL;
    if (!st)
        return;
    pthread_mutex_lock(&st->mu);
    for (size_t i = 0; i < st->neng; i++)
        if (st->engs[i] == db) {
            memmove(st->engs + i, st->engs + i + 1, (st->neng - i - 1) * sizeof *st->engs);
            st->neng--;
            break;
        }
    while (se->active > 0)
        pthread_cond_wait(&st->drain_cv, &st->mu);
    pthread_mutex_unlock(&st->mu);
}

void ecsettle_eng_close(eng *db)
{
    EC_CALLED(EC_CALL_ENG_CLOSE);
    if (!db->ecstate || !db->ecstate->settle)
        return;
    ecsettle_eng_stop(db);
    free(db->ecstate->settle->pol.seen);
    pthread_mutex_destroy(&db->ecstate->settle->pol.pmu);
    pthread_mutex_destroy(&db->ecstate->settle->deg.mu);
    free(db->ecstate->settle);
    db->ecstate->settle = NULL;
}
