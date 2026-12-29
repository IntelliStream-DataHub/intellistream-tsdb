/* SPDX-License-Identifier: AGPL-3.0-only */
#ifndef TSDB_INTERNAL_H
#define TSDB_INTERNAL_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "tsdb.h"
#include "cvol.h"

/* One storage directory (a volume). The public tsdb (volumes.c) routes to these. */
typedef struct eng eng;

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#define ZSTD_STATIC_LINKING_ONLY /* ZSTD_f_zstd1_magicless: stable since zstd 1.3, still in the experimental API */
#include <zstd.h>

#include "compat.h" /* macOS shims; nothing on Linux */
#include "marker.h" /* WAL marker payloads (format 9) */
#include "lossy.h"  /* Per-volume opt-in lossy compression catalog (LOSSY) */

#include "levels.h" /* before the declarations: renames them in a per-CPU-level compile */

#define LIKELY(x) __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)
#define MIN(a, b) ((a) < (b) ? (a) : (b))
#define MAX(a, b) ((a) > (b) ? (a) : (b))

/* 3: checksummed part header and footer, WAL records and dictionary records;
 * 4: time-weighted statistics in granule entries (136 bytes), range tombstones
 * between the index and the footer; 5: the spread (m2 or the sum of squares) in
 * granule entries (160 bytes), tombstones as in 4; 6: a 7-bit codec kind in block headers; 7: partition
 * classes (a partition key is 4 x its first base partition + its class, CLASSES holds each series' class
 * history) and zstd frames without magic number or content size, and the granule index bit-packed (gindex.c),
 * its length in the footer (64 bytes); 8: 64-bit series ids (volume + 1) << 32 | local, no CATALOG, each
 * directory's META says which volume it is ("volume=N"; the files inside a volume are as in 7); 9: the WAL record
 * has a 32-byte header with fno and commit_ms, and markers (docs/design-cdc.md 2.1), the part header 48 bytes (the
 * position range fno_lo/fno_hi and written_ms), each volume an FNO file (the durable bound of the numbers, fno.c),
 * META may say requires=; 10: columnar WAL records (WAL_KIND_COL) and the F64_FOR flag in
 * BLK_F64_DECIMAL blocks (a 0.10.x binary cut the first as a torn tail: the number makes it refuse the database
 * instead). The files are otherwise those of 9; a part written by this release says FORMAT_VERSION in its header and
 * footer. Databases of older versions are refused: export with the release that wrote them and import here.
 * 11: BLK_INT_FOR, BLK_BOOL_PACK, BLK_TS_FOR_BP, dividing scales, and 6-bit codec kind; 12: BLK_QUANT_STEP (kind 21,
 * lossless arbitrary-step integer-grid / constant-slope-RLE float32/float64 block codec for Option B lossy);
 * 13: summary granules (GT_SUMMARY, exact 64-bit summary end-row and last-non-null index fields GF_SFIRST..GF_SLNNVAL). */
#define FORMAT_VERSION 13
#ifdef TSDB_TEST_BUMP_FORMAT_DISK
#if !defined(TSDB_TEST_HOOKS) || defined(RELEASE) || defined(TSDB_RELEASE)
#error "TSDB_TEST_BUMP_FORMAT_DISK must not be enabled in release builds"
#endif
enum { FORMAT_VERSION_BUMPED = FORMAT_VERSION + 1 };
#undef FORMAT_VERSION
# define FORMAT_VERSION FORMAT_VERSION_BUMPED
#endif
#define EXPORT_ONLY_FORMAT_VERSION 9 /* 0.10.x's: refused at open, named in the message (export) */
/* Planted mutations: a test sets eng_test_mutant (tests link the engine) and must then fail, to show that it
 * catches the bug; nothing in the library or the server ever sets it. */
enum { MUT_NONE = 0, MUT_FNO_MANIFEST_ONLY, MUT_FNO_REUSE, MUT_MARKER_ROWS, MUT_FNO_NOSYNC, MUT_FEED_NOSEAL, MUT_FEED_LATEFLOOR,
       MUT_FLUSH_NOCLOSE, MUT_WALSYNC_FROM_ZERO,
       MUT_REPLICA_APPLY_ALL, MUT_REPLICA_ACK_UNSYNCED, MUT_REPLICA_KEEP_CUT, MUT_REPLICA_NO_FLOOR, MUT_REPLICA_WALL_CLOCK, MUT_REPLICA_NO_POS,
       MUT_REPLICA_NO_OPEN_SYNC, MUT_REPLICA_NO_GAP_CHECK, MUT_REPLICA_NO_LEFTOVER_DROP, MUT_REPLICA_GAP_BY_SEQ, MUT_REPLICA_GAP_NO_KEPT, MUT_REPLICA_NO_TORN_CUT, MUT_REPLICA_NO_FLOOR_CHECK,
       MUT_REPLICA_NO_DURABLE_GATE, MUT_REPLICA_NO_APPLY_CONTIG, MUT_REPLICA_NO_SEALED_RULE, MUT_REPLICA_NO_ROT_SYNC,
       MUT_REPLICA_NO_CUT_GEN, MUT_REPLICA_NO_CUT_SYNC, MUT_REPLICA_NO_CUT_DIRSYNC, MUT_REPLICA_NO_REPLAY_SKIP,
       MUT_REPLICA_NO_NOW_MARKER, MUT_REPLICA_COMMIT_CLOCK, MUT_REPLICA_EARLY_SEAL,
       MUT_REPLICA_NO_STAGE_HOLD, MUT_REPLICA_CUT_NO_HOLD, MUT_REPLICA_NO_COMMIT_FLUSH, MUT_REPLICA_NO_DONE_SKIP, MUT_REPLICA_KEEP_STAGED,
       MUT_REPLICA_NO_DROP_SKIP, MUT_REPLICA_NO_DROP_FLUSH, MUT_REPLICA_NO_STAGE_SYNC,
       MUT_REPLICA_PROMOTE_UNAPPLIED, MUT_REPLICA_PROMOTE_KEEP_SEGS, MUT_REPLICA_EPOCH_SEG, MUT_REPLICA_EPOCH_UNSTAGED,
       MUT_REPLICA_NO_DROP_SERIAL, MUT_REPLICA_STAGE_TRUNC, MUT_REPLICA_COLD_NO_STAGE, MUT_REPLICA_COLD_KEY_ANY, MUT_REPLICA_COLD_NAME_ANY, MUT_LEADER_PPOS_STALE,
       MUT_REPLICA_NO_STAGE_ORPHANS,
       MUT_LEADER_VISIBLE_DURABLE, MUT_LEADER_FLUSH_UNCOMMITTED, MUT_LEADER_DEPOSE_FAILS, MUT_LEADER_ADMIT_AFTER,
       MUT_LEADER_BYTES_AFTER_SYNC, MUT_LEADER_MARKER_RC, MUT_LEADER_GATE_NOHOOK,
       MUT_LEADER_NO_SYNCED, MUT_LEADER_DICT_EARLY, MUT_REPLICA_CLASS_MAX, MUT_LEADER_WTAIL_LOCAL,
       MUT_REPLICA_NO_CLASS_PURGE, MUT_LEADER_CLASS_MARKER_LATE, MUT_LEADER_NO_WTAIL_FROM, MUT_LEADER_MARKERS_SPLIT,
       MUT_DROPPED_GLOBAL, MUT_WTAIL_NOCAP, MUT_WTAIL_FOLD_ALL, MUT_LEADER_NO_CUTOFF, MUT_LEADER_ZERO_RATE, MUT_LEADER_NO_RAISE_FROM,
       MUT_LEADER_PRUNE_OFF1, MUT_REPLICA_FRESH_UNCHECKED,
       MUT_REPLICA_RS_COMMITTED_TRUE, MUT_REPLICA_RS_COMMITTED_FALSE, MUT_REPLICA_DROP_NO_SAVE,
       MUT_LEADER_CLOSE_FLUSH, MUT_LEADER_NO_RSTATE, MUT_LEADER_CLOSE_WAIT, MUT_LEADER_KEEP_IGNORED,
       MUT_LEADER_NO_HARDLINK, MUT_PROMOTE_NO_CARRY, MUT_KEPT_REPLAYED, MUT_LEADER_KEPT_NOSAVE,
       MUT_LEADER_READ_NO_GAP, MUT_LEADER_READ_CURSOR_ANY, MUT_LEADER_READ_TAILOK_SEALED,
       MUT_LEADER_READ_NOTFOUND_SEALED, MUT_LEADER_NO_SWEEP, MUT_LEADER_B0_OFF,
       MUT_REPLICA_APPLY_HOLDS_MU, MUT_REPLICA_PREP_NO_CUT_GEN, MUT_LEADER_DROP_UNHELD,
       MUT_LEADER_LINK_BY_NAME, MUT_LEADER_RS_NO_PRUNE, MUT_LEADER_RS_PRUNE_ALL, MUT_LEADER_NOTE_LATE,
       MUT_REPLICA_ROWS_HOLD_MU, MUT_REPLICA_PROMOTE_NO_APPLY_MU, MUT_REPLICA_APPLY_SPLIT,
       MUT_REPLICA_WALSEQ_UNLOCKED, MUT_REPLICA_CUT_WALSEQ_UNLOCKED,
       MUT_LEADER_SWITCH_UNATTACHED, MUT_REPLICA_KEEP_FLOOR, MUT_REPLICA_DROP_APPLIED_FILES,
       MUT_LEADER_FRESH_UNATTACHED, MUT_LEADER_LINK_NOSYNC, MUT_JR_BARGE,
       MUT_REPLAY_KEPT_EARLY, MUT_REPLAY_START_LOG, MUT_REPLAY_START_HIGH, MUT_REPLAY_START_UNSAVED,
       MUT_REPLAY_LEAD_NOFLOOR, MUT_REPLAY_OPEN_NONE, MUT_REPLAY_OPEN_NOFLOOR,
       MUT_REPLICA_WTAIL_REMOVED, MUT_WTAIL_FOLD_MIN, MUT_WTAIL_FOLD_NEWER, MUT_WTAIL_FOLD_DROP_OLD,
       MUT_WTAIL_SORT_NO_MAX, MUT_REPLICA_OPEN_DROP_FLUSH, MUT_REPLICA_DROP_LATE_SAVE,
       MUT_CLOCK_NOLOAD, MUT_CLOCK_NOSYNC, MUT_CLOCK_LOWER, MUT_CLOCK_NOCLAMP, MUT_CLOCK_LEADONFLOOR,
       MUT_CLOCK_NOHEADROOM, MUT_CLOCK_FATAL, MUT_CLOCK_NOEXACT, MUT_CLOCK_NOFAILOVERCLAMP,
       MUT_CLOCK_FAILOVERDRIFT,
       MUT_RELOG_NEWSEG, MUT_RELOG_NOSYNC, MUT_RELOG_NODIRSYNC, MUT_RELOG_NOEND, MUT_RELOG_NOFINISH, MUT_RELOG_KEEPOPEN,
       MUT_RELOG_NOENDSYNC, MUT_RELOG_REFUSED, MUT_RELOG_NOSESS, MUT_RELOG_LATEDICTS, MUT_RELOG_KEEPFWAL,
       MUT_RELOG_NOFIRST, MUT_RELOG_OLDSESS, MUT_RELOG_SESSFIRST, MUT_RELOG_DIRECT, MUT_RELOG_CACHED, MUT_RELOG_DROPBAD,
       MUT_RELOG_SESSBAD, MUT_RELOG_SESSGONE, MUT_RELOG_ONCE,
       MUT_HALT_FLUSH, MUT_HALT_NOSAVE, MUT_HALT_RESUME, MUT_SEAL_FORGET,
       MUT_REPLICA_DOING_NO_SAVE, MUT_REPLICA_DOING_NO_CLEAR, MUT_REPLICA_DOING_NO_DIRSYNC, MUT_REPLICA_DOING_FIRST,
       MUT_FLOOR_NOBLOCK, MUT_FLOOR_NOSEQ, MUT_FLOOR_NOLOAD, MUT_FLOOR_NOBELT, MUT_FLOOR_NONAMES, MUT_FLOOR_NOREOPEN,
       MUT_FLOOR_NOOPEN, MUT_FLOOR_ONESLOT, MUT_FLOOR_EARLYPURGE, MUT_FLOOR_EARLYREADY, MUT_FLOOR_OFFONE,
       MUT_FLOOR_CLOSESEQ, MUT_FLOOR_NOMARKER, MUT_FLOOR_FARSLOT, MUT_FLOOR_KEEPNEWEST,
       MUT_FLOOR_ONECOPY, MUT_FLOOR_AFTERFAIL, MUT_FLOOR_MARKERALONE, MUT_FLOOR_BEHIND, MUT_SWAP_OLDSETTLED, MUT_SWAP_OLDNOSYNC,
       MUT_LEADER_NAME_PID, MUT_REPLICA_CUT_SHARED, MUT_REPLICA_APPLY_SHARED, MUT_REPLICA_OPEN_SHARED,
       MUT_REPLICA_STAGE_UNSEEN, MUT_LEADER_DROP_SHARED, MUT_LEADER_DROP_PENDING, MUT_LEADER_RELINK,
       MUT_REPLICA_STAGE_STALE, MUT_LEADER_PEND_LATE, MUT_LEADER_POS_LEFT, MUT_LEADER_MARKED_GOES_ON,
       MUT_LEADER_MARKED_RC, MUT_LEADER_PREPARE_LATE, MUT_SPLIT_REFUSED, MUT_MANIFEST_RC,
       MUT_LEADER_ONE_POINT, MUT_LEADER_ANSWER_HELD, MUT_LEADER_BATCH_ANSWER, MUT_LEADER_SEEN_HELD,
       MUT_LEADER_SALVAGE_ANSWER, MUT_LEADER_UNLOGGED_OK,
       MUT_LEADER_KEPT_UNPUB, MUT_REPLICA_OPEN_SKIP_CM, MUT_LEADER_DROP_FLUSH_RC, MUT_LEADER_COMMIT_SYNC_RC };
extern int eng_test_mutant;
/* tests: the next allocation of this step (TF_*; TF_NONE: none) of an operation of engine eng_test_fail_db fails, once.
 * The engine is named because a harness applies a leader's records to a replica on the leader's own thread. Set the
 * engine before the step. */
enum { TF_NONE = 0, TF_DROP_RETIRE, TF_DROP_FLUSH, TF_CLASS_RECORDS, TF_DELETE_PUBLISH, TF_RETENTION_TABLE, TF_MANIFEST };
extern atomic_int eng_test_fail_step;
extern const struct eng *eng_test_fail_db;
bool eng_test_fails(const struct eng *db, int step);
extern int (*eng_test_retire_fail)(const char *name); /* memtable.c: a test plants a failed unlink/rename */
extern int eng_test_flusher_fail; /* db.c: tests: the next n flusher thread starts fail */
extern int eng_test_walsync_fail; /* db.c: tests: the next n walsync thread starts fail */
extern bool eng_test_close_nosave; /* volumes.c: tests: tsdb_close leaves an engine whose reopen failed as a kill would. A
                                    * switch of its own, as eng_test_mutant is read by the engine's threads meanwhile. */
#define MAX_GRANULE_ROWS 65536
#define MAX_MERGE_PARTS 100
#define PARTS_TO_DELAY_INSERT 300  /* per partition, like parts_to_delay_insert */
#define PARTS_TO_THROW_INSERT 3000 /* per partition hard cap: refuse inserts before writing (TSDB_ERR_UNAVAILABLE) */

/* A block's zstd frame has neither the magic number nor the content size (format 7): the block header holds the
 * inner length already. -7 bytes per block. Inline, so each CPU level of the codecs has its own copy. */
static inline size_t zstd_pack(ZSTD_CCtx *z, void *dst, size_t cap, const void *src, size_t len, int level)
{
    ZSTD_CCtx_setParameter(z, ZSTD_c_compressionLevel, level);
    return ZSTD_compress2(z, dst, cap, src, len);
}
static inline uint32_t load32(const void *p) { uint32_t v; memcpy(&v, p, 4); return v; }
static inline void store32(void *p, uint32_t v) { memcpy(p, &v, 4); }

static inline int64_t floor_div(int64_t a, int64_t b) /* b > 0 */
{
    int64_t q = a / b;
    return (a % b < 0) ? q - 1 : q;
}

static inline int64_t sat_add(int64_t a, int64_t b)
{
    int64_t r;
    return __builtin_add_overflow(a, b, &r) ? (b > 0 ? INT64_MAX : INT64_MIN) : r;
}

static inline int64_t sat_mul(int64_t a, int64_t b)
{
    int64_t r;
    return __builtin_mul_overflow(a, b, &r) ? (((a < 0) != (b < 0)) ? INT64_MIN : INT64_MAX) : r;
}

/* ---- value types (values.c) ----
 * Values travel through the engine in slots of type_width(type) bytes:
 * float32 bits, uint32 0/1 for bool, uint32 codes for state (4 bytes);
 * float64 bits and int64 (8 bytes). A null is a reserved value per type. */
#define NTYPES 6
#define NULL_F32 TSDB_NULL_F32_BITS
#define NULL_F64 TSDB_NULL_F64_BITS
#define NULL_I64 INT64_MIN
#define NULL_BOOL 2u
#define NULL_STATE 0u

static inline size_t type_width(int t) { return t == TSDB_FLOAT64 || t == TSDB_INT64 || t == TSDB_COUNTER ? 8 : 4; }
static inline bool type_valid(int t) { return t >= TSDB_FLOAT32 && t <= TSDB_COUNTER; }
static inline bool type_is_int(int t)
{
    return t == TSDB_INT64 || t == TSDB_BOOL || t == TSDB_STATE || t == TSDB_COUNTER;
}
/* the null of type t as slot bits (zero-extended for 4-byte types) */
static inline uint64_t type_null(int t)
{
    switch (t) {
    case TSDB_FLOAT32: return NULL_F32;
    case TSDB_FLOAT64: return NULL_F64;
    case TSDB_INT64:
    case TSDB_COUNTER: return (uint64_t)NULL_I64;
    case TSDB_BOOL: return NULL_BOOL;
    default: return NULL_STATE;
    }
}

typedef enum ts_mode {
    TS_MODE_DUP = 0,     /* default: allow duplicate same-ms rows in insertion order */
    TS_MODE_UNIQUE = 1,  /* TSDB_SERIES_UNIQUE_TS: last-write-wins at same ms */
    TS_MODE_COUNTER = 2, /* TSDB_COUNTER: coalesce same-ms int64 deltas by summing */
} ts_mode;

static inline bool series_flags_valid(int type, uint32_t flags)
{
    if (flags & ~(uint32_t)TSDB_SERIES_UNIQUE_TS)
        return false;
    if (type == TSDB_COUNTER && (flags & TSDB_SERIES_UNIQUE_TS))
        return false;
    return true;
}

static inline ts_mode series_ts_mode(int type, uint32_t flags)
{
    if (type == TSDB_COUNTER)
        return TS_MODE_COUNTER;
    return (flags & TSDB_SERIES_UNIQUE_TS) ? TS_MODE_UNIQUE : TS_MODE_DUP;
}

/* Signed 64-bit saturating sum clamped to [INT64_MIN + 1, INT64_MAX] so it never becomes NULL_I64. */
static inline int64_t counter_add_sat(int64_t a, int64_t b)
{
    int64_t r;
    if (__builtin_add_overflow(a, b, &r))
        return b > 0 ? INT64_MAX : INT64_MIN + 1;
    return r == NULL_I64 ? INT64_MIN + 1 : r;
}

static inline uint64_t counter_slot_add(uint64_t a, uint64_t b)
{
    if (a == (uint64_t)NULL_I64)
        return b;
    if (b == (uint64_t)NULL_I64)
        return a;
    return (uint64_t)counter_add_sat((int64_t)a, (int64_t)b);
}
/* slot i of v (width w) as zero-extended bits */
static inline uint64_t slot_get(const void *v, size_t w, size_t i)
{
    if (w == 4) {
        uint32_t x;
        memcpy(&x, (const uint8_t *)v + 4 * i, 4);
        return x;
    }
    uint64_t x;
    memcpy(&x, (const uint8_t *)v + 8 * i, 8);
    return x;
}
static inline void slot_put(void *v, size_t w, size_t i, uint64_t x)
{
    if (w == 4) {
        uint32_t y = (uint32_t)x;
        memcpy((uint8_t *)v + 4 * i, &y, 4);
    } else {
        memcpy((uint8_t *)v + 8 * i, &x, 8);
    }
}

/* ---- query statistics (volumes.c) ----
 * Counters of the query a thread works for: the thread that called the query
 * and, while they help it, the pool's workers. NULL elsewhere (merges). */
typedef struct qstats {
    atomic_uint_fast64_t rows_decoded, rows_from_stats, memtable_rows, bytes_read, young_bytes_read;
    atomic_uint_fast64_t parts, granules, granules_from_stats;
    atomic_uint_fast64_t rows_from_summary, granules_from_summary;
    atomic_uint_fast64_t lossy_abs_bits, lossy_rel_bits, lossy_flags;
    bool unshared; /* thread-private worker accumulator: avoids lock xadd on every granule */
} qstats;
extern __thread qstats *cur_qstats;
extern __thread bool cur_qstats_probe; /* true during internal timestamp probes (A4d): never note lossy bounds */
extern __thread uint32_t cur_qopt_flags; /* TSDB_QOPT_* for the calling thread's active query */
extern __thread const tsdb_value_filter *cur_vfilter; /* its tsdb_query_opts.filter, NULL without one */
static inline void qstats_max_double(atomic_uint_fast64_t *slot, double v, bool unshared)
{
    if (!(v > 0.0))
        return;
    uint64_t want;
    memcpy(&want, &v, 8);
    uint64_t cur = atomic_load_explicit(slot, memory_order_relaxed);
    if (unshared) {
        double cd;
        memcpy(&cd, &cur, 8);
        if (v > cd)
            atomic_store_explicit(slot, want, memory_order_relaxed);
        return;
    }
    for (;;) {
        double cd;
        memcpy(&cd, &cur, 8);
        if (!(v > cd))
            return;
        if (atomic_compare_exchange_weak_explicit(slot, &cur, want, memory_order_relaxed, memory_order_relaxed))
            return;
    }
}
static inline void qstats_note_lossy(qstats *q, double abs_e, double rel_e, uint32_t fl)
{
    if (!q || !fl)
        return;
    if (abs_e > 0.0)
        qstats_max_double(&q->lossy_abs_bits, abs_e, q->unshared);
    if (rel_e > 0.0)
        qstats_max_double(&q->lossy_rel_bits, rel_e, q->unshared);
    if (q->unshared)
        atomic_store_explicit(&q->lossy_flags, atomic_load_explicit(&q->lossy_flags, memory_order_relaxed) | fl,
                              memory_order_relaxed);
    else
        atomic_fetch_or_explicit(&q->lossy_flags, fl, memory_order_relaxed);
}
#define QS_ADD(field, v)                                                                     \
    do {                                                                                     \
        qstats *q_ = cur_qstats;                                                             \
        if (q_) {                                                                            \
            uint64_t v_ = (uint64_t)(v);                                                     \
            if (q_->unshared)                                                                \
                atomic_store_explicit(&q_->field,                                            \
                                      atomic_load_explicit(&q_->field, memory_order_relaxed) \
                                          + v_,                                              \
                                      memory_order_relaxed);                                 \
            else                                                                             \
                atomic_fetch_add_explicit(&q_->field, v_, memory_order_relaxed);             \
        }                                                                                    \
    } while (0)
static inline void qstats_fold(qstats *dst, const qstats *src)
{
    uint64_t v;
    if ((v = atomic_load_explicit(&src->rows_decoded, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->rows_decoded, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->rows_from_stats, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->rows_from_stats, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->memtable_rows, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->memtable_rows, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->bytes_read, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->bytes_read, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->young_bytes_read, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->young_bytes_read, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->parts, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->parts, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->granules, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->granules, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->granules_from_stats, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->granules_from_stats, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->rows_from_summary, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->rows_from_summary, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->granules_from_summary, memory_order_relaxed)))
        atomic_fetch_add_explicit(&dst->granules_from_summary, v, memory_order_relaxed);
    if ((v = atomic_load_explicit(&src->lossy_flags, memory_order_relaxed))) {
        double a = 0.0, r = 0.0;
        uint64_t ab = atomic_load_explicit(&src->lossy_abs_bits, memory_order_relaxed);
        uint64_t rb = atomic_load_explicit(&src->lossy_rel_bits, memory_order_relaxed);
        memcpy(&a, &ab, 8);
        memcpy(&r, &rb, 8);
        qstats_note_lossy(dst, a, r, (uint32_t)v);
    }
}

/* ---- hashing (xxhash64) ---- */
uint64_t xxh64(const void *data, size_t len, uint64_t seed);

/* ---- codecs ---- */
#define BLK_DD 1      /* DoubleDelta over int64 */
#define BLK_GORILLA 2 /* Gorilla over float32 */
#define BLK_DECIMAL 3 /* float32 that are exact decimals: scaled integer deltas */
#define BLK_CHIMP 4     /* Chimp over float32 */
#define BLK_DELTA32 5   /* delta of the float32 bit patterns */
#define BLK_BYTESPLIT 6 /* byte stream split of float32 */
#define BLK_TS_DELTA 7  /* int64 deltas, frame of reference */
#define BLK_TS_GRID 8   /* int64 residuals from a regular grid (clock jitter) */
#define BLK_ALPRD 9     /* float32 or float64 split into dictionary-coded high bits and packed low bits */
#define BLK_DECIMAL_BP 10 /* fixed-point integers, bit-packed zigzag deltas */
#define BLK_F64_DECIMAL 11 /* float64 that are exact decimals: integers as in BLK_INT */
#define BLK_XOR64 12       /* Gorilla over float64 */
#define BLK_BYTESPLIT64 13 /* byte stream split of float64 */
#define BLK_INT 14         /* int64: zigzag deltas bit-packed per 1024 values */
#define BLK_DELTA_BP 15    /* float32 or float64: zigzag deltas of the bit patterns, bit-packed per 1024 */
#define BLK_DICT 16        /* float32 or float64: sorted distinct values, ranks as bit-packed zigzag deltas */
#define BLK_F32_WIDE 17    /* float64 that are all float32 values: a float32 block (never ZSTD-wrapped itself) */
#define BLK_INT_FOR 18     /* int64: per-vector FOR (delta or direct), 0..64-bit packed, optional PFOR exceptions */
#define BLK_BOOL_PACK 19   /* bool/state (uint32): per-vector direct bit-pack or RLE */
#define BLK_TS_FOR_BP 20   /* int64 timestamps: per-vector bit-packed grid or delta residuals */
#define BLK_QUANT_STEP 21  /* float32/float64: lossless arbitrary-step grid (delta-1 or constant-slope RLE) */
/* A kind names the transform; the series' type gives the width where both exist (BLK_ALPRD, BLK_DELTA_BP,
 * BLK_DICT). The header byte holds the kind in its low 7 bits (format 6; 4 bits before). */
#define BLK_KIND_MASK 0x7f
#define BLK_ZSTD 0x80 /* the transform output is additionally ZSTD compressed */
#define BLK_SLACK 32  /* decoders may read up to this many bytes past a block */

/* What ZSTD must save of `inner` transform bytes for a block to keep it, since decoding costs too: 1/8 for timestamp
 * blocks, 1/32 for value blocks. Every query that reads rows decodes the timestamps, and the timestamp blocks ZSTD
 * shrank by 1/32 to 1/8 (jittered clocks) were 0.65% of the bytes but 17-22% of a minute-bucket query on one thread
 * (the user's decision, 2026-11-02). Integer arithmetic on the kind: every CPU level keeps the same blocks. */
static inline size_t blk_zstd_min_saving(int kind, size_t inner)
{
    bool ts = kind == BLK_DD || kind == BLK_TS_DELTA || kind == BLK_TS_GRID || kind == BLK_TS_FOR_BP;
    return inner / (ts ? 8 : 32);
}

typedef struct codec_ctx {
    struct codec_ctx *next; /* free list in eng */
    ZSTD_CCtx *cctx;
    ZSTD_DCtx *dctx;
    uint8_t *scratch;
    size_t scratch_cap;
    uint8_t *alt; /* candidate block while choosing a value encoding */
    size_t alt_cap;
    uint8_t *work; /* fixed point's integers and the dictionary's table of them (fixed_or_dict) */
    size_t work_cap;
    uint8_t *narrow; /* float64 values as float32 (BLK_F32_WIDE), both ways */
    size_t narrow_cap;
    int effort; /* CODEC_FAST or CODEC_MERGE, an input of AUTO like the values: the part writer sets it */
    double lossy_hint_e; /* > 0 for QUANT_BOUND series: try lossless BLK_QUANT_STEP candidates derived from e */
} codec_ctx;

#include "quant.h"

/* How hard AUTO looks. Inserts and memtable flushes write CODEC_FAST: the candidates that pay for themselves
 * at insert speed. Merges re-encode every row they write (granules of parts no merge has written yet included,
 * see merge_parts) and add the candidates that cost several times the encode: the dictionary. Decoding does
 * not depend on it; the same values and effort give the same bytes on every CPU level. */
#define CODEC_FAST 0
#define CODEC_MERGE 1

size_t dd_bound(size_t n);
size_t gorilla_bound(size_t n);
size_t dd_encode(const int64_t *in, size_t n, uint8_t *out);
int dd_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
int dd_decode_sorted(const uint8_t *in, size_t len, size_t n, int64_t *out);
int dd_decode_nondec(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t gorilla_encode(const uint32_t *in, size_t n, uint8_t *out);
int gorilla_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t chimp_bound(size_t n);
size_t chimp_encode(const uint32_t *in, size_t n, uint8_t *out);
int chimp_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t chimp128_bound(size_t n);
size_t chimp128_encode(const uint32_t *in, size_t n, uint8_t *out);
int chimp128_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t patas_bound(size_t n);
size_t patas_encode(const uint32_t *in, size_t n, uint8_t *out);
int patas_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t delta32_encode(const uint32_t *in, size_t n, uint8_t *out);
int delta32_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t delta_bp32_bound(size_t n);
size_t delta_bp32_encode(const uint32_t *in, size_t n, uint8_t *out);
int delta_bp32_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t bytesplit_encode(const uint32_t *in, size_t n, uint8_t *out);
int bytesplit_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t tsfor_bound(size_t n);
size_t ts_grid_encode(const int64_t *ts, size_t n, uint8_t *out);
int ts_grid_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_grid_decode_sorted(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_grid_decode_nondec(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t ts_delta_encode(const int64_t *ts, size_t n, uint8_t *out);
int ts_delta_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_delta_decode_sorted(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_delta_decode_nondec(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t ts_for_bp_bound(size_t n);
size_t ts_for_bp_encode(const int64_t *ts, size_t n, uint8_t *out);
int ts_for_bp_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_for_bp_decode_sorted(const uint8_t *in, size_t len, size_t n, int64_t *out);
int ts_for_bp_decode_nondec(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t decimal_bp_bound(size_t n);
size_t decimal_bp_encode(const float *in, size_t n, uint8_t *out);
int decimal_bp_decode(const uint8_t *in, size_t len, size_t n, float *out);
size_t alp_bound(size_t n);
size_t alp_encode(const float *in, size_t n, uint8_t *out); /* 0 if the values are not decimal-like */
int alp_decode(const uint8_t *in, size_t len, size_t n, float *out);
size_t alprd_bound(size_t n);
size_t alprd_encode(const uint32_t *in, size_t n, uint8_t *out);
int alprd_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t alprd64_bound(size_t n);
size_t alprd64_encode(const uint64_t *in, size_t n, uint8_t *out);
int alprd64_decode(const uint8_t *in, size_t len, size_t n, uint64_t *out);
size_t decimal_bound(size_t n);
size_t decimal_encode(const float *in, size_t n, uint8_t *out); /* 0 if not applicable */
int decimal_decode(const uint8_t *in, size_t len, size_t n, float *out);

codec_ctx *codec_new(void);
void codec_free(codec_ctx *c);
size_t block_bound(size_t n);
size_t block_encode_ts(codec_ctx *c, int level, const int64_t *ts, size_t n, uint8_t *out);
/* Both return 0 when out of memory. */
/* value_codec: TSDB_VALUES_*, or VALUES_FIXED_ONLY for compact fixed point (16 bits a value at most) or nothing */
#define VALUES_FIXED_ONLY (-1)
size_t block_encode_f32(codec_ctx *c, int level, int value_codec, const float *v, size_t n, uint8_t *out);
int block_decode_ts(codec_ctx *c, const uint8_t *blk, size_t len, size_t n, int64_t *out);
int block_decode_ts_sorted(codec_ctx *c, const uint8_t *blk, size_t len, size_t n, int64_t *out);
int block_decode_ts_nondec(codec_ctx *c, const uint8_t *blk, size_t len, size_t n, int64_t *out);
int block_decode_f32(codec_ctx *c, const uint8_t *blk, size_t len, size_t n, float *out);
/* any value type, in slots of type_width(type) (codec_typed.c) */
size_t block_encode_vals(codec_ctx *c, int level, int value_codec, int type, const void *v, size_t n, uint8_t *out);
int block_decode_vals(codec_ctx *c, int type, const uint8_t *blk, size_t len, size_t n, void *out);
/* shared by the codec files */
int codec_scratch_reserve(codec_ctx *c, size_t need);
size_t block_wrap(codec_ctx *c, int level, int kind, size_t inner, uint8_t *out);
size_t block_wrap_src(codec_ctx *c, int level, int kind, const uint8_t *src, size_t inner, uint8_t *out);
int codec_alt_reserve(codec_ctx *c, size_t need);
int codec_work_reserve(codec_ctx *c, size_t need);
/* a block's transform kind and its (decompressed) transform bytes */
int block_open(codec_ctx *c, const uint8_t *blk, size_t len, size_t n, int *kind, const uint8_t **p, size_t *plen);
/* AUTO's choice among transforms (codec_typed.c): enc encodes n values with one kind, 0 if not applicable */
typedef size_t (*codec_kind_fn)(int kind, const void *v, size_t n, uint8_t *out);
size_t auto_pick(codec_ctx *c, int level, const int *kinds, size_t nk, codec_kind_fn enc, const void *v, size_t n,
                 size_t width, int pre_kind, size_t pre_inner, size_t have, double all_bits, double surprise,
                 uint8_t *out);
size_t dict_block(codec_ctx *c, int level, const void *v, size_t n, int width, uint8_t *out);
size_t int_bp_bound(size_t n);
size_t dict_bound(size_t n);
size_t dict_encode(const void *v, size_t n, int width, uint8_t *out);
int dict_decode(const uint8_t *in, size_t len, size_t n, int width, void *out);
#define DICT_SPAN 65536 /* fixed point whose integers span more goes without a dictionary */
#define DICT_WORK(n) (16 * (size_t)(n) / 8 + 8 * (size_t)(n) + 2 * (size_t)DICT_SPAN + 16) /* c->work: fixed_or_dict */
/* q: the integers of pre_kind's fixed point, one per value (NULL if not kept), nexc of them exceptions */
size_t fixed_or_dict(codec_ctx *c, int level, int pre_kind, size_t pre_inner, const int64_t *q, size_t nexc,
                     const void *v, size_t n, int width, uint8_t *out);
/* as decimal_bp_encode / f64_decimal_encode, keeping the integers in keep[n] (its exceptions in *nexc) */
size_t decimal_bp_encode_keep(const float *in, size_t n, uint8_t *out, int64_t *keep, size_t *nexc);
size_t f64_decimal_encode_keep(const double *in, size_t n, uint8_t *out, int64_t *keep, size_t *nexc);
size_t int_bp_encode(const int64_t *in, size_t n, uint8_t *out);
int int_bp_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t int_for_bound(size_t n);
size_t int_for_encode(const int64_t *in, size_t n, uint8_t *out);
int int_for_decode(const uint8_t *in, size_t len, size_t n, int64_t *out);
size_t bool_pack_bound(size_t n);
size_t bool_pack_encode(const uint32_t *in, size_t n, uint8_t *out);
int bool_pack_decode(const uint8_t *in, size_t len, size_t n, uint32_t *out);
size_t f64_decimal_bound(size_t n);
size_t f64_decimal_encode(const double *in, size_t n, uint8_t *out); /* 0 if not decimal */
int f64_decimal_decode(const uint8_t *in, size_t len, size_t n, double *out);
size_t xor64_bound(size_t n);
size_t xor64_encode(const uint64_t *in, size_t n, uint8_t *out);
int xor64_decode(const uint8_t *in, size_t len, size_t n, uint64_t *out);
size_t delta_bp64_bound(size_t n);
size_t delta_bp64_encode(const uint64_t *in, size_t n, uint8_t *out);
int delta_bp64_decode(const uint8_t *in, size_t len, size_t n, uint64_t *out);

/* ---- SIMD kernels (simd.c), dispatched once at startup ---- */
/* The statistics of one bucket. Only the half of the type is in use: buckets
 * of tiny intervals are many, so the state stays small.
 *
 * The spread (variance, standard deviation) of floats is kept in the stable
 * form: m2, the sum of squared deviations from the mean (sum / count). A run
 * of values gets its m2 in two passes (the mean, then the squared deviations
 * from it, corrected by their sum), and states combine with the parallel
 * formula of Chan, Golub and LeVeque (m2_merge), so an offset as large as
 * 101325 Pa costs no precision on a spread of +-5 the way a raw sum of squares
 * would (it cancels catastrophically). Integers keep the exact sum of squares
 * instead: 192 bits (isq + isq_hi * 2^128) hold 2^64 rows of int64 squares,
 * and the variance comes from exact integers once, at the end (agg_spread).
 * Those live beside the state, in an agg_dev, which only queries for the
 * spread keep: 48 bytes instead of 80 per bucket are worth 20-30% on buckets
 * of ten rows. Every function taking an agg_dev takes NULL for "no spread". */
typedef struct agg_state {
    uint64_t rows;  /* rows folded, nulls included */
    uint64_t count; /* known values */
    union {
        struct { double sum, min, max; };               /* float32, float64 */
        struct { __int128 isum; int64_t imin, imax; };  /* int64, bool, state */
    };
} agg_state;

typedef struct agg_dev {
    union {
        double m2;                                              /* float32, float64 */
        struct { unsigned __int128 isq; uint64_t isq_hi; };     /* int64, bool, state */
    };
} agg_dev;

/* One NaN for every NaN result: the quiet NaN 0x7ff8000000000000 (as float32,
 * 0x7fc00000). Which payload and sign an addition of NaNs keeps depends on the
 * order of the additions (ADDSD returns its first NaN operand), and that varies
 * with CPU levels, kernels, threads and merges; a result must not. Nor may a
 * result carry a stored value's payload: a signalling NaN with payload 0x1001
 * quiets into TSDB_NULL_F64_BITS. Stored values keep their bits; only results
 * (and granule sums, which are results kept on disk) are canonical. */
#define CANON_NAN_BITS 0x7ff8000000000000ull
static inline double nan_canonical(void)
{
    uint64_t b = CANON_NAN_BITS;
    double d;
    memcpy(&d, &b, 8);
    return d;
}
static inline double canon_nan(double x) { return x == x ? x : nan_canonical(); }

static inline void agg_init(agg_state *a, int type)
{
    a->rows = a->count = 0;
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) {
        a->sum = 0;
        a->min = __builtin_inf();
        a->max = -__builtin_inf();
    } else {
        a->isum = 0;
        a->imin = INT64_MAX;
        a->imax = INT64_MIN;
    }
}

static inline void agg_dev_init(agg_dev *x)
{
    x->isq = 0; /* covers m2 = 0 too */
    x->isq_hi = 0;
}

/* The m2 of two runs together (Chan, Golub and LeVeque 1979): na values with
 * sum sa and m2a, nb values with sum sb and m2b. One order of operations for
 * every caller, so that a combination rounds the same everywhere. A NaN m2 is
 * the canonical one: the payload of a NaN in the sums depends on the kernel. */
static inline double m2_merge(uint64_t na, double sa, double m2a, uint64_t nb, double sb, double m2b)
{
    if (!nb)
        return m2a;
    if (!na)
        return canon_nan(m2b);

    double d = sb / (double)nb - sa / (double)na;
    return canon_nan(m2a + m2b + d * d * ((double)na * (double)nb / ((double)na + (double)nb)));
}


/* Folds a run of c known float values into a: their sum s, and d1 and d2, the
 * sums of their deviations from the run's mean s / c and of the squares of
 * those (the second pass). d2 - d1^2 / c is the corrected two-pass m2 (Chan,
 * Golub and LeVeque 1983): d1 makes up for the rounding of the mean. */
static inline void agg_add_run(agg_state *a, agg_dev *x, uint64_t c, double s, double d1, double d2)
{
    if (!c)
        return;
    double m2 = d2 - d1 * d1 / (double)c;
    if (m2 < 0) /* rounding, with constant data; NaN stays */
        m2 = 0;
    x->m2 = m2_merge(a->count, a->sum, x->m2, c, s, m2);
    a->count += c;
    a->sum += s;
}

/* adds the 192-bit sum of squares (lo + hi * 2^128) to x's */
static inline void isq_add(agg_dev *x, unsigned __int128 lo, uint64_t hi)
{
    x->isq += lo;
    x->isq_hi += hi + (x->isq < lo);
}

/* b (with bx) into a (with ax); ax NULL: without the spread (only queries for it pay for it) */
static inline void agg_combine(agg_state *a, agg_dev *ax, const agg_state *b, const agg_dev *bx, int type)
{
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) {
        if (ax)
            ax->m2 = m2_merge(a->count, a->sum, ax->m2, b->count, b->sum, bx->m2);
        a->sum += b->sum;
        if (b->min < a->min) a->min = b->min;
        if (b->max > a->max) a->max = b->max;
    } else {
        a->isum += b->isum;
        if (b->imin < a->imin) a->imin = b->imin;
        if (b->imax > a->imax) a->imax = b->imax;
        if (ax)
            isq_add(ax, bx->isq, bx->isq_hi);
    }
    a->rows += b->rows;
    a->count += b->count;
}

/* The kernel dispatch (simd.c): hidden, so that -fPIC code reads these without a GOT load on every short fold */
#define SIMD_VAR extern __attribute__((visibility("hidden")))

/* Folds float32 values (no nulls) into a: count, sum (in double), min and max (NaN ignored); with x also
 * m2 into x (a second pass over the values). Queries that do not ask for the spread pass NULL: m2 and the
 * sums of squares are the cost of the spread, and a query of tiny buckets would pay it on every row. */
SIMD_VAR void (*simd_agg_f32)(const float *v, size_t n, agg_state *a, agg_dev *x);
/* The lanes of simd.c's float kernels (their order of additions). A run of fewer than simd_short values goes to
 * simd_small_*: the same bits as the kernels at a fraction of their fixed cost; values.c picks. simd_short is
 * SIMD_SHORT (the scalar short path's limit: the float32 lanes taken 16 at a time) or, where simd_small_* are the
 * SSE/AVX kernels of any length, the length from which the set's wider kernels win; simd_short_f64 the same for
 * float64 (AVX-512: its 512-bit float32 kernels lose to the 128-bit ones up to 127 rows, its float64 ones win from
 * 80). */
#define SIMD_LANES_F32 32
#define SIMD_LANES_F64 16
#define SIMD_SHORT 32
SIMD_VAR size_t simd_short, simd_short_f64;
SIMD_VAR void (*simd_small_f32)(const float *v, size_t n, bool may_be_null, agg_state *a, agg_dev *x);
SIMD_VAR void (*simd_small_f64)(const double *v, size_t n, bool may_be_null, agg_state *a, agg_dev *x);
/* the same with nulls: `nulls` of the n slots hold the type's null (0: none, the kernel above) */
SIMD_VAR void (*simd_fold_f32)(const float *v, size_t n, size_t nulls, agg_state *a, agg_dev *x);
SIMD_VAR void (*simd_fold_f64)(const double *v, size_t n, size_t nulls, agg_state *a, agg_dev *x);
/* int64 with nulls; NULL where only the scalar loop of values.c is left (exact results, so any order) */
SIMD_VAR void (*simd_fold_i64)(const int64_t *v, size_t n, agg_state *a, agg_dev *x);
/* bool and state codes (null: NULL_BOOL, NULL_STATE); NULL as for int64 */
SIMD_VAR void (*simd_fold_u32)(const uint32_t *v, size_t n, uint32_t null, agg_state *a, agg_dev *x);
/* Fewer values than these go to values.c's loops, which beat the integer kernels' setup and lane combine there:
 * int64 without and with the spread, bool and state. Per kernel set (simd_select, from fold-bench); the sums
 * are exact, so either side gives the same bits. */
SIMD_VAR size_t simd_i64_min, simd_i64_dev_min, simd_u32_min;
/* points below which lttb_argmax takes its scalar loop (the same pick), per kernel set */
SIMD_VAR size_t simd_lttb_small;
/* Folds n slots of `type` into a, skipping nulls, with the spread (values.c; granule statistics). */
void agg_fold(int type, const void *v, size_t n, agg_state *a, agg_dev *x);
/* the same, skipping the search for nulls when the caller knows there are none (a granule's count), and
 * the spread unless asked for */
void agg_fold_hint(int type, const void *v, size_t n, bool may_be_null, agg_state *a, agg_dev *x);
struct granule;
/* The statistics of a granule's values; and a granule's statistics as an agg_state. */
void granule_stats(int type, const void *v, size_t n, struct granule *g);
void agg_from_granule(int type, const struct granule *g, agg_state *a, agg_dev *x);
/* The bucket's range, variances and standard deviations (query.c). */
void agg_spread(int type, const agg_state *a, const agg_dev *x, tsdb_spread_bucket *b);
static inline void agg_to_bucket(int type, const agg_state *a, tsdb_bucket *b)
{
    const double nan = nan_canonical();
    b->count = a->count;
    b->sum = 0;
    b->min = b->max = nan;
    b->isum = b->imin = b->imax = 0;
    if (type == TSDB_STATE || a->count == 0)
        return;
    if (type_is_int(type)) {
        b->isum = a->isum > INT64_MAX ? INT64_MAX : a->isum < INT64_MIN ? INT64_MIN : (int64_t)a->isum;
        b->imin = a->imin;
        b->imax = a->imax;
        b->sum = (double)a->isum;
        b->min = (double)a->imin;
        b->max = (double)a->imax;
        return;
    }
    b->sum = canon_nan(a->sum);
    if (a->min <= a->max) { /* else only NaN values; min and max skip NaNs, so neither is one here */
        b->min = a->min;
        b->max = a->max;
    }
}
/* ---- the value filter (vfilter.c) ----
 * A tsdb_value_filter in the terms of one series' type. It is applied to the rows a query would return without it:
 * after last write wins, tombstones and retention, never before (an older value must not come back because the newer
 * one does not match), so no granule may be skipped by its statistics where another source holds rows of its time. */
typedef struct vfilter {
    int type;
    bool none;        /* no value of the type can match */
    double lo, hi;    /* float32, float64 */
    int64_t ilo, ihi; /* int64, counter, bool, state */
} vfilter;
/* false: not a filter (an unknown kind, a NaN end, min > max), whatever the series' type */
bool vf_valid(const tsdb_value_filter *in);
/* 0 with *use = f, or NULL when `in` filters nothing; TSDB_ERR_INVALID when the type cannot take it. */
int vf_resolve(const tsdb_value_filter *in, int type, vfilter *f, const vfilter **use);
/* What a granule's statistics (GW_STAT, GW_INT) say about its rows */
enum { VF_NONE, VF_SOME, VF_ALL }; /* VF_ALL: every known value matches */
int vf_class(const vfilter *f, const struct granule *g);
bool vf_slot(const vfilter *f, uint64_t slot);
/* Copies the matching rows of [0, n) to ts_out and v_out (which may be ts and v) and returns their number. */
size_t vf_rows(const vfilter *f, const int64_t *ts, const void *v, size_t n, int64_t *ts_out, void *v_out);
/* planted bugs of tests/test_qfeatures.c (--mutant) in the filter and the first and last values */
extern int vf_test_mutant;
enum { VF_MUT_REPLACED = 1, VF_MUT_ROUND, VF_MUT_NAN, VF_MUT_FLSTATS, VF_MUT_FLPRIO, VF_MUT_NOPLACE, VF_MUT_UNKNOWN,
       VF_MUT_MODE, VF_MUT_EMPTY };
/* The exact slot of a row whose value the granule index holds as the double d; false where it is not exact (ltab.c) */
bool slot_of_double(int type, double d, uint64_t *slot);
/* LTTB (query.c): the index of the point with the largest triangle area with a = (ax, ay) and the mean c of
 * the next bucket, the first of equal areas, 0 when none is a number. Points are slot bits (zero-extended) of
 * values that are points (no nulls, NaN or infinities); x is milliseconds since t0. */
size_t lttb_argmax(int type, const int64_t *ts, const uint64_t *v, size_t n, int64_t t0, double ax, double ay,
                   double cx, double cy);
const char *simd_name(void);
void simd_init(void);
/* Re-picks the kernels for at most `level` (CPU_BASE: SSE4.2/AVX, CPU_V3: AVX2, CPU_V4+: AVX-512); cpu.c calls it. */
void simd_select(int level);

/* ---- CPU levels (cpu.c, levels.h) ---- */
int cpu_level(void);                   /* the level in use */
int cpu_level_max(void);               /* the highest level both this CPU and this build have */
int cpu_set_level(int level);          /* for tests; -1 if this CPU or build lacks the level */
const void *cpu_level_probe(void);     /* for tests: the level's xxh64 in use (NULL without levels) */
const char *cpu_level_name(int level); /* "v2" (or "base" when the build targets more), "v3", "v4", "zen4", "zen5" */

/* Index of the first element >= key in a sorted array (branchless). */
static inline size_t lower_bound_i64(const int64_t *a, size_t n, int64_t key)
{
    const int64_t *base = a;
    while (n > 1) {
        size_t half = n / 2;
        base = (base[half - 1] < key) ? base + half : base;
        n -= half;
    }
    return (size_t)(base - a) + (n == 1 && *base < key);
}

/* ---- buckets (query.c) ----
 * The engine knows UTC only. Local calendars are the client's business: it
 * sends the bounds (BK_BOUNDS, from tsdb_calendar_bounds). */
typedef struct bucketer {
    int kind;         /* BK_ONE, BK_FIXED, BK_CALENDAR or BK_BOUNDS */
    int64_t start;    /* BK_ONE: the start reported for the one bucket */
    int64_t interval; /* BK_FIXED: length in ms */
    int unit;         /* BK_CALENDAR: TSDB_DAY .. TSDB_YEAR, in UTC */
    int64_t count;
    const int64_t *bounds; /* BK_BOUNDS: bucket i begins at bounds[i]; the last runs on without end */
    size_t nbounds;
} bucketer;
enum { BK_ONE, BK_FIXED, BK_CALENDAR, BK_BOUNDS };

/* ---- parts ---- */

/* One entry of a part's sparse index, decoded (gx_load) or about to be encoded (pw_push_index); on disk the
 * entries are bit-packed (gindex.c). The statistics cover the known values; their type is the series'. */
typedef struct granule {
    uint32_t series;
    uint32_t count;  /* rows, nulls included */
    int64_t ts_min;
    int64_t ts_max;
    uint64_t off;    /* file offset of the timestamp block; the value block follows it */
    uint32_t ts_len;
    uint32_t val_len;
    uint32_t nulls;
    uint32_t crc;    /* low 32 bits of xxh64 over both blocks */
    union { double fmin; int64_t imin; };
    union { double fmax; int64_t imax; };
    union { double fsum; uint64_t isum_lo; };
    int64_t isum_hi; /* integer sums are 128 bits */
    /* The spread: for floats m2, the sum of squared deviations from the mean
     * (fsum over the known values); for integers the exact sum of squares,
     * 192 bits (isq0 + isq1 * 2^64 + isq2 * 2^128). See agg_state. */
    union { double fm2; uint64_t isq0; };
    uint64_t isq1, isq2;
    /* Time-weighted statistics (twa.c): the granule's first and last values (as
     * doubles; GT_FIRST_NULL/GT_LAST_NULL when null), and over the segments
     * between its consecutive rows the STEP and LINEAR areas (value x ms) and
     * the time they cover; tw_gap is the longest of those segments (saturated),
     * so a query with a staleness limit knows whether the areas apply. */
    double tw_first, tw_last;
    double tw_step, tw_lin;
    uint64_t tw_step_ms, tw_lin_ms;
    uint32_t tw_gap;
    uint32_t tw_flags;
    /* Summary granule exact end-row and last-non-null fields (GT_SUMMARY only; 0 on normal granules). */
    uint64_t sum_first_bits; /* exact 64-bit slot bits of first row (GT_SUMMARY only; 0 on normal) */
    uint64_t sum_last_bits;  /* exact 64-bit slot bits of last row (GT_SUMMARY only; 0 on normal) */
    uint64_t sum_lnn_delta;  /* ts_max - last_non_null_ts when (GT_LAST_NULL && nulls < count), else 0 */
    uint64_t sum_lnn_bits;   /* exact 64-bit slot bits of last non-null row when (GT_LAST_NULL && nulls < count), else 0 */
} granule;
_Static_assert(sizeof(granule) == 192, "granule must be 192 bytes");
enum { GT_FIRST_NULL = 1, GT_LAST_NULL = 2, GT_STRICT_TS = 4, GT_SUMMARY = 8 };
#define GT_VALID_MASK (GT_FIRST_NULL | GT_LAST_NULL | GT_STRICT_TS | GT_SUMMARY)
static inline bool granule_is_summary(const struct granule *g)
{
    return (g->tw_flags & GT_SUMMARY) != 0;
}
static inline bool granule_summary_valid(const struct granule *g)
{
    if (!(g->tw_flags & GT_SUMMARY) || (g->tw_flags & ~GT_VALID_MASK))
        return false;
    if (g->count == 0 || g->nulls > g->count || g->ts_min > g->ts_max)
        return false;
    if (g->nulls == g->count && (!(g->tw_flags & GT_FIRST_NULL) || !(g->tw_flags & GT_LAST_NULL)))
        return false;
    if (g->nulls == 0 && (g->tw_flags & (GT_FIRST_NULL | GT_LAST_NULL)))
        return false;
    if (g->ts_len != 0 || g->val_len != 0 || g->off != 0 || g->crc != 0)
        return false;
    uint64_t span = (uint64_t)g->ts_max - (uint64_t)g->ts_min;
    if (g->sum_lnn_delta > span)
        return false;
    if ((!(g->tw_flags & GT_LAST_NULL) || g->nulls == g->count) &&
        (g->sum_lnn_delta != 0 || g->sum_lnn_bits != 0))
        return false;
    return true;
}
/* The time-weighted statistics of a granule's rows (n >= 1, ts strictly increasing). */
void granule_twa(int type, const int64_t *ts, const void *v, size_t n, struct granule *g);
/* Granules of at most TWA_SEQ_MAX points add their segments' areas one after another (twa.c, compiled once: the
 * same bits on every CPU); longer ones take simd_twa, whose 16 lanes give the same bits on every kernel set. The
 * limit is where every set's kernel is at least as fast as that loop. */
#ifndef TWA_SEQ_MAX
#define TWA_SEQ_MAX 383
#endif
/* granule_twa's sums over the n - 1 segments of a longer granule (simd.c) */
typedef struct twa_sums {
    double step, lin;
    uint64_t sms, lms, gap;
} twa_sums;
SIMD_VAR void (*simd_twa)(int type, const int64_t *ts, const void *v, size_t n, twa_sums *o);

typedef struct part_header {
    char magic[8];
    uint32_t version;
    uint32_t granule_rows;
    uint64_t wal_seq; /* newest WAL segment whose rows this part holds; 0 if none */
    /* format 9+: the smallest first and the largest last
     * `fno` of the rows records the flush took, or the merged sources' range; 0, 0 for a part whose rows have no
     * number (a large insert, a replace, a delete). Rows only: markers are not in it (design-cdc.md 2.1) */
    uint64_t fno_lo, fno_hi;
    int64_t written_ms; /* wall clock when its newest rows were inserted; a merge output has the newest of its inputs */
} part_header;
_Static_assert(sizeof(part_header) == 48, "part header must be 48 bytes");

typedef struct part_footer {
    uint64_t index_off;
    uint64_t index_len; /* bytes of the packed index (gindex.c), a multiple of 8 */
    uint64_t rows;
    int64_t min_ts;
    int64_t max_ts;
    uint32_t ngranules;
    uint32_t version;
    uint64_t index_hash; /* xxh64 of the header, the index and the footer up to here */
    char magic[8];
} part_footer;
_Static_assert(sizeof(part_footer) == 64, "footer must be 64 bytes");
_Static_assert(sizeof(part_footer) >= BLK_SLACK, "footer must cover decoder overread");

/* A range tombstone: rows of `series` with start <= ts < end are deleted from
 * every part of the same partition with a lower block number (never from the
 * part that holds it: its own rows are newer). Stored like this in the
 * trailer of a part, sorted by (series, start), ranges of one series disjoint. */
typedef struct tomb {
    uint32_t series;
    uint32_t zero;
    int64_t start, end;
} tomb;
_Static_assert(sizeof(tomb) == 24, "tomb must be 24 bytes");

/* A sorted, coalesced set of tombstones, for applying several parts' at once. */
typedef struct tomb_set {
    tomb *t;
    size_t n, cap;
} tomb_set;
int tomb_set_add(tomb_set *s, const tomb *t, size_t n);
void tomb_set_finish(tomb_set *s); /* sorts and coalesces; call after adding */
void tomb_set_free(tomb_set *s);
/* index of the first range of `series` that ends after ts (s->n if none) */
size_t tomb_set_seek(const tomb_set *s, uint32_t series, int64_t ts);
/* whether a range of `series` intersects [lo, hi] */
bool tomb_set_hits(const tomb_set *s, uint32_t series, int64_t lo, int64_t hi);
/* whether a coalesced range of `series` completely covers [lo, hi] */
bool tomb_set_covers(const tomb_set *s, uint32_t series, int64_t lo, int64_t hi);
/* Keeps the rows (ts ascending, slots of width w) at or after `cutoff` that no
 * range of `series` covers, in place; returns how many remain. */
size_t tomb_set_filter(const tomb_set *s, uint32_t series, int64_t cutoff, int64_t *ts, uint8_t *v, size_t w,
                       size_t n);

/* ---- the granule index (gindex.c) ----
 * A part's index stays in its mapping: every entry is GF_N fields at fixed bit offsets, each field with its own
 * frame of reference (base + i x slope + (bits << shift)) and width, chosen when the part is written; float
 * statistics that a float32 holds exactly take 32 bits or fewer (GK_F32). The series are a table of runs. Readers
 * decode the fields they need of entry i in place (gx_*), a few shifts and masks each; nothing is copied to the
 * heap, so the index pages stay shared page cache as before. */
enum { GF_COUNT, GF_TSMIN, GF_SPAN, GF_OFF, GF_TSLEN, GF_VALLEN, GF_NULLS, GF_CRC, GF_MIN, GF_MAX, GF_SUM,
       GF_ISUMHI, GF_M2, GF_ISQ1, GF_ISQ2, GF_FIRST, GF_LAST, GF_STEP, GF_LIN, GF_STEPMS, GF_LINMS, GF_GAP,
       GF_FLAGS, GF_SFIRST, GF_SLAST, GF_SLNNDT, GF_SLNNVAL, GF_N };
enum { GK_U64, GK_F32 };
/* GF_FLAGS: tw_flags in the low 32 bits; these say tw_step / tw_lin are not stored but derived (gix_dstep) */
#define GIX_STEP_DERIVED (1ull << 32)
#define GIX_LIN_DERIVED (1ull << 33)
#define GIX_VALID_FLAGS_MASK ((uint64_t)GT_VALID_MASK | GIX_STEP_DERIVED | GIX_LIN_DERIVED)
typedef struct gix_field {
    uint64_t base, mask, slope;
    uint32_t byte;            /* of the 8 bytes loaded at entry + byte, bits [bit, bit + width) */
    uint8_t bit, shift, width, kind;
} gix_field;
typedef struct gix {
    const uint8_t *e;              /* entry i at e + i x stride */
    const uint32_t *rser, *rstart; /* run r: series rser[r] from entry rstart[r] */
    uint32_t n, nruns, stride;
    gix_field f[GF_N];
} gix;
/* Checks and lays out the index [b, b + len) of n entries; 8 readable bytes must follow it (the footer does).
 * TSDB_ERR_CORRUPT for anything but exactly what gix_encode writes the layout of. */
int gix_parse(const uint8_t *b, size_t len, uint32_t n, gix *x);
/* The packed index of g[0..n) (sorted by series), malloc'd, *len a multiple of 8; decoded again and compared
 * with g before it is returned: an encoder bug fails the write, it never stores a wrong statistic. */
int gix_encode(const struct granule *g, size_t n, uint8_t **out, size_t *len);
/* As gix_encode, also returning the parsed gix (its pointers into *out) when parsed is non-NULL. */
int gix_encode_parsed(const struct granule *g, size_t n, uint8_t **out, size_t *len, gix *parsed);
/* tw_step and tw_lin of a granule on a regular grid of gap ms without nulls, from its sum, first and last value:
 * stored as a flag when these give exactly the bits granule_twa computed (the writer checks each entry). */
static inline double gix_dstep(double sum, double last, uint32_t gap) { return (sum - last) * (double)gap; }
static inline double gix_dlin(double sum, double first, double last, uint32_t gap)
{
    return (sum - (first + last) * 0.5) * (double)gap;
}
static inline uint64_t gix_get(const gix *x, uint32_t i, int f)
{
    const gix_field *d = &x->f[f];
    uint64_t w;
    memcpy(&w, x->e + (size_t)i * x->stride + d->byte, 8);
    return d->base + (uint64_t)i * d->slope + (((w >> d->bit) & d->mask) << d->shift);
}
/* a 64-bit statistic's bits: a float32 field widened to the double it stands for */
static inline uint64_t gix_bits(const gix *x, uint32_t i, int f)
{
    uint64_t u = gix_get(x, i, f);
    if (x->f[f].kind == GK_F32) {
        uint32_t b = (uint32_t)u;
        float v;
        memcpy(&v, &b, 4);
        double d = v;
        memcpy(&u, &d, 8);
    }
    return u;
}
static inline double gix_f64(const gix *x, uint32_t i, int f)
{
    uint64_t u = gix_bits(x, i, f);
    double d;
    memcpy(&d, &u, 8);
    return d;
}
/* The first entry of run r. gix_parse checked the run table, but without pin_index the readers use it in
 * the part's mapping, where damage that reaches the file after the open shows (a misdirected write, a page misread
 * after eviction): every entry number taken from it is kept below n, so such damage gives wrong answers, as in a
 * granule payload, and never a read outside the index. */
static inline uint32_t gix_rstart(const gix *x, uint32_t r) { return x->rstart[r] < x->n ? x->rstart[r] : x->n; }
/* the run of series s: entries [*a, *b), empty at where it would be when the part has none of s */
static inline void gix_run(const gix *x, uint32_t s, uint32_t *a, uint32_t *b)
{
    uint32_t lo = 0, hi = x->nruns;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (x->rser[mid] < s)
            lo = mid + 1;
        else
            hi = mid;
    }
    *a = lo < x->nruns ? gix_rstart(x, lo) : x->n;
    *b = lo < x->nruns && x->rser[lo] == s ? (lo + 1 < x->nruns ? gix_rstart(x, lo + 1) : x->n) : *a;
    if (*b < *a)
        *b = *a;
}
/* the run holding entry i (i < n) */
static inline uint32_t gix_run_of(const gix *x, uint32_t i)
{
    uint32_t lo = 0, hi = x->nruns; /* the first run starting after i */
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (x->rstart[mid] <= i)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo ? lo - 1 : 0; /* 0 when rstart[0] is damaged (see gix_rstart) */
}

typedef struct part {
    /* Query-hot read-only fields packed into cache line 0 (bytes 0..63), followed immediately by
     * gix ix whose run-table pointers (e, rser, rstart, n, nruns, stride) sit in cache line 1 (P-44). */
    int64_t min_ts, max_ts;
    int64_t partition;
    uint64_t min_block, max_block;
    const uint8_t *map;
    /* R7 (src/ecpart.h): NULL for a .part. Set for an .ec part, whose map holds the source's header, index, tombstones
     * and footer verbatim (the granule bytes are in the chunk store, read through ec_granule_read), and for a part
     * eng_test_mark_ec marked in a test (its bytes are still in the map). Set before the part is listed and, but for
     * that test hook, never changed while it is; atomic because readers test it without a lock beside the hook (the
     * statistics' sweeper and sampler, queries, merges): NULL or the whole ecpart. Freed by part_unref
     * (ecgc_last_unref). */
    _Atomic(struct ecpart *) ec;
    bool verify;      /* queries check each granule's checksum (tsdb_options.verify_checksums) */
    gix ix;           /* the granule index, in the map */
    /* Secondary / open-time read-only fields (descending alignment: 8 B -> 4 B -> 1 B) */
    size_t map_len;
    const tomb *t;  /* the part's tombstones (in icopy or, with t_owned, a heap copy: never in the map); NULL when none */
    uint8_t *icopy; /* pin_index: the index and tombstones, copied when checked; NULL: read in the map */
    size_t pinned;  /* bytes of icopy */
    uint64_t index_off, index_len, index_hash; /* as the open checked them (part_index_intact) */
    uint64_t rows;
    uint64_t wal_seq;
    uint64_t fno_lo, fno_hi; /* the header's position range of the rows (0, 0: none) */
    int64_t written_ms;      /* the header's write time */
    time_t created;
    time_t written; /* when its newest rows were inserted: a merge keeps its sources' (after a reopen, created) */
    /* the latest table's fold list (latest.c): per series of this pending part, its newest non-null row and the range
     * of its nulls, made by the part writer; the publisher folds and frees it (NULL when the table is off) */
    struct lfold *lf;
    size_t nlf;
    char *pending; /* heap-allocated tmp file name while awaiting commit, freed and NULL after commit */
    uint32_t ng;
    uint32_t nt;
    uint32_t level;
    uint32_t grows; /* granule_rows the part was written with */
    int dirfd;
    char name[96];
    /* refs is bumped/dropped by every concurrent snapshot/query: explicit 64-byte padding keeps it off the
     * cache lines of read-only fields above and the lock-protected fields below, without over-aligning
     * struct part (which is allocated with calloc). */
    char pad_refs_pre[64];
    atomic_int refs;
    char pad_refs_post[64];
    /* protected by db->lock or atomic (descending alignment: 8 B -> 4 B -> 1 B) */
    uint64_t fail_seq;      /* db->merge_fail_seq when a merge that took it as a source last failed (db->lock) */
    uint64_t merge_len_gen; /* db->ret_len_gen when a merge selected it (db->lock) */
    int64_t ttl_any, ttl_all; /* retention "now" after which some row / every row and tombstone has expired */
    int64_t sum_next_ms;      /* summary "now" after which some raw granule may be eligible (INT64_MAX: none) */
    uint32_t ttl_gen;         /* retention generation ttl_any/ttl_all were computed for; 0: never */
    uint32_t sum_gen;         /* summary generation sum_next_ms was computed for; 0: never */
    uint32_t sum_fail_until_s;/* CLOCK_MONOTONIC seconds backoff after a failed summary rewrite (0: none) */
    bool merging;
    bool dropped;
    bool settling;   /* R7: a settle has taken it (db->lock, like merging): out of merges, rewrites and TTL selection until
                      * the swap lists its .ec or the settle is abandoned */
    bool reencoding; /* R10: a re-encode has taken it (db->lock, with settling set too): counted as a merge in
                      * db_wait_merges backpressure while normal merges still treat it as a barrier */
    bool retired;    /* set before obsolete: the file is retired_<name> (db_retire_locked), not <name> */
    bool t_owned;    /* t is a heap copy of the tombstones the part frees (part_own_tombs; a bool in the padding here,
                      * where a pointer would grow the struct past its bound) */
    uint8_t sum_fail_shift; /* exponential backoff exponent (0..5 -> 30s..960s) after failed summary rewrite (db->lock) */
    /* the atomic flags, together in a word of their own (tests/check_atomic_words.py: a plain flag beside them can be
     * tested with one load of their word, which TSan takes for a race with their stores) */
    union {
        struct {
            atomic_bool damaged;     /* its index no longer matches the open's checksum, or a merge could not decode one
                                      * of its granules: out of merges and drops (part_checked, part_mark_payload) */
            atomic_bool wait_logged; /* db_wait_merges said once that inserts no longer wait for this damaged part's
                                      * partition */
            atomic_bool obsolete;    /* delete the file when the last reference goes */
            atomic_bool faulted;     /* a read of its mapping raised SIGBUS (busguard.h: part_mark_fault, which sets
                                      * damaged too, but has no engine to count it in) */
            atomic_bool fault_counted; /* that fault is in st_broken_parts (part_count_fault) */
            atomic_bool fault_scrubbed; /* the young scrub has reported that fault (scrub.c: news once) */
            atomic_bool fault_verified; /* the young scrub read it clean by pread after the fault (a transient read
                                         * error): scrubd's fault_priority does not pick it again */
        };
        uint64_t flags_word_;
    };
} part;
_Static_assert(sizeof(part) <= 1424, "struct part layout regression");
_Static_assert(offsetof(part, verify) < 64, "query-hot part fields must sit in cache line 0");
_Static_assert(offsetof(part, ix) == 64, "part.ix must start on cache line 1");
_Static_assert(offsetof(part, refs) >= offsetof(part, name) + sizeof(((part *)0)->name) + 64,
               "part.refs must stay isolated from read-only fields");
_Static_assert(offsetof(part, fail_seq) >= offsetof(part, refs) + sizeof(((part *)0)->refs) + 64,
               "part.refs must stay isolated from mutable fields");

/* Sets p->pending to a heap copy of `name` (or frees and NULLs it when name is NULL or empty). */
static inline int part_set_pending(part *p, const char *name)
{
    free(p->pending);
    p->pending = NULL;
    if (!name || !*name)
        return 0;
    size_t n = strlen(name) + 1;
    p->pending = malloc(n);
    if (!p->pending)
        return TSDB_ERR_NOMEM;
    memcpy(p->pending, name, n);
    return 0;
}

static inline void part_clear_pending(part *p)
{
    free(p->pending);
    p->pending = NULL;
}


/* What gx_load decodes besides the count: the fields a reader uses, so a hot loop pays only for those (each field
 * is a few dependent loads, shifts and masks; the statistics path over many small parts is bound by them). */
enum {
    GW_TIME = 1,     /* ts_min, ts_max */
    GW_LOC = 2,      /* off, ts_len, val_len, crc, nulls; and ts_min, ts_max, which granule_decode checks the rows by */
    GW_STAT = 4,     /* nulls, min, max, sum (isum_hi only with GW_INT) */
    GW_SPREAD = 8,   /* m2 or isq0 (isq1, isq2 only with GW_INT) */
    GW_TWEND = 16,   /* ts_min, ts_max, tw_first, tw_last, tw_flags */
    GW_TWSTEP = 32,  /* nulls, tw_step, tw_step_ms (and sum, tw_gap when derived) */
    GW_TWLIN = 64,   /* nulls, tw_lin, tw_lin_ms (and sum, tw_gap when derived) */
    GW_SERIES = 128,
    GW_INT = 256,    /* the series is an integer type: the upper words of its sums matter */
    GW_SUM = 512,    /* sum_first_bits, sum_last_bits, sum_lnn_delta, sum_lnn_bits */
    GW_TW = GW_TWEND | GW_TWSTEP | GW_TWLIN,
    GW_ALL = 1023,
};
static inline bool gx_is_summary(const part *p, uint32_t i)
{
    return (gix_get(&p->ix, i, GF_FLAGS) & GT_SUMMARY) != 0;
}
static inline bool gix_may_have_summary(const part *p)
{
    const gix_field *c = &p->ix.f[GF_FLAGS];
    return c->width != 0 || c->slope != 0 || (c->base & GT_SUMMARY) != 0;
}
static inline uint32_t gx_count(const part *p, uint32_t i) { return (uint32_t)gix_get(&p->ix, i, GF_COUNT); }
static inline int64_t gx_ts_min(const part *p, uint32_t i) { return (int64_t)gix_get(&p->ix, i, GF_TSMIN); }
static inline int64_t gx_ts_max(const part *p, uint32_t i)
{
    return (int64_t)(gix_get(&p->ix, i, GF_TSMIN) + gix_get(&p->ix, i, GF_SPAN));
}
/* both ends of entry i: ts_min decoded once */
static inline void gx_ts(const part *p, uint32_t i, int64_t *lo, int64_t *hi)
{
    uint64_t t = gix_get(&p->ix, i, GF_TSMIN);
    *lo = (int64_t)t;
    *hi = (int64_t)(t + gix_get(&p->ix, i, GF_SPAN));
}
static inline uint32_t gx_series(const part *p, uint32_t i) { return p->ix.rser[gix_run_of(&p->ix, i)]; }
/* Entry i of p into *g: the count, and the groups in `want` (GW_*). Other fields are left as they were. */
static inline void gx_load(const part *p, uint32_t i, unsigned want, granule *g)
{
    const gix *x = &p->ix;
    g->count = (uint32_t)gix_get(x, i, GF_COUNT);
    uint64_t span = 0;
    if (want & (GW_TIME | GW_LOC | GW_TWEND | GW_TWSTEP | GW_TWLIN)) {
        span = gix_get(x, i, GF_SPAN);
        g->ts_min = (int64_t)gix_get(x, i, GF_TSMIN);
        g->ts_max = (int64_t)((uint64_t)g->ts_min + span);
    }
    if (want & (GW_LOC | GW_STAT | GW_TWSTEP | GW_TWLIN))
        g->nulls = (uint32_t)gix_get(x, i, GF_NULLS);
    if (want & GW_LOC) {
        g->off = gix_get(x, i, GF_OFF);
        g->ts_len = (uint32_t)gix_get(x, i, GF_TSLEN);
        g->val_len = (uint32_t)gix_get(x, i, GF_VALLEN);
        g->crc = (uint32_t)gix_get(x, i, GF_CRC);
        g->tw_flags = (uint32_t)gix_get(x, i, GF_FLAGS);
    }
    if (want & GW_STAT) {
        g->isum_lo = gix_bits(x, i, GF_SUM);
        g->imin = (int64_t)gix_bits(x, i, GF_MIN);
        g->imax = (int64_t)gix_bits(x, i, GF_MAX);
        g->isum_hi = want & GW_INT ? (int64_t)gix_get(x, i, GF_ISUMHI) : 0;
    }
    if (want & GW_SPREAD) {
        g->isq0 = gix_bits(x, i, GF_M2);
        g->isq1 = want & GW_INT ? gix_get(x, i, GF_ISQ1) : 0;
        g->isq2 = want & GW_INT ? gix_get(x, i, GF_ISQ2) : 0;
    }
    if (want & GW_TW) {
        uint64_t fl = gix_get(x, i, GF_FLAGS);
        g->tw_flags = (uint32_t)fl;
        if (want & GW_TWEND) {
            g->tw_first = gix_f64(x, i, GF_FIRST);
            g->tw_last = gix_f64(x, i, GF_LAST);
        }
        if (want & (GW_TWSTEP | GW_TWLIN)) {
            bool ds = want & GW_TWSTEP && fl & GIX_STEP_DERIVED, dl = want & GW_TWLIN && fl & GIX_LIN_DERIVED;
            if (ds || dl) {
                if (!(want & GW_STAT))
                    g->isum_lo = gix_bits(x, i, GF_SUM);
                g->tw_gap = (uint32_t)gix_get(x, i, GF_GAP);
                if (!(want & GW_TWEND)) {
                    g->tw_last = gix_f64(x, i, GF_LAST);
                    if (dl)
                        g->tw_first = gix_f64(x, i, GF_FIRST);
                }
            }
            if (want & GW_TWSTEP) {
                g->tw_step = ds ? gix_dstep(g->fsum, g->tw_last, g->tw_gap) : gix_f64(x, i, GF_STEP);
                g->tw_step_ms = span - gix_get(x, i, GF_STEPMS);
            }
            if (want & GW_TWLIN) {
                g->tw_lin = dl ? gix_dlin(g->fsum, g->tw_first, g->tw_last, g->tw_gap) : gix_f64(x, i, GF_LIN);
                g->tw_lin_ms = span - gix_get(x, i, GF_LINMS);
            }
        }
        if ((want & GW_TW) == GW_TW)
            g->tw_gap = (uint32_t)gix_get(x, i, GF_GAP);
    }
    if (want & GW_SUM) {
        g->sum_first_bits = gix_get(x, i, GF_SFIRST);
        g->sum_last_bits = gix_get(x, i, GF_SLAST);
        g->sum_lnn_delta = gix_get(x, i, GF_SLNNDT);
        g->sum_lnn_bits = gix_get(x, i, GF_SLNNVAL);
    }
    if (want & GW_SERIES)
        g->series = gx_series(p, i);
}

/* pin: the index and tombstones are read from a copy made when they were checked (tsdb_options.pin_index), not
   from the mapping; the caller sets p->verify (granule checksums, tsdb_options.verify_checksums) */
int part_open(int dirfd, const char *name, bool pin, part **out);
int part_open_as(int dirfd, const char *file, const char *name, bool pin, part **out);
/* the position range a part writer begun on this thread takes (set around a flush; a merge sets its own) */
extern __thread uint64_t cur_fno_lo, cur_fno_hi;
bool part_index_intact(const part *p); /* an .ec part asks ec_index_intact */
/* part_index_intact for a part whose index is in its own mapping: what part_index_intact does for a .part */
bool part_map_intact(const part *p);
/* Copies the tombstones the open just checked (src: nt of them) out of the map, unless icopy holds them: 0 or NOMEM. */
int part_own_tombs(part *p, const tomb *src);
/* part_index_intact; a part that fails it is marked damaged, logged and counted once (st_broken_parts) */
bool part_checked(struct eng *db, part *p, const char *what);
/* A merge could not decode a granule of p: marks it damaged, logs and counts it once (in memory only) */
void part_mark_payload(struct eng *db, part *p, const char *what);
/* A fault under p's mapping (part_mark_fault) is counted in db's st_broken_parts once, by the first of part_checked,
 * part_mark_payload or the statistics' walk of the part list that sees it. */
void part_count_fault(struct eng *db, const part *p);
void part_ref(part *p);
void part_unref(part *p);
/* Decodes a granule: timestamps, and values (if v) as slots of `type`, into buffers of room for cap rows; checks
 * the granule's checksum first if verify. A count above cap or the part's granule size is TSDB_ERR_CORRUPT: without
 * pin_index the count is read in the mapping, where a write to the file can change it between the load that sized
 * the caller's buffers and the one in g, so cap is what the buffers hold, never a count loaded before. Without
 * verify, timestamps that do not strictly increase within g's [ts_min, ts_max] are TSDB_ERR_CORRUPT too (damage the
 * checksum would have caught): every reader may take the rows as sorted and inside the entry's ends. g holds at
 * least GW_LOC, which loads those ends. */
int granule_read(codec_ctx *c, const part *p, const granule *g, int type, int64_t *ts, void *v, size_t cap,
                 bool verify);
/* granule_read for a part whose granule bytes are in its mapping (a .part); an .ec part's go through ec_granule_read */
int granule_read_map(codec_ctx *c, const part *p, const granule *g, int type, int64_t *ts, void *v, size_t cap,
                     bool verify);
/* The decode of granule_read from the block's bytes blk (g->ts_len + g->val_len of them, wherever they were read
 * from): the checks of count against cap and the part's granule size, the checksum if verify, the counters. */
int granule_decode(codec_ctx *c, const part *p, const granule *g, const uint8_t *blk, int type, int64_t *ts, void *v,
                   size_t cap, bool verify);
/* the same for entry i: decodes its GW_LOC fields into *g first. Out of line on purpose: inlined, the entry's
 * decoding changes how the compiler lays out a caller's per-row loop (TWA lost 12% that way). */
int granule_read_at(codec_ctx *c, const part *p, uint32_t i, int type, int64_t *ts, void *v, size_t cap, bool verify,
                    granule *g);
extern atomic_uint_fast64_t granule_checks; /* granule checksums computed, for tests */
#ifdef TSDB_TEST_HOOKS
extern __thread uint64_t *cur_granule_checks; /* worker-local accumulator folded once on worker exit */
static inline void granule_checks_add(uint64_t n)
{
    uint64_t *gc = cur_granule_checks;
    if (gc)
        *gc += n;
    else
        atomic_fetch_add_explicit(&granule_checks, n, memory_order_relaxed);
}
#else
static inline void granule_checks_add(uint64_t n) { (void)n; }
#endif
/* test hook: runs where a reader has used the counts of entries from i of p (without pin_index, in the mapping) and
 * is about to load them again (IX_*), so a test can change them in between, as a write to the file can */
enum { IX_SRC, IX_VISIBLE, IX_FITS, IX_COPY };
extern void (*_Atomic index_reload_hook)(const part *p, uint32_t i, int at);
#define IX_HOOK(p, i, at)                                                                                            \
    do {                                                                                                             \
        void (*h_)(const part *, uint32_t, int) = atomic_load_explicit(&index_reload_hook, memory_order_relaxed);   \
        if (h_)                                                                                                      \
            h_(p, i, at);                                                                                            \
    } while (0)

/* Hour cuts. A granule of a series also ends at a UTC hour edge e (a multiple of HOUR_CUT_MS) when at least
 * HOUR_CUT_MIN rows of it lie in the hour before e, [e - 1 h, e), so hourly buckets and local days (whole hours in
 * nearly every zone) are answered from granule statistics instead of decoding the granule that holds the edge. The
 * rule counts rows, not the rate of the last few (a burst would look dense) nor the class (a short retention keeps
 * slow series in class 0): a series of fewer rows an hour, steady or in bursts, keeps its 8192-row granules. A
 * writer counts the rows it was given, so a part that begins less than an hour's worth before an edge does not cut
 * there; merges do, once they see the hour. Part of the layout the writer makes, not of the format: readers take any
 * granule boundaries. A merge copies a granule only where the writer would cut its rows the same way
 * (pw_copy_fits, pw_hcut_before). 0: off. */
#ifndef HOUR_CUT_MIN
#define HOUR_CUT_MIN 3000
#endif
#define HOUR_CUT_MS 3600000
extern atomic_uint wal_rec_max_rows; /* 2^28; tests lower it to make a rows record split */
/* A replicated leader's rows record stays below this many rows (2^18: 5 MiB at 20 bytes a row), and a batch of as
 * many rows goes straight to parts: the driver sends whole records in one peer frame (PL_FRAME_MAX, 8 MiB), and a
 * record larger than that would never reach a replica, so the commit point would never pass it. Tests lower it. */
extern atomic_uint jr_rec_max_rows;
extern atomic_uint hour_cut_min; /* HOUR_CUT_MIN; tests set 0 to compare against the layout without hour cuts */
typedef struct part_writer {
    struct eng *db;
    int64_t partition;
    int fd;
    char tmp_name[64];
    uint8_t *buf;
    size_t len, cap;
    uint64_t off; /* file offset of buf[0] */
    granule *idx;
    size_t ng, idx_cap;
    uint64_t wal_seq;
    uint64_t fno_lo, fno_hi; /* the header's position range (pw_begin takes the flush's, a merge sets its own) */
    int64_t written_ms;
    uint32_t pend_series;
    int pend_type;
    size_t pend_n;
    int64_t *pend_ts;
    uint8_t *pend_v; /* slots of pend_type */
    uint32_t grows;
    int64_t cut_ms; /* > 0: granules end at multiples of it (GRANULE_CUT); 0 in a base partition */
    uint32_t hc_min;          /* > 0: hour cuts for series of at least this many rows an hour (HOUR_CUT_MIN) */
    uint32_t hk_series;       /* the series of the last rows given to the writer (emitted, pending or copied), */
    int64_t hk_hour, hk_end;  /* the hour of the last one (floor of ts / HOUR_CUT_MS) and where it ends, */
    uint64_t hk_cnt;          /* and how many of its rows given lie in that hour */
    int64_t *hk_buf;          /* stamps pw_copy_fits decoded: of entry hk_di of hk_dsrc, hk_dn of them */
    const struct part *hk_dsrc;
    uint32_t hk_di, hk_dn;
    int zstd_level;
    int value_codec;
    codec_ctx *cc;
    uint64_t rows;
    int64_t min_ts, max_ts;
    tomb *tombs; /* written after the index; sorted, disjoint per series */
    size_t nt;
    bool keep_empty;  /* write a part even with no rows and no tombstones (a merge's wal_seq anchor) */
    int *defer_fd;    /* pending parts: hand the fd over here, its writeback started, for the caller's fdatasync */
    int effort;       /* CODEC_FAST (pw_begin) or CODEC_MERGE */
    int64_t empty_ts; /* its min_ts = max_ts then */
    bool lf_on;       /* collect the latest table's fold list (pw_begin: when the engine has a table; merges clear it) */
    struct lfold *lf; /* per series of the rows given to pw_add, in series order */
    size_t nlf, lfcap;
    uint64_t ppos;    /* a merge's output on an ec cluster volume: its log position, recorded before it is named (R8) */
} part_writer;

int pw_begin(part_writer *w, struct eng *db, int64_t partition, uint64_t wal_seq);
/* Rows of one series of `type` (v in its slots); (series, ts) order across calls. */
int pw_add(part_writer *w, uint32_t series, int type, const int64_t *ts, const void *v, size_t n);
/* A summary granule (GT_SUMMARY, no payload bytes); flushes pending rows first. */
int pw_add_summary(part_writer *w, const granule *sg);
/* entry i of src, copied as it is */
int pw_copy_granule(part_writer *w, const part *src, uint32_t i);
/* Whether a merge may copy entry i of src next (g: its series, count and window) and keep the layout one writer
 * given its rows would make: no hour cut inside it, and with want_end (a short granule) *end set to the hour edge
 * after it where the writer cuts (INT64_MAX: none; then only a day cut or the end of the series' rows ends it, which
 * the caller checks). 1 yes, 0 no, < 0 an error. Decides from the count, window and longest gap between rows where
 * they suffice, else from the timestamps, decoded (and kept for pw_copy_granule's count of the hour). */
int pw_copy_fits(part_writer *w, struct part *src, uint32_t i, const granule *g, bool want_end, int64_t *end);
/* whether w ends its pending rows at an hour edge at or before t (a cut before a granule of their series) */
bool pw_hcut_before(const part_writer *w, int64_t t);
/* Tombstones for the trailer, sorted by (series, start) and disjoint per series; copied. */
int pw_set_tombs(part_writer *w, const tomb *t, size_t n);
int pw_finish(part_writer *w, uint64_t min_block, uint64_t max_block, uint32_t level, part **out);
/* As pw_finish, but the part stays under its tmp name until parts_commit. */
int pw_finish_pending(part_writer *w, uint64_t min_block, uint64_t max_block, uint32_t level, part **out);
/* Numbers pending parts and gives them their names, all or none even across a
 * crash. Caller holds publish_lock and publishes them before releasing it.
 * A failure once the commit may have reached the disk (the intent's or the
 * names' directory fsync, a rename) fails the engine (eng_fail): the caller
 * then discards the parts without publishing them, and parts_discard leaves
 * their files for the next open. */
int parts_commit(struct eng *db, part **ps, size_t n);
void parts_discard(struct eng *db, part **ps, size_t n);
int intents_recover(struct eng *db);
/* tests/test_intents.c: UNLINK_FIRST unlinks a rolled-forward intent before its renames are synced (the old order) */
enum { INTENTS_MUT_NONE = 0, INTENTS_MUT_UNLINK_FIRST, INTENTS_MUT_OVERWRITE, INTENTS_MUT_NO_OPEN_SYNC };
extern int intents_test_mutant;
/* A drop's parts (listed, in block order) retired as one step through a drop intent (part.c, "atomic drops").
 * drop_retire prepares the intent (write, fdatasync and pre-rename directory fsync) outside latest_rw and db->lock
 * with drop_intent_prepare, then validates the part list and calls drop_retire_prepared_locked under those locks;
 * drop_retire_parts_locked runs both together for callers that already hold db->lock. 0 with *done renamed (a rename
 * that failed the engine stops there; the open finishes them) and `intent` the file to unlink with drop_intent_done
 * after the caller's directory fsync ("" when none was written: one part, or a failed engine); an error with nothing
 * retired. `fail_stop`: a failed write of the intent fails the engine (drop_marker_logged: a DROP marker the replicas
 * carry out is already in the log); else it fails just the call. */
bool drop_needs_intent(size_t n);
int drop_intent_prepare(struct eng *db, char (*const names)[96], size_t n, char intent[64], bool fail_stop);
void drop_retire_prepared_locked(struct eng *db, struct part **ps, size_t n, char intent[64], size_t *done);
int drop_retire_parts_locked(struct eng *db, struct part **ps, size_t n, char intent[64], size_t *done,
                             bool fail_stop);
void drop_intent_done(struct eng *db, const char *intent);
bool drop_marker_logged(struct eng *db);
enum { DROP_MUT_NONE = 0, DROP_MUT_NO_INTENT, DROP_MUT_NO_SYNC, DROP_MUT_UNLINK_FIRST, DROP_MUT_TTL_REVERSE,
       DROP_MUT_SKIP_EC, DROP_MUT_DROP_FIRST, DROP_MUT_NO_SETTLED, DROP_MUT_NO_VALIDATE, DROP_MUT_EIO_AS_GONE,
       DROP_MUT_TTL_FAIL_STOP, DROP_MUT_TTL_UNLINK_FIRST, DROP_MUT_TWO };
extern int drop_test_mutant;
/* tests/test_drops.c: the intent's write fails with this errno; the engine acts as one with a DROP marker logged; the
 * open's existence check of this name, or its removal as a leftover, fails with EIO */
extern _Atomic int drop_test_intent_errno; /* atomics: the merge thread reads both while the test sets them */
extern _Atomic bool drop_test_marker;
extern const char *drop_test_eio_name;
extern _Atomic int drop_test_intent_fails; /* how often drop_test_intent_errno failed a write */
extern void (*drop_test_hook)(struct eng *db, const char *name, size_t at); /* after each rename of a drop */
extern void (*drop_test_intent_hook)(struct eng *db); /* inside drop_intent_prepare, between fdatasync and dir fsync */
/* tests/test_drops.c: the retention drop's renames are done, the directory fsync after them is next */
extern void (*drop_test_presync)(struct eng *db);
/* Exactly the names the engine gives part writers' tmp files and parts: what a cleanup at open may touch. */
bool part_tmp_name(const char *name);
bool part_file_name(const char *name);
bool intent_file_name(const char *name); /* an insert's intent, txn_<pid>_<n>.intent (versions 3 and 4 alike) */
/* R7's names (the engine writes them only with a tier; src/ecpart.h). The .ec part keeps its source's name and block
 * range (D2): p<partition>_<min>_<max>_<level>.ec; its temporary tmp_<pid>_<n>.ec; a retired one retired_<that>; the
 * source a swap renamed settled_p<partition>_<min>_<max>_<level>.part, kept until r7-keep releases it. */
bool ec_file_name(const char *name);
bool ec_tmp_name(const char *name);
bool ec_retired_name(const char *name);
bool settled_part_name(const char *name);
/* r7-iface's planted bugs (tests/test_ecnames.c --mutant NAME; the Makefile requires each to fail it): an .ec name
 * matched by its prefix and extension only; TSDB_TEST_TIER taken without TSDB_TEST_TIER_I_KNOW=1 */
enum { R7_MUT_NONE = 0, R7_MUT_NAMELOOSE, R7_MUT_TIERLOOSE };
extern int r7_mutant;
/* The first line of an intent of version 4 (a settle's swap, src/ecswap.c); version 3 is an insert's. */
#define INTENT_V4_HEAD "tsdb-intent 4 "
#define INTENT_V5_HEAD "tsdb-intent 5 " /* a replica's apply of MK_COLD (src/ecapply.c, src/ecswap.c) */
/* Checks an intent's last line ("end <xxh64 of everything before it>") and cuts it off: the body is then buf, a
 * NUL-terminated string without its last newline. false when it is torn or damaged (buf may be changed). */
bool intent_unseal(char *buf, size_t len);
bool wal_file_name(const char *name);    /* a WAL segment, wal_<16 lowercase hex>.log (memtable.c) */
void meta_tmp_make(char *buf, size_t cap); /* a volume add's own META temporary (db.c) */
bool meta_tmp_name(const char *name);      /* the engine's or an add's META temporary */
void pw_abort(part_writer *w);

/* Every range is half-open with an int64 end, so a row at INT64_MAX could never be read, counted or deleted:
   inserts refuse it (TSDB_ERR_INVALID) rather than keep a row no query reaches. A WAL written before this rule
   may still hold one; replay and flush keep it, as the build that acknowledged it did. */
#define TS_UNREACHABLE INT64_MAX

/* ---- series dictionary ---- */
struct cls_table;
/* Lock-free per-id snapshot arrays (names, lengths, types): grown by copy under d->lock; older snapshots stay alive
 * until series_close so lock-free readers (series_type, series_name, series_check) never UAF. */
typedef struct series_tab {
    struct series_tab *older;
    char **names;    /* [cap], inside this allocation (d->names mirrors the newest tab->names for db.c/volumes.c) */
    uint16_t *lens;  /* [cap], name lengths (<= 32767) */
    uint8_t *types;  /* [cap], tsdb_type per id */
    uint8_t *flags;  /* [cap], per-series creation flags (TSDB_SERIES_*) */
    uint32_t cap;
    uint32_t pad;
} series_tab;
typedef struct series_slot {
    uint32_t id1; /* id + 1, 0 = empty */
    uint16_t len; /* name length */
    uint16_t tag; /* upper 16 bits of hash: rejects mismatches without touching names[id] */
} series_slot;
typedef struct series_dict {
    pthread_mutex_t lock;        /* the hash table and appends into d->names/d->tab; never held across I/O */
    pthread_mutex_t append_lock; /* one append (or follower's reload) at a time, across its I/O; before lock */
    const char *file;
    int fd;
    bool fsync;
    _Atomic(series_tab *) tab; /* current lock-free snapshot; older snapshots freed by series_close */
    char **names;              /* mirrors tab->names (under lock) for db.c/volumes.c name adoption/retirement */
    uint8_t *types;            /* mirrors tab->types (under lock) */
    uint8_t *flags;            /* mirrors tab->flags (under lock) */
    size_t cap;
    atomic_uint count;
    series_slot *table; /* open addressing; id1 = id + 1, 0 = empty */
    size_t tcap;
    uint64_t seed;   /* random per open: names chosen to collide cannot be planted (nothing persists the hash) */
    uint64_t file_off; /* bytes of SERIES already loaded */
    uint64_t last_off; /* where the last record loaded starts (a reload checks it is still there) */
    uint32_t last_check; /* and its check field */
    bool broken;       /* an append failed (under lock): the file may end in a torn record, append no more */
    bool tail_pending; /* a writer's open found a torn tail after file_off: cut by series_cut_tail, not before */
    /* test hook (tsdb_test_dict_fault), read atomically: called at the DICT_AT_* points; nonzero at DICT_AT_ADD
     * fails that add as if memory ran out */
    int (*test_fault)(void *arg, int point, const char *name);
    void *test_fault_arg;
    /* a leader's gate (db.c installs it; replica.c jr_dict_series/jr_dict_state): called under append_lock with the
     * id the name will get, after every check and before the record is written (its marker, then the commit point);
     * non-zero refuses the create with nothing written and the id not taken */
    int (*before_append)(void *arg, uint32_t id, const char *name, size_t len, int type, uint8_t flags);
    void *before_arg;
    /* Called under append_lock right before a plain create (pre_sync == NULL) publishes its id (S7: lossy rules). */
    int (*on_plain_create)(void *arg, uint32_t id, const char *name, size_t len, int type);
    void *on_plain_create_arg;
    bool keep_names;      /* series_close leaves the name strings: tsdb_series_name pointers outlive a retired engine */
    uint32_t keep_prefix; /* series_close leaves [0..keep_prefix): borrowed from or handed to another engine */
} series_dict;
enum { DICT_AT_ADD = 1, DICT_AT_FAILED = 2, DICT_AT_RELOAD = 3 };

/* The series dictionary (file SERIES) and the state names (file STATES) are both these. */
int series_open(series_dict *d, int dirfd, const char *file, bool read_only, bool fsync);
int series_reload(series_dict *d, int dirfd); /* readers: names appended by the writer since */
int series_cut_tail(series_dict *d); /* a writer's open, once its checks passed: cuts the torn tail it found */
/* before a torn tail is cut: the bytes [off, off + len) of the file read again from the disk equal `tail`, or
 * TSDB_ERR_IO (series.c) */
int tail_confirm(int dirfd, const char *file, const uint8_t *tail, uint64_t off, size_t len);
void series_close(series_dict *d);
/* create: make a missing name, of `type` and `flags` (an existing name of another type/flags is TSDB_ERR_INVALID) */
int series_get(series_dict *d, const char *name, bool create, int type, uint32_t *id);
int series_get_ex(series_dict *d, const char *name, bool create, int type, uint8_t flags, uint32_t *id);
/* Like series_get_ex, plus calls pre_sync(pre_ctx, next_id) under d->append_lock before appending a new SERIES
 * record (skipping d->before_append when pre_sync != NULL so S5 emits a single MK_LOSSY create marker) and calls
 * post_sync(pre_ctx, rc) after the SERIES record is synced/published (still under d->append_lock) whenever pre_sync
 * returned 0. */
int series_get_ex_hook(series_dict *d, const char *name, bool create, int type, uint8_t flags, uint32_t *id,
                       bool *created, int (*pre_sync)(void *ctx, uint32_t id), void (*post_sync)(void *ctx, int rc),
                       void *pre_ctx);
const char *series_name(series_dict *d, uint32_t id);
int series_type(series_dict *d, uint32_t id);  /* -1 for an unknown id */
int series_flags(series_dict *d, uint32_t id); /* -1 for an unknown id, else uint8 flags */
/* Also the batch's class (cls_uniform's answer, -2 when a series is fresh), from the class bytes of ct. */
bool series_check(series_dict *d, const uint32_t *series, uint32_t cs, size_t n, int type, struct cls_table *ct,
                  int *ucls);

/* ---- working memory of multi-series tasks (multi.c) ----
 * A series that is not at the head of a multi-series request runs with a budget: where it would allocate more
 * (bucket accumulators, collected rows) it gives up with TSDB_ERR_DEFER and is run again at its turn, streaming,
 * as a single request. NULL on single-series paths. */
#define TSDB_ERR_DEFER (-100)
/* A leader's write whose outcome is unknown: it was appended (and may be committed and applied by the replicas), but
 * the leader was deposed or its engine failed while it waited for the commit point. Engine-internal: never sent as
 * UNAVAILABLE or MOVED, which promise "definitely not applied"; tsdbd answers it as a crash does (PLAN D12: the
 * request's connection is closed without an answer). */
#define TSDB_ERR_INDETERMINATE (-110)
typedef struct qbudget {
    size_t bytes;
} qbudget;
extern __thread const qbudget *cur_budget;
extern size_t multi_defer_bytes, multi_defer_rows; /* 16 MiB, 65536; tests lower them to force deferral */
/* the most bounds one series of a TRIM request may keep: what one client request carries (tests lower it) */
extern size_t multi_max_bounds;
/* test hook: runs in tsdb_query_multi once the helpers were woken, before the caller conducts (a caller preempted
 * there, which tests make certain) */
extern void (*_Atomic multi_open_hook)(void);
/* test hook: runs in a merge with no lock held, at 0 just before its output is named (pw_finish) and at 1 just
 * after (named, the directory synced), before merge_commit_locked */
extern void (*_Atomic merge_hook)(int at);

/* Threads for a query step that decodes `rows` rows in `items` independent pieces (granules): one per
 * query_rows_per_thread rows, at most one per item and query_threads. Small reads are fastest on the calling
 * thread alone (no wake-up, no cache traffic), large ones on many. Every query kind that fans out uses it; what a
 * thread folds does not depend on the count (results are bit-identical at any count). query_rows_per_thread is
 * QUERY_ROWS_PER_THREAD, measured with tools/threads-bench (docs/design.md has the sweep); the bench changes it.
 * On a 7950X no window size was slower than one thread at 8192 or 16384 rows per thread; 16384 is as fast over
 * the sweep (geometric mean 0.32 of one thread at 32 threads for both) and wakes half the helpers for small
 * windows, which leaves them to other queries. */
#define QUERY_ROWS_PER_THREAD 16384
/* A TWA decodes and integrates every row (areas, gaps): about 12 times an aggregate's work per row, so its rows
 * count that many times over (threads-bench: 105 us against 8.1 us for one granule). */
#define TWA_ROW_WEIGHT 12
extern uint64_t query_rows_per_thread;
extern _Atomic int query_threads_peak; /* test hook: the most threads query_threads_for has returned (tests reset it) */
int query_threads_for(const eng *db, uint64_t rows, size_t items);
static inline bool qbudget_ok(size_t bytes)
{
    const qbudget *b = cur_budget;
    return !b || bytes <= b->bytes;
}

/* ---- query scheduler (sched.c) ---- */
typedef struct sched sched;
typedef struct sjob sjob;
/* One request's share of the scheduler: its jobs, the threads working for it and its cancel flag. Lives on the
 * stack of the call that began it (qs_begin, tsdb_query_multi). */
typedef struct sgroup {
    sched *s;
    struct sgroup *next, *prev, *outer;
    sjob *jobs; /* open or running, newest first */
    int cap;    /* threads working for it at most */
    int active; /* threads working for it now: the one that began it and its helpers */
    uint64_t seq;
    bool linked;
    bool counted; /* an outermost group: counted in the scheduler's live requests */
    union { atomic_int cancel; uint64_t cancel_word_; };
} sgroup;
struct sjob {
    sched *s;
    sjob *next;
    sgroup *g;
    void (*fn)(void *arg, int i);
    void *arg;
    int want;     /* participants at most, the caller included */
    int helpers;  /* helpers inside fn now */
    int ids;      /* helpers that joined so far */
    uint64_t opens;
    bool open, closing, shared, implicit, saved_helper;
    sjob *saved_job;
    sgroup own; /* the group of a job opened outside any */
    pthread_cond_t done;
};
extern __thread sgroup *cur_group;
sched *sched_new(int query_threads, int request_threads);
void sched_free(sched *s);
int sched_helpers(const sched *s);
int sched_request_threads(const sched *s);
/* Begins a group on this thread (cap <= 0: request_threads); jobs opened under it belong to it. */
void sched_group_begin(sched *s, sgroup *g, int cap);
void sched_group_end(sgroup *g);
void sched_cancel(sgroup *g);
/* Runs fn(arg, i) on the caller (i == 0) and on up to n - 1 helpers, within the group's cap; fn claims items until
 * none are left. Returns the participants. */
int sched_run(sched *s, int n, void (*fn)(void *arg, int i), void *arg);
/* The parts of sched_run, for a caller that does other work while helpers run fn (tsdb_query_multi): open, then
 * reopen whenever fn may find items again after a helper found none, then close (waits for the helpers). */
void sched_open(sched *s, sjob *j, int want, void (*fn)(void *arg, int i), void *arg);
void sched_reopen(sjob *j);
void sched_close(sjob *j);
/* After each item of fn: 0 go on; 1 return now (a helper another group needs); TSDB_ERR_STOPPED the group was
 * cancelled. */
int sched_leave(void);
/* Lightweight cancellation check without helper rebalancing side effects. */
bool sched_cancelled(void);
/* Decode buffers: cached per helper thread (helpers join and leave often), malloc'd elsewhere. One slot per
 * buffer that is live at once (0..3). */
void *qscratch_get(int slot, size_t bytes);
void qscratch_put(void *p);

/* ---- statistics (stats.c, docs/design-stats.md) ----
 * Query counters: one block per (thread, handle), written by its owner with plain relaxed stores, summed by readers.
 * Storage numbers: list changes push an event (db->lock held), a sweeper thread walks each part's index once. */
typedef struct qreg qreg;
enum { QC_QUERIES, QC_ROWS_DECODED, QC_ROWS_STATS, QC_ROWS_MEM, QC_BYTES_READ, QC_PARTS, QC_GRANULES,
       QC_GRANULES_STATS, QC_RESULT_ROWS, QC_NS, QC_N };
qreg *qreg_new(void);
void qreg_close(qreg *r); /* the handle's reference: blocks of threads that outlive the handle stay valid */
void qreg_add(qreg *r, const uint64_t v[QC_N], uint64_t sid); /* sid != 0: the series is a candidate for the hot-reads list */
void qreg_hot_note(qreg *r, uint64_t sid); /* the same for a series read inside a multi call */
void qreg_totals(qreg *r, uint64_t out[QC_N]);

struct estats;
struct tlist; /* stats_priv.h */
int tlist_make(const char *const *prefixes, size_t n, struct tlist **out);
void tlist_unref(struct tlist *t);
/* The tenant list the sweeper counts by (a copy of the strings is made); the sweeper applies it at its next tick. */
int eng_set_tenants(eng *db, const char *const *prefixes, size_t n);
/* One volume's numbers of the tenant with number `no` (volumes.c finds the number in the handle's list): the 17
 * counters of tsdb_tenant_stats from `series` to `resident_bytes` in their order, the flags (TSDB_TENANT_PARTIAL), and
 * the age of the oldest stale partition. Starts a lazy sweeper. */
int eng_tenant_fill(eng *db, uint32_t no, uint64_t v[17], uint32_t *flags, uint64_t *stale_s);
/* The hot lists of one volume (local ids): rows written, worst bytes per row, merged into the aggregates. */
void eng_hot_collect(eng *db, void *writes_agg, void *bpr_agg, uint64_t sid_base);
/* Test hooks (tests/test_stats.c): the ring holds this many events (at most its size, 4096) so a test can overflow
 * it; the sweeper does not run while stats_pause is set; tsdb_series_stats stops after the chunk in which its index
 * probes pass this number (default 100 million). */
extern atomic_uint stats_ring_cap;
extern atomic_uint stats_pause;
extern atomic_size_t stats_test_alloc_cap; /* tests: the tenant side's big allocations above this many bytes fail (0: off) */
extern void (*_Atomic stats_test_step_hook)(size_t n, bool forced); /* tests: the sweeper calls it after listing the n queued partitions */
extern atomic_uint_fast64_t stats_open_reconciles;
extern atomic_uint_fast64_t sstats_budget;
extern atomic_int_fast64_t stats_hot_clock_ms; /* tests: nonzero is "now" in ms for the hot-list windows and the HLL hours */
void stats_start(eng *db, bool reconcile); /* idempotent; does nothing with stats = -1 */
void stats_open_done(eng *db); /* the open no longer changes the part list without db->lock: the sweeper may reconcile */
void stats_stop(eng *db);
void stats_push(eng *db, part *p, int kind); /* db->lock held (or the open, single-threaded) */
enum { STAT_EV_ADD = 1, STAT_EV_REMOVE = 2 };
void stats_list_swapped(eng *db); /* a follower replaced its whole list */
void stats_fill(eng *db, tsdb_volume_stats *vs);
int stats_settle(eng *db, int timeout_ms);
/* per-series numbers of one chunk of ids (sorted ascending, at most 256) from one cut of the engine */
typedef struct sscx sscx;
sscx *sscx_open(eng *db);
void sscx_close(sscx *x);
void sscx_run(sscx *x, const uint32_t *ids, size_t m, tsdb_series_stat *out, uint64_t *probes, bool resident);

/* One outermost query's statistics and scheduler group (volumes.c). */
typedef struct qrun {
    qstats q;
    qreg *reg; /* the handle's counters, NULL: not counted */
    tsdb_sid sid; /* the one series the query reads (0: none or many): a candidate for the hot-reads list */
    bool outer;
    struct timespec t0;
    sgroup g; /* the threads it may use (request_threads); a query inside a multi call uses the call's */
} qrun;
/* For tsdb_query_multi: begins the call's group (cap <= 0: request_threads) and totals; the end sets
 * tsdb_last_query_stats. */
void query_run_begin(tsdb *t, qrun *r, int cap);
void query_run_end(qrun *r, int type, uint64_t result_rows);
sched *query_sched(tsdb *t);
void query_note_series(tsdb *t, tsdb_sid id); /* a series read by a multi call: a candidate for the hot-reads list */

/* ---- memtable + WAL (memtable.c) ---- */
/* Per-memtable bump arena for series row arrays (ts, v, lsn packed into one cap * 24 B block).
 * Small/medium capacities (4..128 rows) are carved from geometrically growing chunks (64 KiB..4 MiB) with
 * per-size-class free lists for growth/rollback reuse; medium capacities (256..4096 rows) use standalone
 * mt_big blocks freed immediately on growth; larger series (> 4096 rows, lgcap == MT_CHUNKED_LG) grow in
 * fixed 4096-row (96 KiB) mt_big blocks held in mt_big_vec so growth past 4096 rows never copies rows under
 * buf_lock. */
#define MT_INIT_CAP 4u
#define MT_INIT_LG 3u          /* mt_cap: (1 << 3) >> 1 == 4 */
#define MT_ARENA_MAX_LG 8u     /* mt_cap: (1 << 8) >> 1 == 128 (3 KiB per block) */
#define MT_SLAB_N (MT_ARENA_MAX_LG - MT_INIT_LG + 1)
#define MT_BIG_PAD 64u         /* 1 cache-line stagger between ts, v, lsn in mt_big to avoid 4 KiB L1D set aliasing */
#define MT_BIG_CHUNK_SHIFT 12u /* 4096 rows (~96 KiB) per chunked mt_big block */
#define MT_BIG_CHUNK_CAP (1u << MT_BIG_CHUNK_SHIFT)
#define MT_BIG_CHUNK_MASK (MT_BIG_CHUNK_CAP - 1u)
#define MT_BIG_MAX_FLAT_LG 13u /* mt_cap: (1 << 13) >> 1 == 4096 */
#define MT_CHUNKED_LG 255u     /* sentinel lgcap: s->vec holds chunked 4096-row mt_big blocks */

typedef struct mt_chunk {
    struct mt_chunk *next;
    size_t cap;  /* usable bytes in data[] */
    size_t used; /* bumped bytes in data[] */
    uint64_t pad;
    uint8_t data[];
} mt_chunk;
_Static_assert(sizeof(mt_chunk) == 32, "mt_chunk keeps 32-byte alignment");

typedef struct mt_big {
    struct mt_big *prev, *next;
    size_t bytes; /* total allocation size (sizeof(mt_big) + cap * 24 + 2 * MT_BIG_PAD) */
    uint64_t pad;
    uint8_t data[];
} mt_big;
_Static_assert(sizeof(mt_big) == 32, "mt_big keeps 32-byte alignment");

typedef struct mt_big_vec {
    struct mt_big_vec *prev, *next; /* doubly-linked on memtable.vec_head for bulk mt_unref */
    uint32_t nblks, cap_blks;       /* allocated 4096-row mt_big blocks and pointer array capacity */
    mt_big **blks;                  /* each block holds ts[4096], pad, v[4096], pad, lsn[4096] */
} mt_big_vec;

/* mt_series.fl (latest.c, design-latest.md 2.2): kept by mt_add when it is given the series' type */
enum { MTF_HAS_NN = 1, MTF_HAS_NULL = 2, MTF_NN_STALE = 4 };
typedef struct mt_series {
    union {
        struct {
            int64_t *ts;
            uint64_t *v;   /* slots, zero-extended */
            uint64_t *lsn; /* WAL sequence of each row; increasing, 0 when already durable */
        };
        struct {
            mt_big_vec *vec; /* valid when lgcap == MT_CHUNKED_LG */
            uint64_t _vec_pad1;
            uint64_t _vec_pad2;
        };
    };
    uint32_t n;
    uint32_t pend;   /* rows a reservation counted for the insert under way (mt_reserve_rows), 0 between inserts */
    uint32_t top_nn; /* index of the newest non-null row (the later one on equal timestamps), with MTF_HAS_NN */
    bool sorted;     /* non-decreasing ts, in insertion order */
    uint8_t fl;      /* MTF_*: a non-null row was added; a null was added; the newest non-null row was overwritten by a null */
    uint8_t type;    /* the series' type once a row was added with tracking (fl != 0), else 0 */
    uint8_t lgcap;   /* 0: none; 3..8: arena slab; 9..13: flat mt_big (256..4096); MT_CHUNKED_LG: chunked mt_big_vec */
} mt_series;
_Static_assert(sizeof(mt_series) == 40, "mt_series stays 40 bytes");

static inline int64_t *mt_blk_ts(mt_big *b) { return (int64_t *)b->data; }
static inline uint64_t *mt_blk_v(mt_big *b)
{
    return (uint64_t *)(b->data + (size_t)MT_BIG_CHUNK_CAP * sizeof(int64_t) + MT_BIG_PAD);
}
static inline uint64_t *mt_blk_lsn(mt_big *b)
{
    return (uint64_t *)(b->data + (size_t)MT_BIG_CHUNK_CAP * (sizeof(int64_t) + sizeof(uint64_t)) + 2 * MT_BIG_PAD);
}
static inline size_t mt_series_cap(const mt_series *s)
{
    if (__builtin_expect(s->lgcap == MT_CHUNKED_LG, 0))
        return (size_t)s->vec->nblks << MT_BIG_CHUNK_SHIFT;
    return (size_t)(((uint64_t)1 << s->lgcap) >> 1);
}
static inline int64_t mt_series_ts(const mt_series *s, size_t idx)
{
    if (__builtin_expect(s->lgcap == MT_CHUNKED_LG, 0))
        return mt_blk_ts(s->vec->blks[idx >> MT_BIG_CHUNK_SHIFT])[idx & MT_BIG_CHUNK_MASK];
    return s->ts[idx];
}
static inline uint64_t mt_series_v(const mt_series *s, size_t idx)
{
    if (__builtin_expect(s->lgcap == MT_CHUNKED_LG, 0))
        return mt_blk_v(s->vec->blks[idx >> MT_BIG_CHUNK_SHIFT])[idx & MT_BIG_CHUNK_MASK];
    return s->v[idx];
}
static inline uint64_t mt_series_lsn(const mt_series *s, size_t idx)
{
    if (__builtin_expect(s->lgcap == MT_CHUNKED_LG, 0))
        return mt_blk_lsn(s->vec->blks[idx >> MT_BIG_CHUNK_SHIFT])[idx & MT_BIG_CHUNK_MASK];
    return s->lsn[idx];
}

/* A flushed memtable's series and their newest timestamps, while its WAL segment may still be replayed (classes.c) */
struct cls_wtail {
    struct cls_wtail *next;
    uint64_t seq;
    uint64_t fno_end; /* the end of its segment's positions: a leader keeps it while a replica may hold one below */
    int64_t min_ts;   /* minimum row timestamp in this segment (INT64_MIN if empty/unknown/folded) */
    size_t n;
    size_t bytes; /* allocated (tsdb_free_big) */
    bool sorted;  /* ids sorted (with max): only once a fold or a switch needed it (wtail_sort, under flush_lock) */
    uint32_t *ids;
    int64_t *max;
};

typedef struct memtable {
    atomic_int refs;
    mt_series *s; /* indexed by series id */
    uint32_t scap;
    bool s_map; /* s is an anonymous mapping (zero pages, grown by mremap: mt_reserve); else malloc'd */
    uint32_t *ids; /* series present, first-insert order */
    uint32_t nids, idcap;
    uint32_t *fresh_ids;       /* undecided series registered in m (cls_classify_active O(1) steady state, P-42) */
    uint32_t nfresh, fresh_cap;
    bool fresh_overflow;       /* OOM growing fresh_ids: fall back to scanning ids */
    mt_chunk *chunks;          /* arena chunks (head is active bump chunk), freed in bulk by mt_unref */
    size_t chunk_next;         /* next chunk target size (64 KiB -> 256 KiB -> 1 MiB -> 4 MiB) */
    void *free_blk[MT_SLAB_N]; /* recycled arena blocks per size class (4..128 rows) */
    mt_big *big_head;          /* standalone flat blocks for series with cap 256..4096 */
    mt_big_vec *vec_head;      /* chunked block vectors for series with cap > 4096 */
    size_t rows;
    int64_t min_ts, max_ts;
    uint64_t wal_seq;
    int64_t created_ms;
    uint64_t fno_lo, fno_hi; /* the smallest first and largest last number of the rows records it took; 0, 0: none */
    uint64_t fno_end;        /* a sealed memtable: the next number at its seal, the end of its segment (FNO bound) */
    uint64_t fno_start;      /* a writer's: the next number when it became the active one, the start of its segment */
    struct ppos_mt *ppos;    /* an ec cluster volume's: base partition -> highest fno of its rows (src/ppos.h, r8d) */
} memtable;

extern void (*mt_test_unref_hook)(const memtable *m); /* test hook (tests/test_flush_tail.c): runs on last mt_unref */
#ifdef TSDB_TEST_HOOKS
extern uint64_t mt_test_big_live; /* live mt_big blocks across memtables (tests/test_flush_tail.c) */
int mt_arena_mutant_parse(const char *name);
void mt_arena_mutant_set(int mut);
#endif

/* Rows of one series copied out of a memtable, or decoded out of a part around a deletion (snapshot_prepare): sorted
 * by ts, those of one timestamp in the order they were written; v in slots of the series' type. */
typedef struct mem_run {
    int64_t *ts;
    uint8_t *v;
    size_t n;
    uint32_t at; /* the granule of its part that it begins with, which places it among the part's others; 0: a memtable's */
} mem_run;

/* Rows [lo, hi) of r, slots of w bytes: a view, with r's place */
static inline mem_run mem_run_cut(const mem_run *r, size_t lo, size_t hi, size_t w)
{
    return (mem_run){r->ts + lo, r->v + lo * w, hi - lo, r->at};
}

typedef struct part_list {
    part **p;
    size_t n, cap;
} part_list;

memtable *mt_new(uint64_t wal_seq);
void mt_ref(memtable *m);
void mt_unref(memtable *m);
/* v: slots of width w (4 or 8). lsn0: WAL sequence of the first row (the rest
 * follow), 0 for rows that are durable already.
 * type: the series' type (every row of one call has it), which makes mt_add keep the latest table's flags
 * (mt_series.fl, top_nn); -1: no tracking (replay and follower memtables, which no lookup reads) */
int mt_add(memtable *m, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v, size_t w, size_t n,
           uint64_t lsn0, int type);
/* only rows with a WAL sequence <= visible; values as slots of width w */
int mt_copy_raw(const memtable *m, uint32_t id, int64_t start, int64_t end, uint64_t visible, mem_run *out,
                bool *sorted_out);
int mt_finish(mem_run *out, size_t w, bool sorted, ts_mode mode);
int mt_collect(const memtable *m, uint32_t id, size_t w, int64_t start, int64_t end, uint64_t visible, ts_mode mode,
               mem_run *out);
void mem_run_free(mem_run *r);
void mt_note_fno(memtable *m, uint64_t first, size_t n);
int mt_flush(struct eng *db);
int mt_flush_ex(struct eng *db, const mk *marker, uint64_t *fno); /* mt_flush with a marker as the new segment's first record */
int mt_flush_held(struct eng *db, const mk *marker, uint64_t *fno); /* the same, flush_lock held by the caller */
extern void (*eng_test_drop_hook)(struct eng *db, int at); /* test hook: a leader's DROP; at 0 before flush_lock, 1 between
                                                            * its marker and the retire */
int mem_insert(struct eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v, size_t w,
               size_t n, int type);
int mem_insert_ex(struct eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v, size_t w,
                  size_t n, int type, uint32_t write_flags);
/* WAL records, version 2 (format 9; kind 2 from format 10, docs/design-cdc.md 2.1):
 *   [u32 len | kind << 28][u32 header check][u64 hash][u64 fno][i64 commit_ms][payload]
 * kind 0, rows: len = rows (below 2^28), payload rows of 20 bytes (u32 series, i64 ts, u64 slot); takes len numbers.
 * kind 1, marker: len = payload bytes (a multiple of 4, at least 8), payload u16 type, u16 flags, u32 span, then the
 * type's body; takes span numbers (at least 1). A replay or a follower skips the markers it does not apply and
 * continues the numbering. The hash covers fno, commit_ms and the payload; the header check covers the first word and
 * the hash and binds the record to its segment and offset. wal_record returns the size of the record at segment offset
 * `off`, or 0 when it is torn or absent. */
#define WAL_HDR 32
#define WAL_ROW 20
#define WAL_KIND_ROWS 0
#define WAL_KIND_MARKER 1
#define WAL_KIND_COL 2
#define WAL_MARKER_HDR 8 /* type, flags, span */
/* WAL_KIND_COL payload:
 *   [u32 nrows][u8 flags][u8 pad (0..3)][u16 rsv=0][u32 cs][u32 uncomp_len][body][zero pad]
 * body (uncompressed): [u32 delta_ids[n] if !SINGLE] [i64 ts0 + (n-1) x (i32|i64) delta_ts] [vals[n * (4|8)]] */
#define WAL_COL_HDR 16
#define WAL_COL_SESS_BYTES 24 /* u8 session[16] + u64 seq immediately after WAL_COL_HDR when WAL_COL_SESSION set */
#define WAL_COL_SINGLE 1u
#define WAL_COL_VAL4   2u
#define WAL_COL_TS32   4u
#define WAL_COL_ZSTD   8u
#define WAL_COL_SESSION 16u
#define WAL_COL_FLAGS_MASK (WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_TS32 | WAL_COL_ZSTD | WAL_COL_SESSION)
#define WAL_COL_MIN_ROWS 256u
#define WAL_COL_MAX_UNCOMP (32u << 20)
typedef struct wal_rec {
    uint32_t kind;
    uint32_t n;             /* rows (ROWS), or payload bytes (MARKER, COL) */
    uint64_t fno;           /* the first number it takes */
    uint64_t span;          /* how many: rows (ROWS, COL), or the marker's span */
    int64_t commit_ms;
    const uint8_t *payload; /* the rows, marker payload (type first), or columnar payload */
    uint16_t mtype, mflags; /* a marker's */
} wal_rec;
static inline bool wal_rec_is_rows(const wal_rec *r) { return r->kind == WAL_KIND_ROWS || r->kind == WAL_KIND_COL; }
typedef struct wal_col_rows {
    uint32_t nrows;
    uint32_t cs;   /* valid when ids == NULL */
    uint32_t *ids; /* NULL if WAL_COL_SINGLE; else nrows series ids */
    int64_t *ts;   /* nrows timestamps */
    void *vals;    /* nrows values of width w (4 or 8 bytes) */
    size_t w;      /* 4 or 8 */
    bool has_session;
    uint8_t session[16];
    uint64_t seq;
    void *heap;    /* single backing allocation; release via wal_col_rows_free */
} wal_col_rows;
/* Extracts (session, seq) from a validated WAL_KIND_COL payload if WAL_COL_SESSION is set. */
bool wal_col_session(const uint8_t *payload, size_t payload_len, uint8_t session[16], uint64_t *seq);
bool wal_col_header_valid(const uint8_t *payload, size_t payload_len, uint32_t *nrows_out);
int wal_col_decode(const uint8_t *payload, size_t payload_len, void *dctx, wal_col_rows *out);
void wal_col_rows_free(wal_col_rows *r);
size_t wal_record(const uint8_t *p, size_t avail, uint64_t seq, uint64_t off, wal_rec *r);
bool wal_head_valid(const uint8_t *h, uint64_t seq, uint64_t off);
size_t wal_rec_size(const uint8_t *h);
void wal_reseal(uint8_t *rec, uint64_t seq, uint64_t off); /* tests: a record changed or moved, sealed again */
/* Whether a valid record starts anywhere in p[from, len) (p at segment offset
 * base): then a bad record before it is damage, not a torn tail. */
bool wal_valid_after(const uint8_t *p, size_t len, size_t from, uint64_t seq, uint64_t base);
/* Appends a marker record (the engine's side of the namespace events; no backend in S0: tests, and the hooks that
 * come later). *fno gets its first number. Durable when it returns, where the WAL syncs per write. */
int wal_marker(struct eng *db, uint16_t type, uint16_t flags, uint32_t span, const void *body, size_t body_len,
               uint64_t *fno);
/* Encodes `m` (marker.h) and appends it as one record (wal_marker); *fno gets its first number. */
int wal_marker_mk(struct eng *db, const mk *m, uint64_t *fno);
/* Encodes m[0..n) and appends them as consecutive records under one admission (all or none are buffered), then syncs
 * them once; *fno gets the first number, *last the last position. A non-zero return before the sync means nothing of
 * the batch is in the log. */
int wal_markers_mk(struct eng *db, const mk *m, size_t n, uint64_t *fno, uint64_t *last);
int wal_markers_mk_at(struct eng *db, const mk *m, size_t n, uint64_t *fno, uint64_t *last,
                      void (*at)(struct eng *, uint64_t, void *), void *arg);

/* The namespace-event hook (docs/design-ha-modes.md 2.1, M15): one call at each place a name or a file becomes
 * visible, in two phases. jr_intent runs before publish_lock is taken (a replicated backend appends the marker and
 * waits for its commit point there), jr_commit under publish_lock once block numbers are assigned (the ledger
 * backend of shared mode edits its ledger there). S0 has no backend: both do nothing and compile away, the call
 * sites are in place. `arg` is the event's payload (an `mk` or a part list), unused until a backend reads it. */
enum jr_kind {
    JR_COMMIT = 1, /* an insert, replace or delete committed its parts */
    JR_FLUSHED,    /* a memtable's parts were listed and its segment may go */
    JR_MERGE,      /* a merge replaced parts */
    JR_PURGE,      /* retired parts were deleted */
    JR_DROP,       /* tsdb_drop_before */
    JR_RETENTION,  /* a retention limit was appended */
    JR_DICT,       /* a SERIES, STATE or CLASSES record was appended */
};
/* Pre-staged COMMIT payload built outside jr_serial (jr_stage_prepare) and consumed by leader_commit. */
struct jr_staged {
    uint8_t *files;
    size_t files_len;
    uint64_t *keys;
    size_t n;
    uint8_t *sessions; /* optional encoded nsessions x 24 bytes (session[16] + u64 seq) */
    uint16_t nsessions;
};
/* JR_COMMIT's `arg`: the pending parts of the insert, replace or delete (op: enum mk_op of marker.h). */
struct jr_commit_arg {
    struct part **ps;
    size_t n;
    int op;
    struct jr_staged *staged; /* optional: pre-shipped/hardlinked outside jr_serial; consumed by leader_commit */
    uint32_t series;          /* MK_OP_DELETE / MK_OP_REPLACE: local series index (H2 change feed) */
    int64_t lo, hi;           /* MK_OP_DELETE / MK_OP_REPLACE: deleted [lo, hi) range (H2 change feed) */
};
/* The replicated backend (replica.c, "the leader side"; design-cluster.md 5.2): installed on a leader's engine by the
 * driver (tsdbd's cluster thread in R3, tests/test_replica.c here), NULL otherwise (then jr_intent does nothing).
 * The callbacks run on the writer's thread with no engine lock held except where said. */
struct jr_ops {
    void *ctx;
    /* sends the pending file `file` (the leader's tmp name, `size` bytes, in the volume directory) to every replica of
     * the ISR, which stages and syncs it under `mname` (replica_stage): the name the marker carries, a part name
     * p<partition>_<tag>_<n>_0.part (the partition is in no part file; the tag is commit_tag below); returns when they
     * have, or (a driver with ship_wait) once the file is queued to them */
    int (*ship)(void *ctx, struct eng *db, const char *file, const char *mname, uint64_t size);
    /* May be NULL. Called once after the last ship of a COMMIT (`failed`: a ship or a link failed, the COMMIT is not
     * appended): a driver whose ship only queues the file waits here for the COMMIT's files under one deadline (and
     * lets go of them when `failed`); past it the marker goes out and a replica without a file fetches it. */
    int (*ship_wait)(void *ctx, struct eng *db, int failed);
    /* the marker whose last position is `last` is durable at the leader: returns once the commit point passed it (the
     * driver's view), or an error (nothing is then published). May be NULL. The engine then waits for its own copy of
     * the commit point (eng_leader_commit) in any case: that wait is what a deposed leader ends (eng_leader_depose).
     * A driver that fails this wait because the leader was deposed calls eng_leader_depose first: a failed wait on a
     * leader that is not deposed fails the engine (the marker may be applied by a replica). */
    int (*wait)(void *ctx, struct eng *db, uint64_t last);
    /* admission (design-cluster.md 5.1 step 1): under buf_lock, for every record before it is buffered (rows: a batch of
     * `span` rows numbered fno .. fno + span - 1, which may join the open rows record; a marker: its fno and span),
     * after everything that can fail has (nothing can refuse the record once this returned 0). Non-zero refuses the
     * write with nothing buffered and the numbers not advanced; the code is the write's (definitely not applied: the
     * driver answers min_isr, not leading). The driver hands out the core's positions here (repl_write) under its core
     * mutex, which comes below buf_lock (buf_lock > core mutex > lead_mu, fail_lock: under it the driver may call
     * eng_leader_commit, eng_leader_depose and eng_fail, never anything that takes an engine lock above them), and
     * fails the volume if they are not `fno`. Must not block. May be NULL. */
    int (*admit)(void *ctx, struct eng *db, uint64_t fno, uint32_t span);
    /* May be NULL. What admit would answer for a marker now (0 or its code), with nothing handed out and no lock of
     * the engine held: a cluster settle asks before it puts the objects that only an admitted COLD marker names, so a
     * volume below min_isr, not leading or draining refuses it before a byte goes to the stripe (eng_leader_admits). */
    int (*admit_probe)(void *ctx, struct eng *db);
    /* May be NULL. 0 while a read of this volume may be answered from this engine now, else TSDB_ERR_UNAVAILABLE. Asked
     * with no lock of the engine held, for a write that changed nothing and so logged nothing (leader_unlogged). */
    int (*read_probe)(void *ctx, struct eng *db);
    /* the bytes of records just written to segment `seq` at offset `off` (whole records, sealed: byte for byte what the
     * segment holds), positions first .. last, called by the WAL writer role after its write() and before its
     * fdatasync (5.1 step 2), so the sender ships them while the leader syncs. Must not block (copy or queue); the
     * buffer is the engine's. May be NULL. */
    void (*bytes)(void *ctx, struct eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                  uint64_t last);
    /* the leader's own log is durable up to position `last` (its fdatasync returned; eng_wal_durable_fno says it from
     * now on): called by the WAL writer role after every sync of a leader's write, in position order, so the driver
     * counts the leader's durable end into the commit point (repl_synced) without polling. Must not block; may call
     * eng_leader_commit. May be NULL. */
    void (*synced)(void *ctx, struct eng *db, uint64_t last);
    /* a flushed WAL segment is about to be removed: the driver reads what it still needs (the records of the segment
     * not yet sent). Under flush_lock. */
    void (*seg_done)(void *ctx, struct eng *db, uint64_t seq);
};
int jr_intent(struct eng *db, enum jr_kind kind, const void *arg);
/* The rule for what follows a leader's marker: once it is committed every replica carries it out, whatever the leader
 * does, so a leader that cannot do its own part may not go on as if nothing had happened, and may not tell the client
 * that nothing did. A caller passes the result of the step after its marker through here: 0 stays 0, and so does any
 * code of an engine that is not a leader's; a failure of a leader's fails the engine (`what` names the step; only a
 * reopen, which takes the log from the replicas, puts the two in step again) and becomes TSDB_ERR_INDETERMINATE. What
 * can fail for lack of memory or of a file descriptor belongs before the marker, where a failure is a plain refusal. */
int leader_marked(struct eng *db, int rc, const char *what);
/* The same rule for a call whose steps fail the engine by themselves and know only "I/O error" (the appends to SERIES,
 * STATES and LOSSY, whose marker lies some calls below). `worked`: eng_check() was 0 when the call began. A leader's
 * engine that failed during the call may have failed behind the call's committed marker, so its TSDB_ERR_IO is
 * TSDB_ERR_INDETERMINATE; every other code, and a call on an engine that had failed before, stays what it is.
 * It is the last step of these calls, so it is also where their answer waits (leader_answer). */
int leader_outcome(struct eng *db, bool worked, int rc);
/* JR_RETENTION's `arg`, under ret_lock: the record that goes to RETENTION at `off` once its marker is committed */
struct jr_ret_arg {
    uint32_t series;
    int64_t limit_ms;
    uint64_t off;
};
/* A leader's dictionary changes (design-cluster.md C10, 5.4, 5.5): each is a marker, then the commit point, then the
 * file append; until then the id or record is held in memory only (a lookup does not see it), so a deposed leader
 * never has a record in its file that the new leader's history lacks at that place. jr_markers appends the n markers
 * and waits for the last one's commit point (0 at once without a replicated backend, as on a replica); the caller
 * holds the dictionary's own append lock across it. jr_dict_series and jr_dict_state are series_dict.before_append. */
int jr_markers(struct eng *db, const mk *m, size_t n, const char *what);
/* jr_markers in two steps: the append (*last: the batch's last position, 0 when nothing is replicated), then the wait
 * for its commit point, which needs none of the caller's locks (ecdigest_leader appends under ret_lock) */
int jr_markers_append(struct eng *db, const mk *m, size_t n, const char *what, uint64_t *last);
int jr_markers_wait(struct eng *db, uint64_t last, const char *what);
int jr_dict_series(void *db, uint32_t id, const char *name, size_t len, int type, uint8_t flags);
int jr_dict_state(void *db, uint32_t id, const char *name, size_t len, int type, uint8_t flags);
int jr_session(struct eng *db, const uint8_t session[16], uint64_t seq);
/* jr_commit: a leader's JR_COMMIT records the published COMMIT in its RSTATE (replica.c; the other kinds do nothing).
 * jr_precommit: under publish_lock right before the parts_commit of a COMMIT whose marker this thread appended: records
 * the COMMIT as `doing` (position, first block) in RSTATE. leader_rs_drop: after a leader's DROP retired its
 * partitions (eng_drop_before; drop_retire's jr_commit runs under db->lock, where no I/O belongs). Fail the engine on
 * a failed save. leader_rs_open: eng_leader_attach loads RSTATE (a promoted replica's) into db->lrs. leader_rs_kept:
 * after a leader's flush of segment `seq` (flush_lock): RSTATE's `kept` says that segments up to it hold nothing outside
 * the parts. rs_kept_seq: wal_open reads that bound (0 without RSTATE): it neither replays nor removes those segments
 * (a drop after their flush took their rows out of parts) and puts them on db->lk. */
void jr_commit(struct eng *db, enum jr_kind kind, const void *arg);
void shlock_jr_commit_hook(struct eng *db, enum jr_kind kind, const void *arg);
int jr_precommit(struct eng *db, size_t n);
/* rs_settle_doing: the open, after it listed the parts and before anything can take a block number: a COMMIT that a crash
 * left as `doing` in RSTATE becomes done or not done, on disk (replica.c). Nothing to do without RSTATE. */
int rs_settle_doing(struct eng *db);
int leader_rs_drop(struct eng *db, int64_t ts);
int leader_rs_open(struct eng *db);
int leader_rs_kept(struct eng *db, uint64_t seq, uint64_t fno_end);
/* Lowest log position of an unpublished COMMIT/COLD marker of this leadership (publish_lock > lead_mu; 0: none). */
uint64_t leader_unpub_pin(struct eng *db);
/* After the driver saved a commit floor (eng_leader_keep_floor, lead_saved): lead_replay rises to the end of every kept
 * segment whose last position the floor covers (D17: never above what a reopen at that floor replays). */
void leader_replay_floor(struct eng *db);
/* The DROPs below `lo`, the first position the leader's log may still hold (its kept segments went up to there), leave
 * RSTATE's list in memory; the next save writes the shorter list (r3a2 R8). Takes publish_lock; a no-op on a
 * writer that is not a leader. */
void leader_rs_prune(struct eng *db, uint64_t lo);
/* tests: how many DROPs the leader's RSTATE lists in memory (-1: none loaded); *first, the position of the oldest */
long leader_rs_ndrops(struct eng *db, uint64_t *first);
int rs_kept_seq(struct eng *db, uint64_t *seq);

#define FNO_FILE "FNO"
/* Log numbers stay below FNO_LIMIT (a record at or above it is not one: wal_record). A bound read at open (a slot, a
 * part's fno_hi, the end of a segment) at or above FNO_BOUND_MAX fails the open: the writer must never assign past
 * the limit, which would make its own records unreadable (a torn tail at the next open). The margin is room for the
 * raise by FNO_BELT that an open makes when one FNO slot is bad: that slot may have been the newest, and the open
 * cannot know how far the numbers ran past the other one, so it leaves a gap (numbers may have gaps, never repeat). */
#define FNO_LIMIT ((uint64_t)1 << 62)
#define FNO_BELT ((uint64_t)1 << 40)
#define FNO_BOUND_MAX (FNO_LIMIT - 2 * FNO_BELT)
/* The same gap for the numbers of the WAL segments, small: wal_unlink_upto walks them one by one. The two slots are not
 * further apart (fno_open_floors sees to it), and a flush, which ends one segment, makes one store. */
#define FNO_SEQ_BELT 1024u
/* Their limit: above every segment of a cluster's epochs (wal_<epoch << 40 | n>, epochs below 2^22), which FNO_BOUND_MAX is
 * not. */
#define FNO_SEQ_MAX (FNO_LIMIT - 2 * FNO_SEQ_BELT)
struct fno_val { /* one slot */
    uint64_t next, gen, block, seq; /* block, seq: the floors, 0 when a release without them wrote it */
};
bool fno_floors_in_both(const struct eng *db); /* whether both slots of FNO hold floors */
int fno_create(int dirfd, uint64_t next, bool sync);
bool fno_file_intact(int dirfd);
int fno_peek(int dirfd, uint64_t *next_out, bool *torn_out);
void fno_slot_page(uint8_t *page, uint64_t next, uint64_t gen); /* 4096 bytes: a slot as FNO stores it */
int fno_load(struct eng *db, uint64_t *next, uint64_t *gen, int *slot, bool *torn);
int fno_require(struct eng *db, uint64_t v, uint64_t seq);
int fno_open_floors(struct eng *db, uint64_t seq);
int fno_close(struct eng *db, uint64_t v, uint64_t seq);
int block_take(struct eng *db, uint64_t n, uint64_t *first); /* the only source of block numbers */
extern bool eng_test_no_floors;
#include "feed.h"
#include "feedlog.h"
void wal_row(const uint8_t *r, uint32_t *id, int64_t *ts, uint64_t *slot);
int wal_commit(struct eng *db, uint64_t target);
/* A leader (db->jr) and its commit point (design-cluster.md C7, 4.2, 5.1). Positions are log numbers: with the WAL on,
 * a memtable row's lsn is its fno and a marker's is its last fno (fno + span - 1), so wal_appended and wal_durable are
 * positions too and compare with the commit point directly. The commit point depends only on positions already
 * appended (and shipped by the bytes callback), never on an engine lock: a wait for it may hold flush_lock, cls_rw
 * or jr_serial (a flush, a large write's lw_enter, a DROP) without blocking its progress.
 * eng_leader_attach: installs ops; TSDB_ERR_INVALID without the WAL or with wal_sync_ms != 0 (a periodic sync would
 * acknowledge before durability). Called right after eng_open, before any write; the background threads read db->jr
 * through eng_jr (acquire). eng_leader_commit: the driver's commit point moved to pos (never back).
 * eng_wal_durable_fno: the last position durable in the leader's own log (the core's own durable end; jr_ops.synced
 * reports each move). eng_leader_depose: refuses every write from now on (TSDB_ERR_UNAVAILABLE, nothing buffered) and
 * wakes every wait for the commit point with TSDB_ERR_INDETERMINATE; the engine is not failed. It takes lead_mu only
 * (no buf_lock), so it may be called from anywhere: from jr_ops.admit (which then refuses the record itself) or under
 * the driver's core mutex. A record whose admission was running meanwhile may still be buffered; its wait ends
 * indeterminate like any other (whoever needs the final log end takes buf_lock after the depose).
 * A leader's close deposes it first (eng_close): it never flushes, and never stores a number of its log in FNO beyond
 * what a flush made durable, so a close cannot wait for a commit point that no longer moves (the ISR is gone), and the
 * directory opens as a replica (eng_open_replica) whose replica_cut drops the uncommitted tail (design-cluster.md 6.3).
 * A halt (eng_halt) stops the flusher, whose flush waits for the commit point: depose first where it may not move. */
int eng_leader_attach(struct eng *db, const struct jr_ops *ops);
/* 0 when a leader would admit a marker now (jr_ops.admit_probe; 0 too without a driver or a probe), else the code its
 * admit would refuse it with (TSDB_ERR_UNAVAILABLE): a deposed leader, the ISR below min_isr, a transfer draining, no
 * lease. A hint only (the admit itself decides); takes no engine lock. */
int eng_leader_admits(struct eng *db);
void eng_leader_commit(struct eng *db, uint64_t pos);
/* Two points, the same but for a leader whose ISR is below min_isr. The commit point (lead_commit) is what the whole
 * ISR holds: the engine's own work goes by it, as every replica's does (rows become visible, memtables are flushed,
 * dictionary records are written, a snapshot is cut there). The answer point (lead_ack) is how far clients may be told
 * "done". eng_leader_commit moves both; eng_leader_commit_held moves the first alone, and the eng_leader_commit that
 * follows once the ISR is back at min_isr lets the answers go.
 * No engine lock is held while an answer waits, and this is why there are two: the ISR may come back only through a
 * snapshot, whose cut takes flush_lock and every dictionary's lock. While one point served for both, a flush, a drop or
 * a new series that waited below min_isr held one of those locks, and no snapshot could be made until the leader was
 * restarted; and one cut at the answer point ended before what a stopped (DIVERGED) replica had acknowledged, which
 * takes no such copy. */
void eng_leader_commit_held(struct eng *db, uint64_t pos);
/* A call that appended records up to pos and saw them committed, and whose client is told so, notes it here (this
 * thread, this engine); the last step of the call, with every engine lock let go of, passes its result through
 * leader_answer: a success waits for the answer point (0, or TSDB_ERR_INDETERMINATE once the leader is deposed or the
 * engine failed), anything else is returned at once. A call that noted nothing (a read of a name that exists, any
 * engine that is not a leader's) is never held. leader_owed_take is for a write that another thread carried out
 * (insert.c, p2_run_batch): that thread takes the position and the write's own thread notes it. */
void leader_owe(struct eng *db, uint64_t pos);
uint64_t leader_owed_take(struct eng *db);
int leader_answer_owed(struct eng *db, int rc);
static inline int leader_answer(struct eng *db, int rc);
/* The answer to an idempotent write whose session record says that it was done: 0, or TSDB_ERR_UNAVAILABLE while a
 * leader would not take it as a new write. A record that a restarted leader replayed says "committed", which below
 * min_isr is less than an answer promises; the client asks again. */
int leader_seen(struct eng *db);
/* The answer to a write that found nothing to change and logged nothing: a delete of a range without rows, a setting that
 * is there already. No replica acknowledged it. It says what the volume holds, as a read does, and holds only where a read
 * does: a leader that was replaced and does not know it lacks what its successor acknowledged, and must not call a row
 * deleted that it never had (test_cluster leadlate). 0, or TSDB_ERR_UNAVAILABLE. Asked after the look at the data, with no
 * engine lock held: a leadership that ended in between has deposed this engine. */
int leader_unlogged(struct eng *db);
uint64_t eng_wal_durable_fno(struct eng *db);
void eng_leader_depose(struct eng *db);
/* The driver's replay floor (repl_replay_floor; 0: unknown): no replica may replay a position below it. A partition-class
 * switch on a leader takes its T past every row at or above it, and waits (eng_class_switch: TSDB_ERR_UNAVAILABLE; the
 * automatic switches ask again later) while it is below the first position this run tracks (classes.c). */
void eng_leader_replay_floor(struct eng *db, uint64_t floor);
/* R10 (r10-unsettle): lowest applied log position across all log replicas (repl_applied_floor; 0: unknown).
 * Cluster MK_GC holds back unsettled objects until lead_applied_floor >= MK_UNSETTLE's log position so every log
 * replica has durably swapped .ec -> .part before chunks are deleted. */
void eng_leader_applied_floor(struct eng *db, uint64_t floor);
/* R10 (r10-unsettle): non-zero while a cluster EC leader is between appending MK_UNSETTLE and completing its own
 * durable ec_swap_unsettle_at (holds the first possible position of MK_UNSETTLE). Clamps leader REPL.floor, keep
 * floor, RSTATE.kept and applied_floor below it and makes snap_make return SNAP_RETRY so neither a leader crash nor
 * a concurrent snapshot can leave a member with P.ec listed at applied >= MK_UNSETTLE pos. */
uint64_t eng_unsettle_hold_pos(const struct eng *db);
/* Signals an in-flight replica apply retry loop (e.g. ec_unsettle_apply waiting out a transient chunk-store outage)
 * to abort promptly during driver shutdown before repld_stop joins the volume thread. */
void eng_replica_stop(struct eng *db);
/* test hook (tests/test_replica.c): called by a switch right after it released flush_lock */
extern void (*cls_test_after_switch)(struct eng *db);
int cls_test_apply(struct eng *db, uint32_t s, int64_t from, int c);
/* test hook: called by a leader's flush after cls_classify_active, before the seal (src/memtable.c) */
extern void (*mt_test_before_seal)(struct eng *db);
extern void (*mt_test_after_wal_enter)(struct eng *db);
extern void (*snapshot_test_after_lock)(struct eng *db);
/* The driver's keep bound (design-cluster.md 8.3), inclusive: the highest position every replica has (one below the
 * lowest position any replica still needs: a replica's next `from` minus 1), at most the commit floor the driver saved.
 * A leader's flushed segment stays (a catch-up source, replica_read) until its last position is at or below
 * min(pos, the commit point); then it goes by its own name (lk_unlink_upto: FNO holds its end first). Before the first call the bound is 0: nothing goes. The bound may move back (a replica rejoins); what is gone
 * stays gone. Never waits for flush_lock (a flush holds it while it waits for the commit point the driver moves): with a
 * flush in progress the bound is stored and the removal is left to that flush or the next call. */
void eng_leader_keep(struct eng *db, uint64_t pos);
/* eng_leader_keep with the commit floor the driver saved (`floor` >= `pos`): the keep caps (eng_leader_keep_cap) may let
 * segments go above `pos`, but never above `floor` nor the commit point. eng_leader_keep(db, pos) is this with floor =
 * pos (no cap can act). */
void eng_leader_keep_floor(struct eng *db, uint64_t pos, uint64_t floor);
/* The keep caps (design-cluster.md 8.3, repl_retain_mb and repl_retain_s): a kept segment goes, whatever the keep bound
 * says (a replica that needs it is told to install a snapshot), once the segments flushed after it and it hold more
 * than `max_bytes`, or it was flushed more than `max_ms` ago. 0 is no cap. Read at the next eng_leader_keep_floor or
 * flush. */
void eng_leader_keep_cap(struct eng *db, uint64_t max_bytes, uint64_t max_ms);
/* Pin leader WAL segments covering `pin_plus1` (snapshot P + 1) and later against repl_retain_s time expiry while a
 * snapshot is being made, sent, installed, and caught up; 0 clears the pin. max_bytes still acts as a hard disk cap. */
void eng_leader_snap_pin(struct eng *db, uint64_t pin_plus1);
uint64_t eng_leader_commit_pos(struct eng *db);
/* In-memory excess bytes kept on a leader above normal caps (normal_bytes, normal_ms) and at or below min(lead_saved,
 * lead_commit), matching lk_cap_bound without disk I/O. Never blocks on flush_lock: returns 0 with *excess_out set, or
 * 1 if flush_lock is busy (caller reuses its previous measurement). */
int eng_leader_keep_excess(struct eng *db, uint64_t normal_bytes, uint64_t normal_ms, uint64_t *excess_out);
/* A leader's clock duties (design-cluster.md 5.3, 5.4), run by its flusher thread once the driver sets them (0 turns one
 * off; both are off until the first call): a NOW marker with eng_now_ms every `now_every_ms` (the replicas' retention
 * clock; also before a DROP), and the idle seal: an active memtable with rows that did not change for `idle_seal_ms` is
 * flushed, and a NOW marker follows at once in the new segment, so a replica, which seals a segment only at the first
 * committed record of a later one, seals and flushes the idle leader's last segment too. A NOW marker the driver
 * refuses (not leading, below min_isr) is simply not written. */
void eng_leader_clock(struct eng *db, uint64_t now_every_ms, uint64_t idle_seal_ms);
int leader_now_marker(struct eng *db);
/* A file a COMMIT marker of this leader names (`name`: the marker's name, p<partition>_<tag>_<n>_0.part), for a replica
 * that missed it: the leader keeps each hard linked as stage_<xxh64 of the name>.part (the name a replica stages it
 * under) from before its marker is appended until the retained segment that holds the marker goes (eng_leader_keep),
 * whatever merges did to the part since. `pos`: the marker's position; a link is served only for the marker that
 * named it in this leadership. An fd open for reading, or TSDB_ERR_NOTFOUND (the segment went, or the marker is of
 * an earlier leadership: the replica needs a snapshot). */
int eng_leader_file_open(struct eng *db, uint64_t pos, const char *name);
/* replica.c: the links of the files of COMMIT markers whose position is below fno_end go (their segment went;
 * flush_lock held); every stage_ file goes (eng_leader_attach: a writer keeps no stage of its own) */
void leader_links_drop(struct eng *db, uint64_t fno_end);
void leader_links_sweep(struct eng *db, bool stages);
uint64_t leader_commit_tag(void); /* replica.c: a new commit_tag: random, never 0, 63 bits */
/* H2 replicated/EC change-feed helpers (replica.c): commit part links, applied/floor bounds, replica segments. */
uint64_t replica_stage_key(const char *name);
void replica_keep_path(char *buf, size_t cap, uint64_t fno, uint64_t key);
void replica_stage_name(char *buf, size_t cap, uint64_t key);
uint64_t replica_applied_end(struct eng *db);
uint64_t replica_floor_saved_get(const struct eng *db);
int replica_list_segs(struct eng *db, uint64_t above, uint64_t **out, size_t *n, size_t *cap);
uint64_t eng_feed_deliverable_fno(struct eng *db);
void eng_feed_set_isr_free_pct(struct eng *db, uint32_t pct);
int wal_retire_name(struct eng *db, uint64_t s, bool feed, const fseg *info);
/* replica.c, for a snapshot (src/snapshot.c): RSTATE's bytes as the leader holds it (publish_lock held; an empty one
 * without db->lrs) and its `done`; a copy of the entries of db->lf at or below position `hi` (takes lead_mu); a link's
 * name, as a stage_ link or as the keep_ file of its marker */
int leader_rs_image(struct eng *db, uint8_t **buf, size_t *len, uint64_t *done);
struct lkfile;
int leader_links_list(struct eng *db, uint64_t hi, struct lkfile **out, size_t *n);
void leader_link_name(char *buf, size_t cap, const struct lkfile *f, bool keep);
/* The replay start (design-cluster.md 5.4, D17): the first position any open of this member may replay, the first
 * position of its oldest segment above the `kept` that RSTATE holds durably (a replica's: replica_flushed and
 * kept_save; a leader's: leader_rs_kept), never below the log start and never from a `kept` in memory only; 0 when
 * there is none to tell (the core then uses the log start). The driver hands it to its core (repl_replay_start), whose
 * ACK carries it to the leader's replay floor. */
uint64_t replica_replay_start(struct eng *db);
/* RSTATE's `kept` as saved: no open of this replica replays a segment up to it (the WAL tail's bound, classes.c) */
uint64_t replica_kept_seq(struct eng *db);
/* Highest segment durably in a leader's RSTATE.kept and covered by its saved commit floor (neither writer nor replica
 * reopen can replay it; used by sum_series_open_locked in merge.c). */
uint64_t leader_kept_seq(struct eng *db);
/* tests: the records a replica's applier applied since its open (the open's replay included) */
uint64_t replica_test_napplied(struct eng *db);
uint64_t replica_test_apply_reads(struct eng *db); /* tests: pread() calls made by replica_apply since open */
size_t replica_test_ndrops(struct eng *db); /* tests: entries currently recorded in RSTATE.drops */
uint64_t replica_test_open_first(struct eng *db); /* tests: the first position the open's cursor read */
bool replica_test_mu_free(struct eng *db); /* tests: rp->mu is not held (by this thread or another) */
/* Waits until the commit point is >= pos: 0; TSDB_ERR_INDETERMINATE once the leader is deposed or the engine failed
 * (the write may or may not be applied). `hook`: report the wait through the write wait hook (a server thread is
 * held). Takes lead_mu only (a leaf). */
int eng_leader_wait(struct eng *db, uint64_t pos, bool hook);
/* The answer of a call whose own record was never appended, when a flush it needed first ended indeterminate (a
 * deposed leader): definitely not applied, TSDB_ERR_UNAVAILABLE (the client may retry on the new leader). */
static inline int leader_unappended(int rc) { return rc == TSDB_ERR_INDETERMINATE ? TSDB_ERR_UNAVAILABLE : rc; }
/* test hook: called by the WAL writer role just before the leader's fdatasync of a write (tests/test_replica.c) */
extern void (*wal_test_sync_hook)(struct eng *db);
int wal_open(struct eng *db, int (*before_replay)(struct eng *));
void wal_close(struct eng *db);
void *flusher_main(void *arg);
void *walsync_main(void *arg);

/* What the replica engine (replica.c, docs/design-cluster.md 4-5) shares with the writer's WAL code. */
typedef struct wal_seg {
    uint64_t seq;
    uint64_t fno_first, fno_end; /* the first number of its first valid record (0: none) and where the numbers end */
    size_t end; /* a writer's open: where the valid records end, as wal_check_segment found */
    size_t len; /* and the segment's size */
    uint64_t drop_block; /* the highest `block` of a drop's marker in it (the change feed's; 0: none) */
    char name[256];
} wal_seg;
/* In-memory index of non-empty WAL segments on a writer (ascending seq, strictly ascending first > 0), updated on
 * wal_open, wal_write_sync, and segment retirement/unlink; guarded by eng.wsegs_mu (a leaf lock). */
typedef struct wseg {
    uint64_t seq;
    uint64_t first;
    uint64_t last;
} wseg;
void wsegs_add(struct eng *db, uint64_t seq, uint64_t first, uint64_t last);
void wsegs_remove(struct eng *db, uint64_t seq);
struct memtable;
void wal_name(char *buf, size_t len, uint64_t seq);
int wal_open_segment(struct eng *db, uint64_t seq, int *fd);
int write_full(int fd, const void *buf, size_t len);
uint64_t partition_wal_seq(struct eng *db, int64_t partition);
int read_file(int dirfd, const char *name, uint8_t **out, size_t *len);
int wal_check_segment(struct eng *db, wal_seg *s);
int wal_tail_true(struct eng *db, const wal_seg *segs, size_t nseg); /* before the checks: the newest segment is what the disk has */
int wal_check_order(const wal_seg *segs, size_t nseg, uint64_t parts_seq);
int wal_open_numbers(struct eng *db, const wal_seg *segs, size_t nseg);
int cmp_seg(const void *a, const void *b);
int flush_waiting(struct eng *db); /* flush_lock held */
int mt_reserve_rows(struct memtable *m, const uint32_t *series, uint32_t cs, size_t n);
struct replica;
struct rstate;
int eng_open_replica(const char *dir, const tsdb_options *opts, uint64_t floor, struct eng **out);
/* The writer of a promotion (replica_promote): its merges and flusher run before the driver attaches (eng_leader_attach),
 * and a class switch decided in between would reach CLASSES with no marker in the log (db->leader_open). */
int eng_open_leader(const char *dir, const tsdb_options *opts, struct eng **out);
/* Sets a thread-local minimum starting block number for the next eng_open on this thread (consumed at open start). */
void eng_open_min_block(uint64_t min_block);
int replica_open_log(struct eng *db, uint64_t floor, int (*cut_tails)(struct eng *)); /* instead of wal_open; sets db->rp */
void replica_free(struct eng *db);                     /* wal_close */
int replica_flush(struct eng *db);                     /* mt_flush of a replica */
void replica_flushed(struct eng *db, uint64_t seq, uint64_t fno_end); /* flush_waiting: seq is in parts (flush_lock held) */

#define MAX_FLUSHING 4

/* ---- manifest and following (manifest.c) ---- */
#define MAX_TAILS 8

/* A follower's copy of rows from one WAL segment the writer has not flushed yet. */
typedef struct wal_tail {
    uint64_t seq;
    memtable *m; /* contents guarded by buf_lock */
    uint64_t off; /* bytes of the segment consumed */
    /* its first record's header and its inode, once consumed: others there are another file (wal_relog) */
    uint8_t head[WAL_HDR];
    ino_t ino;
    uint64_t bad_off;  /* a bad record seen here, with valid ones after it, */
    int64_t bad_since; /* since then (monotonic ms) */
    bool reported;
} wal_tail;

/* The kinds of graveyard entries: a retired part (graveyard_purge unlinks it at its deadline), a retired .ec part
 * (retired_*.ec: r7-gc's, which deletes its chunks too) and a settled source (settled_*.part: r7-keep's, kept from the
 * .ec record's settle time). R7's kinds are purged by their stubs (ecgc_purge_entry, eckeep_purge_entry). */
enum { GY_PART = 0, GY_EC = 1, GY_SETTLED = 2 };

typedef struct graveyard_entry {
    char name[256];   /* retired_<part name>, retired_<name>.ec or settled_<part name> */
    int64_t deadline; /* monotonic ms (eng_mono_ms): a wall clock step must not purge early */
    uint8_t kind;     /* GY_* */
} graveyard_entry;

/* Appends an entry (db->lock held, or the open before any thread runs); TSDB_ERR_NOMEM when the list cannot grow
 * (the file stays on disk and the next open collects it). */
int graveyard_add(struct eng *db, const char *name, int kind, int64_t deadline);

int manifest_publish(struct eng *db);
/* manifest_publish for a caller whose change is durable and in force already: no memory for the text of MANIFEST is no
 * failure of the change (followers see it with the next publish). TSDB_ERR_IO, and the engine has failed, otherwise. */
int manifest_publish_done(struct eng *db);
int follow_refresh(struct eng *db);
/* MANIFEST's counts of SERIES and STATES records, when it is valid and its writer synced them before it counted them
 * (no `fsync 0`); else TSDB_ERR_NOTFOUND */
int manifest_synced_counts(struct eng *db, uint32_t *series, uint32_t *states);
void *follower_main(void *arg);
void db_retire_locked(struct eng *db, part *p);
void db_retire_unlisted_locked(struct eng *db, part *p);
void graveyard_purge(struct eng *db, bool all);

/* ---- partition classes (classes.c) ----
 * A series' rows go to partitions of 1, 7, 28 or 364 base partitions (partition_ms) by its class; a class-c
 * partition holds series of class c only. Its key is kmul x (its first base partition) + c (kmul = 4; 1 with
 * classes off, where keys are today's base partition numbers), so keys of every class sort by time and are
 * compared for equality as before. A series' class may change at a time T (a switch, appended to CLASSES and
 * synced before anything uses it); rows never move: earlier rows stay where they are. */
#define PART_CLASSES 4
/* In a partition longer than a base partition (classes 1-3), a granule ends at every multiple of GRANULE_CUT base
 * partitions (aligned as partitions are) as well as at 8192 rows. A slow series' 8192 rows span days, and a bucket
 * that cuts through a granule must decode it instead of answering from its statistics. With a cut at every base
 * partition (a day by default), a bucket a class 0 partition answers from statistics (UTC days, and anything coarser
 * made of whole days) is answered from statistics in a class partition too. A week cut (7) made a 60 s series 43%
 * smaller (hdd_temp 0.152 against 0.268 bytes/row) but decoded nearly every granule for day and 2.5-day buckets.
 * Part of the layout the writer makes, not of the format: readers take any granule boundaries, and a merge
 * re-encodes a granule that crosses a cut instead of copying it. */
#ifndef GRANULE_CUT
#define GRANULE_CUT 1
#endif
#define CLS_MASK 3u     /* class byte: the class at the series' newest switch */
#define CLS_HIST 4u     /* it has a switch after INT64_MIN: the history is in the map (cls_mu) */
#define CLS_DECIDED 8u  /* not fresh: its class was decided (or it existed at open) */
typedef struct cls_table {
    uint64_t cap;
    struct cls_table *older;
    _Atomic uint8_t b[];
} cls_table;
typedef struct cls_hist {
    uint32_t series, n, cap;
    bool used;
    int64_t *from; /* increasing */
    uint8_t *cls;
} cls_hist;

/* ---- database ---- */
#define RET_ALL_SERIES UINT32_MAX /* sentinel RETENTION / MK_RETENTION series id: default for all existing + future series */
typedef struct ret_table {
    uint64_t cap;
    struct ret_table *older;
    _Atomic int64_t def;     /* default limit_ms for all series without a newer per-series override */
    _Atomic int64_t limit[]; /* >= 0: explicit per-series limit_ms; -1: inherit def */
} ret_table;

/* ---- the latest table (latest.c, docs/design-latest.md) ----
 * Per volume, indexed by local id, in pages of LT_PAGE entries of 16 bytes (t, x) and a bitmap of unknown entries.
 * t = ts ^ INT64_MAX, so all-zero memory is "empty" (ts = TSDB_TS_MAX is never a row's). Known: bit clear, the
 * newest non-null row in the parts is (ts, slot x). Unknown: bit set, t holds a bound u (every non-null row in the
 * parts is at or below it), x = 0. Read and written only under `rw` (latest_rw). */
#define LT_PAGE_BITS 17
#define LT_PAGE (1u << LT_PAGE_BITS)
#define LT_MAXPAGES (1u << (31 - LT_PAGE_BITS))
typedef struct lt_page {
    uint64_t e[2 * LT_PAGE];
    uint64_t unk[LT_PAGE / 64];
} lt_page;
#define LT_PAGE_BYTES (sizeof(lt_page))

/* What a publish brings for one series of one part: R, its newest non-null row, and N, the range of the timestamps
 * where its row is a null (conservative). Made by the part writer, folded by the publisher (design-latest.md 3). */
typedef struct lfold {
    uint32_t series;
    uint32_t flags; /* LF_R, LF_N */
    int64_t r_ts;
    uint64_t r_slot;
    int64_t n_lo, n_hi;
} lfold;
enum { LF_R = 1, LF_N = 2 };

typedef struct ltab {
    _Alignas(64) pthread_rwlock_t rw; /* latest_rw: entries, bitmaps, pages, drop_floor, pending and lgen */
    uint64_t lgen;       /* bumped by every write section (rw); the warmer's stores check it */
    lt_page **pg;        /* LT_MAXPAGES slots, made in id order, never moved */
    uint32_t npg;        /* pages made: ids below npg * LT_PAGE have entries; ids above have none yet (empty) */
    bool capped;         /* the budget refused page npg: ids from npg * LT_PAGE have no entry (the slow path) */
    int64_t drop_floor;  /* a known entry below it reads as unknown (ts) (tsdb_drop_before) */
    atomic_bool pending; /* a large flush's unlocked stores are under way (3.2) */
    size_t bytes;        /* budget taken (rw) */
    /* window waits and the warmer: a thread of its own per volume, the only filler of entries */
    _Alignas(64) pthread_mutex_t pmu; /* only for pcv */
    pthread_cond_t pcv;
    pthread_mutex_t hmu; /* leaf */
    pthread_cond_t hcv;
    uint32_t *hint;      /* local ids whose unknown entries want a fill, at most LT_HINTS */
    size_t nhint;
    bool rescan;         /* walk the unknown bitmap (after the open or a full hint set) */
    bool walk_floor;     /* walk the known entries below drop_floor */
    bool wstop, has_warmer;
    pthread_t warmer;
    /* hot lookup hit counter isolated from rw/hmu and from miss/warmer counters */
    _Alignas(64) atomic_uint_fast64_t st_table;
    _Alignas(64) atomic_uint_fast64_t st_search, st_floor, st_nn, st_fill_ok, st_fill_refused;
} ltab;
_Static_assert(sizeof(ltab) % 64 == 0, "ltab must fill whole cache lines");
#define LT_HINTS 65536

/* a lookup that waits for a publisher's window or the warmer: test hooks (tests/test_latest.c) */
typedef void (*latest_hook_fn)(void *arg, int at);
enum { LH_FOLD_BEFORE_LIST = 1, LH_WARM_BEFORE_STORE = 2, LH_LOOKUP_AFTER_ENTRY = 3, LH_WARM_AFTER_CUT = 4,
       LH_WINDOW_MID = 5, LH_LF_FREE = 6 /* before lt_end frees a fold list (tests: the write lock is not held) */ };

struct eng {
    char *dir;
    int dirfd;
    int lockfd;
    tsdb_options opt;
    int64_t partition_ms;
    uint32_t granule_rows;
    /* partition classes (classes.c): on, key multiplier, length and key step per class */
    bool cls_on;
    int64_t cls_kmul, cls_len[PART_CLASSES], cls_km[PART_CLASSES];
    /* R7 (src/tier.h): the tsdb handle's tier, one reference held from the open (tier_engine_attach) to eng_close
     * (tier_engine_detach), retired engines included; NULL without one. tier_vol: this engine's volume number there.
     * ecstate: the per-engine state of R7's files (struct ecstate, src/tier.h), NULL without a tier. Pointers only:
     * every lock and list of R7 lives behind them. */
    struct tier *tier;
    struct ecstate *ecstate;
    uint32_t tier_vol;
    uint32_t vol_num;  /* volume number from META ("volume=N", 0 for root) */
    uint32_t cvol_num; /* cluster volume number (0 for standalone/root); set once before listing */

    pthread_mutex_t lock; /* parts list and part flags */
    /* New parts get their block numbers, names and place in the list in one
     * step under this lock, so the list never has a gap that a merge could
     * span (a part numbered between two merged ones arriving later would
     * then lose to older data). */
    pthread_mutex_t publish_lock;
    pthread_cond_t merge_cv;  /* new parts or stop: wakes merge threads */
    pthread_cond_t merged_cv; /* a merge finished */
    part **parts;             /* sorted by (partition, min_block) */
    size_t nparts, parts_cap;
    atomic_size_t max_part_parts;   /* upper bound on max non-EC part count of any partition (db->lock) */
    atomic_uint_fast64_t parts_gen; /* bumped on every part list change (insert, remove, ec swap) */
    pthread_rwlock_t cap_rw;        /* cached sorted list of capped partitions, keyed by (cap_gen, cap_for) */
    atomic_uint_fast64_t cap_gen;
    atomic_size_t cap_for;
    int64_t *cap_pks;
    size_t *cap_cnts;
    size_t cap_n;
    atomic_uint_fast64_t next_block; /* handed out by block_take alone (fno.c) */
    atomic_uint tmp_counter;
    atomic_bool stop;

    pthread_t *mergers;
    int nmergers;
    uint64_t merge_fail_seq; /* counts failed merges (merge_commit_locked); parts remember it (part.fail_seq) (db->lock) */
    struct { int64_t partition; size_t n; bool used; } stalled[8]; /* partitions db_wait_merges declared stalled, with
                                                                    * the count then: later waiters do not wait again
                                                                    * until it falls or a merge of it commits (db->lock) */
    unsigned stalled_next;
    int64_t stall_log_ms; /* when db_wait_merges last said that merges of a partition made no progress (db->lock) */
    int64_t cap_log_ms;   /* when eng_check_part_cap last logged a part-count cap refusal (db->lock) */

    _Alignas(64) pthread_mutex_t cc_lock;
    codec_ctx *cc_free;

    _Alignas(64) series_dict series;
    series_dict states;
    struct sess_tab *sess; /* per-volume bounded HA session-seq deduplication table (src/session.c) */

    /* retention (retention.c) */
    pthread_mutex_t ret_lock;
    /* ms per series id, 0 = keep: read without a lock (every query does); grown by a copy under ret_lock, the
     * replaced tables stay valid until close */
    _Atomic(struct ret_table *) ret_tab;
    union { atomic_bool has_retention; uint64_t has_retention_word_; }; /* some series has a limit: queries and merges look it up */
    int ret_fd;
    uint64_t ret_off;
    uint64_t ret_size;        /* a writer's open: RETENTION's size, cut back to ret_off once the open's checks passed */
    uint64_t ret_loaded_off;  /* ret_load: applied valid prefix length (under ret_lock), avoids rebuilding on no-op reloads */
    uint64_t ret_loaded_hash; /* ret_load: xxh64 of RETENTION[0..ret_loaded_off) (under ret_lock) */
    uint64_t ret_ids;         /* one past the highest series id a RETENTION record names (the open's check, N1) */
    bool ret_broken;

    /* partition classes (classes.c). Lock order: flush_lock > cls_rw > class_lock > the WAL writer role; cls_mu is a
     * leaf (the history map and the growth of cls_tab). */
    pthread_mutex_t class_lock; /* decisions, switches and appends to CLASSES */
    pthread_mutex_t cls_mu;
    _Atomic(struct cls_table *) cls_tab; /* class byte per series, read without a lock */
    cls_hist *hmap;                      /* open addressing by series (cls_mu) */
    size_t hcap, hn;
    int cls_fd;
    uint64_t cls_off; /* bytes of CLASSES applied (a writer appends here) */
    uint64_t cls_ids; /* one past the highest series id a CLASSES record names (the open's check) */
    bool cls_broken;
    atomic_uint_fast64_t st_class_switches;
    /* One frozen history per placement: a large insert, a replace or a flush holds cls_rw for reading from the
     * moment it looks up its rows' classes until their parts are listed; a switch takes it for writing (classes.c).
     * cls_gen counts the switches (changed under cls_rw held for writing). */
    pthread_rwlock_t cls_rw;
    _Atomic uint64_t cls_gen;
    /* parts tsdb_drop_before or retention dropped whose removal may not be durable yet (db->lock): until a directory
     * fsync that began after their rename, they can come back after a power loss, so a switch of a series with rows in
     * one never writes a T before that partition's end (cls_dropped_bound_locked). Per series, and gone once durable:
     * one global bound kept for the whole run would make a replica refuse a leader's exact T for a series that never
     * had a row there (the leader's own bound is gone after a reopen or a promotion). */
    struct cls_dropped *cls_dropped;
    _Atomic uint64_t dsync_started, dsync_done; /* directory fsyncs begun, and the number of the last one that succeeded */
    void (*test_precommit)(void *); /* test hook: runs after a large insert placed its rows, before it commits */
    void *test_precommit_arg;
    void (*test_midplace)(void *); /* test hook: runs inside a placement, before rows are grouped into parts */
    void *test_midplace_arg;
    /* flushed memtables whose WAL segment may still be replayed (seq > wal_removed_synced): the newest timestamp
     * of each series in them bounds the T of its switch (db->lock). wtail_all: the bound for every series when an
     * entry could not be allocated, up to segment wtail_all_seq. */
    struct cls_wtail *wtail;
    size_t nwtail;
    uint64_t wtail_all_seq, wtail_all_fno;
    int64_t wtail_all_max;
    /* A leader (design-cluster.md 5.4): a replica may replay any position at or above the replay floor (lead_floor,
     * eng_leader_replay_floor; 0: unknown), so the leader keeps wtail entries until their positions fall below it.
     * wtail_from: rows at positions below it are not tracked (before this run's open, or pruned): a switch waits
     * while the floor is below it (db->lock). */
    uint64_t wtail_from;
    _Atomic uint64_t lead_floor;
    _Atomic uint64_t lead_applied_floor; /* lowest applied position across all log replicas (0: unknown; R10 unsettle) */
    _Atomic uint64_t unsettle_hold_pos;  /* >0: leader MK_UNSETTLE in append..swap window (clamps floor & snap_make) */
    _Atomic bool replica_stop;           /* driver stopping: wakes replica apply retry loops before join */
    _Atomic uint64_t lead_replay; /* a leader's replay start: the end of the `kept` RSTATE holds durably (0: none) */
    _Atomic uint64_t lead_kept_seq; /* highest segment seq durably in RSTATE.kept and covered by lead_saved */
    /* The kept segments (RSTATE holds them durably) whose last position is still above the commit floor
     * the driver saved (lead_saved): the same directory reopened as a replica at that floor replays them
     * (replica_open_log), so lead_replay and lead_kept_seq pass one only once the floor does (leader_replay_floor).
     * lrq_mu is a leaf. */
    pthread_mutex_t lrq_mu;
    struct lrq_ent {
        uint64_t seq, fno_end;
    } *lrq;
    size_t nlrq, caplrq;
    /* Flushed segments deferred from RSTATE.kept while an unpublished COMMIT/COLD or MK_LOSSY pin holds them
     * (publish_lock); drained into RSTATE.kept once the blocking publish finishes (jr_commit / jr_cold_commit / next flush). */
    struct lkept {
        uint64_t seq, fno_end;
    } *lkq;
    size_t nlkq, caplkq;
    uint64_t wal_unlink_next; /* the first flushed segment whose unlink failed, to try again (flush_lock); 0: none */
    uint64_t wal_open_removed; /* wal_open: the segments up to this are gone (a failed unlink or rename at open stops it) */
    /* the change feed (feed.h, feedfile.c, feedclean.c). Lock order: feed_lock is a leaf, never held while an engine
     * lock is taken or across I/O; the cleaner never takes flush_lock. */
    /* FEED exists and the word is in META: segments are renamed to fwal_, not unlinked. Alone in its 8-byte word
     * (tests/check_atomic_words.py): GCC 13 tested replica_req || cluster_req below with one 8-byte load over it, which
     * TSan reported as a race with eng_feed_enable's store (CI units 2f, 2026-12-05) */
    union { _Atomic bool feed_on; uint64_t feed_on_word_; };
    bool feed_req;            /* META said requires=feed at the open */
    bool feed_upgrade;        /* the open: a feed of 0.13.0, whose log lacks direct commits (feed_open_numbers) */
    pthread_rwlock_t feed_rw; /* feedlog.h: large writes against drops, enable and disable; outermost */
    struct feed_replay *feed_rp; /* the open only: what the replay noted (feedlog.c) */
    bool replica_req;         /* META said requires=replica: only such a directory opens as a replica or a leader */
    bool leader_open;         /* opened by eng_open_leader (a promotion): until eng_leader_attach it is a writer with no
                               * jr, and decides nothing the replicas must carry out (a class switch: classes.c) */
    bool cluster_req;         /* META said requires=cluster: a cluster volume's (R7 never settles one: D1) */
    bool fno_torn_open;       /* the open found one FNO slot bad (the numbers skipped ahead by FNO_BELT) */
    struct fno_val fno_slots[2]; /* what the slots of FNO hold (fno_lock; the open's fno_load), zeros for a bad one */
    bool fno_ready;           /* the open has its numbers, and FNO holds them (fno_open_floors). Before that no number is
                               * handed out, FNO is not written by a close and no old file is removed (graveyard_purge) */
    /* R8 (docs/design-cluster-data.md 2.3, E17): an erasure-coded cluster volume. ec_req: META said requires=ec, so
     * its WAL may hold the markers GC and DIGEST (an open without the word refuses them: mk_type_admitted; tier_req,
     * set by tier_engine_attach once META says requires=tier (the first attach writes the word after META was read;
     * an open with the word and no tier fails), admits COLD as ec_req does). ec_cluster:
     * ec_req and cluster_req, so its .ec records carry ppos and stripe_version (ecpart.c record_valid). The state of
     * R8's files, NULL until the track that builds each one fills it (single-server and other volumes keep NULL):
     * ppos (src/ppos.h, r8d), cold (the leader's settle cut, src/eccold.h, r8g), diverge (DIVERGED, src/ecdiverge.h,
     * r8i), gcmk (MK_GC's pending-delete list, src/ecgcmk.h, r8k). Pointers only: each keeps its locks behind them. */
    bool ec_req;
    bool tier_req;
    bool ec_cluster;
    union {
        atomic_bool lossy_req; /* META said requires=lossy at open or after first LOSSY write */
        uint64_t lossy_req_word_;
    };
    union {
        atomic_bool lossy_filter_req; /* META said requires=lossyfilter at open or after first filter write */
        uint64_t lossy_filter_req_word_;
    };
    pthread_mutex_t meta_lock;  /* serializes META requires= edits */
    pthread_mutex_t lossy_lock; /* LOSSY file appends and setting changes */
    pthread_rwlock_t lossy_rw;  /* guards lossy.h histories (readers: write/part paths, writers: append/reload) */
    pthread_cond_t lossy_cv;    /* wakes small writes retrying after a finer lossy change */
    union {
        atomic_bool has_lossy;  /* fast path: false when no series in volume has active lossy mode */
        uint64_t has_lossy_word_;
    };
    union {
        atomic_bool has_summary; /* fast path: false when no series in volume has an active summary policy */
        uint64_t has_summary_word_;
    };
    atomic_uint_fast64_t lossy_gen;       /* even when quiescent, odd during a finer change (W5/W7) */
    atomic_uint_fast64_t lossy_finer_seq; /* monotonic finer-change counter for query view isolation (W15) */
    lossy_state lossy;
    int8_t meta_tier_cache; /* load_parts batch cache for meta_says_tier(): 0=off, 1=active/unread, 2=no, 3=yes */
    struct ppos *ppos;
    struct eccold *cold;
    atomic_uint_fast64_t cold_active_sv; /* R9 (r9-whole, D10): stripe_version of an eccold_settle in commit phase */
    atomic_uint_fast32_t cold_put_active; /* R10: non-zero while an eccold_settle/reencode put may still write chunks */
    struct ecdiverge *diverge;
    struct ecgcmk *gcmk;
    pthread_mutex_t feed_slot_write_lock; /* serializes MK_FEED_SLOT WAL append + fslots_tbl apply (outside buf_lock/feed_lock) */
    pthread_mutex_t feed_ckpt_lock; /* serializes fslots_checkpoint pwrite/fdatasync and fs_gen/fs_anchor/fs_ckpt_fno (outside feed_lock) */
    pthread_mutex_t feed_lock;
    pthread_cond_t feed_cv;
    feed_cfg feed;            /* feed_lock */
    int fs_fd, fs_anchor;     /* FEEDSLOTS, and the half that is the anchor (the cleaner thread, or the open) */
    uint64_t fs_gen, fs_ret_fed, fs_ckpt_fno;
    int64_t fpos_write_ms;    /* feed_lock: monotonic ms of last FEEDPOS write */
    uint64_t fpos_seq, fpos_off, fpos_fno; /* feed_lock: newest durable position */
    bool fpos_dirty, fpos_busy;            /* feed_lock: pending write / writer in open-pwrite-close */
    uint64_t feed_floor_event; /* feed_lock: the last event removed from the feed */
    uint32_t feed_floor_check;
    struct fslot_table *fslots_tbl; /* feed_lock: F4 durable slot table (NULL when none) */
    uint64_t ro_fslots_gen, ro_fslots_fid, ro_fslots_fp_seq, ro_fslots_fp_fno, ro_fslots_fp_off; /* feed_lock: RO slot cache key */
    uint64_t ro_fslots_data_fno; /* feed_lock: cached highest non-slot fno on RO handle */
    bool ro_fslots_valid;      /* feed_lock: true when fslots_tbl holds valid RO cache */
    atomic_uint_fast64_t feed_data_fno; /* newest non-slot-marker fno appended to WAL */
    atomic_uint_fast64_t feed_isr_free_pct; /* H2 (M4): lowest free % reported by ISR replicas (default 100) */
    fseg *fidx;                /* feed_lock: the retained segments, ascending seq */
    size_t nfidx, capfidx;
    pthread_t cleaner;
    bool has_cleaner, cleaner_stop, cleaner_wake; /* feed_lock */
    uint64_t feed_removed_segs;     /* counters (feed_lock) */
    uint64_t feed_removed_bytes;
    uint64_t feed_link_bytes; /* link_bytes (feedclean.c): written by the cleaner under feed_lock */
    union { atomic_bool feed_seal_want; uint64_t feed_seal_want_word_; }; /* the cleaner asks the flusher for room */
    /* the cleaner's alone, these three */
    int64_t feed_scan_ms;
    uint64_t feed_scan_newest;
    bool feed_link_any;
    bool feed_enable_pending;       /* the open: the database has the feed on and this volume does not yet */
    feed_opts feed_new_opts;        /* ...with these options (the root's) */
    atomic_int_fast64_t clock_floor; /* now never goes below this */
    /* CLOCK (retention.c): the durable floor of now across opens, FNO's two-slot scheme. Stored by the flusher
     * (ret_clock_tick) and by the close after it is joined, never by a query: no lock of its own. -1: no file. */
    int clk_fd, clk_slot;
    /* ret_clock_init ran: an open refused before it never writes CLOCK (a refused open changes no file), and a deadline
     * is not counted from a now that is not there yet (src/eckeep.c, whose thread may run before) */
    union { atomic_int clk_ready; uint64_t clk_ready_word_; };
    int64_t clk_saved; /* what ret_open read (INT64_MIN: no file); ret_clock_init takes it */
    int64_t clk_saved_exact; /* exact newest now from that slot (INT64_MIN if CLK_F_EXACT absent) */
    uint64_t clk_saved_flags; /* that slot's CLK_F_* (log time, a lead, a test clock's time line) */
    uint64_t clk_durable_flags; /* the CLK_F_* of the slot clk_durable came from */
    int clk_log; /* opened as a replica (log time): kept for the close, which runs after wal_close freed db->rp */
    uint64_t clk_gen;
    atomic_int_fast64_t clk_durable;  /* the value the newest synced slot holds */
    atomic_int_fast64_t clk_now_bound; /* cluster failover F4: leader clamps eng_now_ms to committed MK_NOW + margin (INT64_MAX: off) */
    union { /* a writer's now never passes clk_durable (eng_now_ms): set once its open's first store was tried */
        atomic_bool clk_clamp;
        uint64_t clk_clamp_word_;
    };
    int clk_failing; /* the last store failed (logged once per run of failures; flusher and close only) */
    atomic_uint_fast64_t st_clk_syncs; /* stores that reached the disk (tests wait on it) */
    atomic_uint ret_gen;             /* bumped by every change of a limit (parts cache their expiry) */
    atomic_uint sum_gen;             /* bumped by every change of a summary policy/rule (parts cache eligibility) */
    atomic_uint_fast64_t ret_len_gen; /* bumped (db->lock) when a change lowers a series' cutoff: a merge that spans one
                                       * lists across it in a latest_rw section, marking its entries (merge_commit_locked) */
    int64_t last_ttl_ms;             /* merge thread: last scan for expired rows, CLOCK_MONOTONIC (under lock) */
    int64_t last_sum_ms;             /* merge thread: last scan for physical summary rewrites, CLOCK_MONOTONIC (under lock) */
    bool drop_pending;               /* eng_drop_before is waiting for merges/re-encodes, then retiring (under lock) */
    bool drop_settled;               /* drop_settle_locked done: standalone publishers of <= drop_pending_end wait */
    int64_t drop_pending_end;        /* ...every partition ending at or before this: no merge/re-encode is selected */
    bool pub_active;                 /* a standalone publisher is between parts_commit and listing (under lock) */
    int64_t pub_min_end;             /* ...minimum partition end of its parts (INT64_MAX when none) */
    sched *sched;
    bool own_sched; /* opened alone (eng_open), not by a tsdb that shares its scheduler */

    /* memtable and WAL (memtable.c) */
    pthread_mutex_t flush_lock;    /* one memtable flush at a time */
    pthread_mutex_t wal_sync_lock; /* guards wal_writing; never held across I/O */
    pthread_cond_t wal_cv;         /* wal_writing cleared, or wal_durable advanced */
    bool wal_writing;              /* one WAL writer (commit or segment switch) at a time */
    /* What a small write stores to under buf_lock sits in two cache lines of its own, which nothing else writes: a
     * call's critical section moves them and the mutex between cores, and every further line it touched (these
     * fields lay over five before) slowed a 16-thread append loop, which queues on this mutex: what one critical
     * section moves between cores sets the throughput there. eng_open_sched allocates the struct 64-byte aligned for
     * this. */
    _Alignas(64) pthread_mutex_t buf_lock; /* active memtable and pending WAL bytes */
    struct lw_fence *lw_head;      /* large writes between their memtable flush and their publish (buf_lock) */
    memtable *active;
    _Atomic uint64_t wal_appended; /* the last position appended: an fno with the WAL on, else a count (buf_lock) */
    _Alignas(64) uint8_t *wal_buf; /* the pending WAL bytes: this field and the five below, under buf_lock */
    size_t wal_len, wal_cap;
    uint64_t fno_next;             /* the next record number to assign */
    uint64_t fno_rows_hi;          /* the last number a rows record took, 0: none yet */
    size_t wal_rec_at;             /* the offset of the last record in wal_buf */
    uint32_t wal_rec_rows;         /* its rows so far: put in its header when it closes (wal_rec_close) */
    bool wal_rec_open;             /* the last record in wal_buf is a rows record that takes more */
    _Alignas(64) pthread_cond_t flush_cv;
    pthread_cond_t walsync_cv;
    uint64_t lw_wakeups;           /* wake-ups of small writes waiting for one (buf_lock; tests) */
    /* tsdb_set_write_wait_hook: around a small write's wait for a fence, so a server with a fixed set of threads
     * starts another (buf_lock; a wait keeps the hook it counted with for its -1) */
    void (*wait_fn)(void *ctx, int delta);
    void *wait_ctx;
    memtable *flushing[MAX_FLUSHING]; /* oldest first; guarded by db->lock */
    size_t nflushing;
    bool wal_enabled;
    struct replica *rp; /* an engine opened as a replica (replica.c): the log arrives verbatim, rows apply at the commit point */
    _Atomic(struct shlock_grant *) shlock; /* shared NFS mode grant attached by server/shvol.c (non-owning) */
    const struct jr_ops *jr;   /* the replicated backend of a leader (jr_intent): eng_leader_attach, read with eng_jr */
    uint64_t commit_tag;       /* with jr: a number drawn at random at the attach, in the name of every COMMIT file of this
                                * leadership (jr_stage_prepare): a replica stages a file under its name, so the names of
                                * two leaderships must not meet, and a pid and a counter do (a container's pid is always
                                * the same, and the counter starts at 0 with each open). Written before `jr` is stored */
    struct rstate *lrs;        /* with jr: the leader's RSTATE (replica.c, leader_rs_open), written under publish_lock */
    size_t latest_cache_asked; /* the caller's opt.latest_cache (a replica runs with 0; replica_promote restores it) */
    struct lkseg {
        uint64_t seq, fno_end;
        uint64_t bytes, ms; /* its size and when it was flushed (monotonic ms; a segment the open found: the open) */
    } *lk; /* flushed segments kept for the replicas, oldest first (flush_lock); also those a writer's open found at or
            * below RSTATE's `kept` (a writer that is not a leader removes them at its next flush) */
    size_t nlk, caplk;
    bool lk_stuck;               /* a push failed: no segment goes until a reopen (wal_removed must not pass one) */
    uint64_t lk_failed;          /* the kept segment whose removal failed last (its message is printed once) */
    struct lkfile {
        uint64_t fno, key;
        bool keep; /* keep_<fno>_<key>.part: a committed marker's file, kept with its segment; else stage_<key>.part */
    } *lf; /* the files of COMMIT markers in retained segments (lead_mu): with jr the stage_ links of this leadership's
            * (leader_commit) and the keep_ files found at the attach; on a replica its keep_ files (replica.c) */
    size_t nlf, caplf, rlf;      /* rlf: entries of lf reserved by COMMITs about to append their marker (lead_mu) */
    uint64_t lrd_seq, lrd_off, lrd_next; /* where the last read of the log by position ended (replica_read; lead_mu) */
    atomic_uint_fast64_t lead_keep; /* with jr: eng_leader_keep's bound */
    atomic_uint_fast64_t lead_saved; /* with jr: the commit floor the driver saved (eng_leader_keep_floor) */
    atomic_uint_fast64_t lead_cap_bytes, lead_cap_ms; /* with jr: eng_leader_keep_cap (0: no cap) */
    atomic_uint_fast64_t lead_snap_pin;  /* with jr: snapshot WAL pin (P + 1; 0: none), immune to lead_cap_ms */
    atomic_uint_fast64_t lead_lossy_pin; /* with jr: C1 WAL pin while a leader MK_LOSSY syncs (fno; 0: none) */
    atomic_uint_fast64_t feed_slot_pin;  /* with jr: H2 WAL pin while a leader MK_FEED_SLOT syncs/applies (fno; 0: none) */
    atomic_uint_fast64_t lead_now_ms, lead_seal_ms; /* with jr: eng_leader_clock (0: off) */
    int64_t lead_now_next;   /* the flusher's: when the next NOW marker is due (mono ms) */
    struct {
        uint64_t fno;
        int64_t now_ms;
    } lead_now_pend[16];     /* appended MK_NOW markers awaiting eng_leader_commit (lead_mu) */
    size_t nlead_now_pend;
    int64_t lead_now_committed; /* newest committed MK_NOW (lead_mu; INT64_MIN: none yet) */
    uint64_t idle_rows, idle_seq; /* the flusher's: the active memtable as it last saw it changed (rows, wal_seq) */
    int64_t idle_since;      /* and when (mono ms) */
    atomic_uint_fast64_t lead_commit; /* with jr: the commit point (eng_leader_commit), a position */
    atomic_uint_fast64_t lead_ack;    /* with jr: the answer point (eng_leader_commit_held), at or below lead_commit */
    atomic_bool lead_deposed;         /* with jr: eng_leader_depose was called */
    pthread_mutex_t lead_mu;          /* a leaf: waits for the commit point (lead_cv), its moves, depose, eng_fail */
    pthread_cond_t lead_cv;
    /* with jr: the links of the markers' files (src/replica.c). links_mu: held from the look whether a marker still names
     * a stage_ link until the link is gone; above lead_mu, below every other lock. lpend: the names of the COLD that is on
     * its way (one at a time: jr_serial), from before its links are made until its marker is noted or given up (lead_mu) */
    pthread_mutex_t links_mu;
    const uint64_t *lpend;
    size_t nlpend;
    /* with jr: one large write at a time, lw_enter to lw_leave (marker order = block order), taken in turn (a ticket
     * lock: jr_serial_lock): with a plain mutex a thread writing back to back took it again before the woken waiter
     * ran, and starved the leader's settle at its gate (src/eccold.c) and the other large writers for tens of
     * seconds (test_eccold turns, ticket). TSan's and other tools' lock-order checks see only the leaf mu, never
     * jr_serial held across flush_lock, cls_rw and publish_lock: an inversion with it is the code review's to find */
    struct {
        pthread_mutex_t mu; /* a leaf, held only to take or hand on a turn */
        pthread_cond_t cv;
        uint64_t next, serving;
        bool held;       /* a turn is taken: a let-go without one would hand out a turn no one asked for */
        uint64_t unheld; /* let-goes without a turn (a bug; logged and ignored), for the tests */
    } jr_serial;
    int wal_fd;
    uint64_t wal_seq;
    uint64_t wal_off; /* bytes in segment wal_seq (the WAL writer role) */
    /* the last record whose write and sync succeeded, in any segment (the WAL writer role; read once the engine is
     * halted): revalidation after an outage finds it again, byte for byte, before it trusts the log (ha.md 15.5) */
    uint64_t wal_last_seq, wal_last_off, wal_last_len, wal_last_hash;
    pthread_mutex_t wsegs_mu; /* leaf: guards wsegs/nwsegs/capwsegs/wsegs_dirty */
    wseg *wsegs;
    size_t nwsegs, capwsegs;
    bool wsegs_dirty; /* true if an allocation failed while updating wsegs: fall back to disk scan */
    uint8_t *wal_spare;
    size_t wal_spare_cap;
#define WAL_ENC_SLOTS 32
    struct wal_enc_slot {
        _Alignas(64) atomic_bool busy;
        void *cctx; /* ZSTD_CCtx* */
        uint8_t *stage;
        size_t stage_cap;
        uint8_t *rec;
        size_t rec_cap;
    } wal_enc[WAL_ENC_SLOTS];
    /* FNO (fno.c): the file, the slot the newest store is in, its generation and the value it holds */
    int fno_fd, fno_slot;
    uint64_t fno_gen;
    atomic_uint_fast64_t fno_durable;
    atomic_uint_fast64_t fno_block, fno_seq; /* the floors FNO holds (0: none known); written under fno_lock */
    uint64_t wal_seq_min; /* the open's: segment numbers start here at least (eng_reopen; what the old engine used) */
    pthread_mutex_t fno_lock; /* after dir_sync_lock, before fail_lock; held across the store's I/O */
    atomic_uint_fast64_t st_fno_syncs;
    atomic_uint_fast64_t wal_durable; /* the last position durable (with the WAL on: an fno; see eng_leader_commit) */
    /* the periodic sync's clock (the walsync thread's own after it starts): set by the open just before it starts the
     * walsync thread, so the first sync is due wal_sync_ms after the open, not at the first wake. The st_ fields are
     * for tests/test_fno.c (test_wal_clock, test_wal_cadence): rounds done, periodic syncs, the deadline of the first
     * one as its first wait computed it, and the `now` of the first two. */
    int64_t last_wal_sync_ms;
    atomic_uint_fast64_t st_flusher_rounds, st_walsync_rounds, st_periodic_syncs;
    atomic_int_fast64_t st_sync_due0, st_sync_at[2];
    /* reusable scratch for mt_write (memtable.c), guarded by flush_lock and freed in wal_close via tsdb_free_big */
    uint32_t *fl_s;
    int64_t *fl_t;
    uint64_t *fl_v;
    uint32_t *fl_ids;
    size_t fl_rows_cap, fl_ids_cap;
    bool flusher_stop;
    bool has_flusher;
    bool has_walsync;
    pthread_t flusher;
    pthread_t walsync;

    atomic_uint_fast64_t st_merges, st_merged_rows, st_passthrough;
    atomic_uint_fast64_t st_wal_bytes, st_wal_syncs; /* tsdb_get_volume_stats; bumped by the WAL writer role */
    atomic_int_fast64_t follow_ok_ms; /* follower: mono_ms() of the last refresh that succeeded */
    atomic_uint_fast64_t st_broken_parts, st_follow_errors;

    /* writer: MANIFEST for followers, delayed deletion of replaced parts */
    pthread_mutex_t manifest_lock;
    uint64_t manifest_version;
    uint64_t wal_flushed; /* segments up to this are entirely in parts (db->lock) */
    /* segments up to wal_removed are unlinked, up to wal_removed_synced durably (db->lock): an empty part (a
     * merge's wal_seq anchor) is needed only while a segment up to its wal_seq may come back at open */
    _Atomic uint64_t wal_removed, wal_removed_synced; /* written under db->lock; the second also by eng_sync_dir */
    graveyard_entry *graveyard;
    size_t ngraveyard, graveyard_cap;

    /* follower */
    bool follower_stop;
    bool has_follower;
    pthread_t follower;
    pthread_mutex_t refresh_lock;
    uint64_t follow_version;
    uint64_t follow_check; /* the checksum of the MANIFEST taken: versions start again at every writer's open */
    int64_t manifest_bad_since; /* follower: MANIFEST failed its checks since (monotonic ms), else 0 */
    bool manifest_reported;     /* follower: and that was logged */
    char broken_reported[96];   /* follower: the last broken part logged */
    int64_t part_gone_since;    /* follower: every attempt has met a listed part under no name since (monotonic ms) */
    char part_gone[256];        /* follower: the last such part's name (follow_part_gone) */
    uint32_t part_gone_names;   /* follower: how many names went missing in turn since part_gone_since */
    bool part_gone_reported;    /* follower: and that was logged */
    int64_t series_bad_since;   /* follower: SERIES has failed series_reload's checks since (monotonic ms), else 0 */
    bool series_bad_reported;
    int64_t series_gap_since;   /* follower: the oldest series SERIES lacks is missing since (monotonic ms), else 0 */
    /* follower: when each count of series first went missing ({need, since}, need increasing): the patience runs
     * per record, from when the first one SERIES lacks went missing, not from the start of a gap that a writer
     * creating series steadily would keep open for good */
    struct {
        uint32_t need;
        int64_t since;
    } sgap[32];
    uint32_t nsgap;
    bool writer_nofsync;        /* follower: the writer's MANIFEST says it runs without fsync */
    uint64_t follow_flushed, follow_active;
    wal_tail tails[MAX_TAILS]; /* oldest first; the array is changed under db->lock + buf_lock */
    size_t ntails;
    _Atomic uint64_t tail_lsn; /* rows added to tails (written under buf_lock, release-stored per record): bounds snapshot_take and qcut */

    /* fail-stop (eng_fail): set once, never cleared; fail_msg is written under
     * fail_lock before `failed` is stored, so whoever sees `failed` can read it.
     * Read-mostly state (quiesced, diverged, bg_error, stats, lt) shares this line,
     * which nothing mutates per call... */
    _Alignas(64) atomic_bool failed;
    atomic_bool quiesced;  /* no new caller: the volume is being recovered */
    atomic_bool diverged;  /* R7 (src/eckeep.c, D5): a settle's digest did not match: refused like quiesced, also after
                            * a restart (the DIVERGED file, src/ecdiverge.h) until `volume diverged --clear`
                            * (tsdb_volume_resume does not clear it) */
    atomic_bool disk_full; /* R13 r13-fill (E53): volume's disk is >= young_high_pct (early retired release + merge hold) */
    atomic_uint_fast64_t st_early_releases; /* R13 r13-fill: matched retired settle parts released early while disk_full */
    atomic_uint_fast64_t st_merges_held;    /* R13 r13-fill: background merge cycles held while disk_full */
    int bg_error;
    /* statistics (stats.c): `stats` exists once the sweeper has started and is freed by eng_close; `stats_on` is
     * set (under db->lock, after `stats` is complete) while list changes push events into its ring */
    _Atomic(struct estats *) stats;
    atomic_bool stats_on;
    atomic_flag stats_starting;
    /* the latest table (latest.c): NULL without one (latest_cache 0, a follower or a read-only open) */
    ltab *lt;
    /* ...not on the lines of `refs` and `mrefs`, which every call/metadata lookup increments and decrements:
     * each sits on its own cache line so hot refcount traffic never bounces read-mostly flags or each other */
    _Alignas(64) atomic_int refs; /* callers inside this engine through the tsdb handle (volumes.c, ha.md 15.5 step 2) */
    _Alignas(64) atomic_int mrefs; /* name, type and class lookups on it (route_meta): they never block a recovery's idle wait,
                                    * only the free of a retired engine (a steady stream of lookups must not starve it) */
    _Alignas(64) int crefs; /* request cuts (qcuts) holding parts of this engine (eng_cut_hold), under idle_mu: they keep
                             * the engine's memory and directory alive past a recovery, never count in `refs` (a recovery
                             * must not wait for a call that is stuck in another volume) */
    bool retire_deferred;  /* tsdb_volume_reopen swapped it out while a cut was still held: the last cut retires it */
    void *retire_owner;    /* the tsdb handle it does that for */
    uint32_t adopted_series, adopted_states; /* the first names the next engine took over (eng_adopt_names) */

    struct tlist *tl;       /* the tenant list the sweeper is to count by (stats_priv.h), under tl_mu */
    pthread_mutex_t tl_mu;  /* a leaf */
    bool retiring;        /* eng_close keeps the names of the dictionaries (eng_retire) */
    bool saved;           /* halted, and since then all it holds in memory was found or put in the volume's files */
    bool relogging;       /* halted, and an attempt to open the volume again began to write the log again */
    union { atomic_bool halted; uint64_t halted_word_; }; /* eng_halt ran: no thread of its own, never in service again */
    pthread_mutex_t fail_lock; /* innermost; held only to fill fail_msg */
    pthread_mutex_t dir_sync_lock; /* eng_sync_dir; inside every lock but fail_lock */
    pthread_cond_t dir_sync_cv;    /* group-commit waiters for eng_sync_dir */
    uint64_t dsync_want;           /* highest dir-sync ticket requested under dir_sync_lock */
    bool dsync_active;             /* true while one thread is executing tsdb_fsync(db->dirfd) */
    struct jr_p2_group *p2_grp;    /* Phase 2 group-commit state for parallel leader bulk inserts (insert.c) */
    char fail_msg[256];

    latest_hook_fn lt_hook; /* test hook (tests/test_latest.c), NULL otherwise */
    void *lt_hook_arg;
};
_Static_assert(sizeof(struct eng) % 64 == 0, "eng must fill whole cache lines");

/* the list functions' hooks (db.c): one branch while statistics are off */
static inline void stats_ev_add(eng *db, part *p)
{
    if (UNLIKELY(atomic_load_explicit(&db->stats_on, memory_order_acquire)))
        stats_push(db, p, STAT_EV_ADD);
}
static inline void stats_ev_remove(eng *db, part *p)
{
    if (UNLIKELY(atomic_load_explicit(&db->stats_on, memory_order_acquire)))
        stats_push(db, p, STAT_EV_REMOVE);
}

/* Fail-stop. After a storage error that leaves durable state uncertain (a
 * failed WAL write or fdatasync, a failed directory fsync after a publish, a
 * failed MANIFEST rewrite, a failed series dictionary append) the engine stops
 * writing for good: Linux may drop the dirty pages of a failed fsync and clear
 * the error, so a retry can "succeed" without the data (PostgreSQL's
 * "fsyncgate", 2018). eng_fail records the first such error (`what` failed
 * with `err`, an errno), prints one line to stderr and sets db->failed; call
 * it before waking anyone who waits for the failed operation. Any lock may be
 * held: it takes only fail_lock, which nests inside every other lock. From then
 * on every write path returns TSDB_ERR_IO at once (eng_check), background
 * threads stop writing, reads keep working, and reopening recovers what was
 * durable. */
void eng_fail(struct eng *db, const char *what, int err);
/* fsync of the database directory after naming or removing files, failing the
 * engine (with `what`) if it fails. All callers share one directory fd, and a
 * writeback error is reported once per open file: a concurrent or later fsync
 * returns 0 although the entries of the failed one may never reach the disk.
 * So these fsyncs take turns, and none succeeds once the engine has failed:
 * a 0 means every entry named before the call is durable. */
int eng_sync_dir(struct eng *db, const char *what);
/* TSDB_ERR_IO once the engine has failed, else 0. */
static inline int eng_check(struct eng *db)
{
    return atomic_load_explicit(&db->failed, memory_order_acquire) ? TSDB_ERR_IO : 0;
}
/* R8 (src/ppos.h): the log position of every row a memtable takes, at its three append sites (mem_insert, the replay,
 * a replica's apply_rows), in the hold of buf_lock that adds the rows (the replay: its own memtable, alone). Row j is
 * ts[j] at position fno + (ix ? ix[j] : j). One load and a branch unless db->ppos (an ec cluster volume). */
enum { PPOS_SITE_INSERT, PPOS_SITE_REPLAY, PPOS_SITE_APPLY, PPOS_SITES };
/* test hooks (tests/test_replica.c ppos_sites, ppos_record): told of every call at every append site, and of every
 * parts_commit and named merge output with the position it records (first: the first name), whether db->ppos or not */
extern void (*ppos_test_note)(struct eng *db, memtable *m, int site, const int64_t *ts, size_t n, uint64_t fno,
                              const uint32_t *ix);
extern void (*ppos_test_record)(struct eng *db, const char *first, size_t n, uint64_t pos);
void ppos_note(struct eng *db, struct memtable *m, int64_t ts, size_t n, uint64_t fno);
static inline void eng_ppos_rows(struct eng *db, memtable *m, int site, const int64_t *ts, size_t n, uint64_t fno,
                                 const uint32_t *ix)
{
    if (__builtin_expect(ppos_test_note != NULL, 0))
        ppos_test_note(db, m, site, ts, n, fno, ix);
    if (__builtin_expect(db->ppos == NULL, 1))
        return;
    for (size_t j = 0; j < n; j++)
        ppos_note(db, m, ts[j], 1, fno + (ix ? ix[j] : j));
}
/* The log position of the parts this thread commits next on db (parts_commit's ppos_record; src/replica.c): a leader's
 * COMMIT marker (armed by jr_precommit for db, used once) or the one a replica applies; 0 for a flush (each part's from
 * its memtable's map). */
uint64_t jr_part_pos(struct eng *db);
/* The last position a reader may see: in sync mode what is durable, and on a leader no further than the commit point
 * (C7: a leader applies only up to it, as every replica does). Unchanged for every other engine. */
/* the marker type of the record a leader admits on this thread (jr_ops.admit), 0 for rows: read only by test hooks
 * (repld.c's admithold holds the admit of one kind) */
extern __thread uint16_t eng_admit_marker;
static inline const struct jr_ops *eng_jr(struct eng *db) { return __atomic_load_n(&db->jr, __ATOMIC_ACQUIRE); }
/* Every write of every engine ends here, a plain engine's one-row insert of some 70 ns too: only a leader's looks for
 * what it noted (leader_owe). An engine that is a leader's stays one (db->jr is set once), so no note is missed. */
static inline int leader_answer(struct eng *db, int rc) { return eng_jr(db) ? leader_answer_owed(db, rc) : rc; }
static inline uint64_t eng_visible(struct eng *db)
{
    uint64_t v = db->wal_enabled && db->opt.wal_sync_ms == 0 ? atomic_load(&db->wal_durable) : UINT64_MAX;
    if (eng_jr(db) && eng_test_mutant != MUT_LEADER_VISIBLE_DURABLE) {
        uint64_t c = atomic_load(&db->lead_commit);
        v = c < v ? c : v;
    }
    return v;
}
/* The abandon flag of the request this thread runs (tsdb_set_abandon_flag; ha.md 15.3): a request parked on a stuck
 * volume is told to discard its work. Checked at the two places where a request's effects become visible or
 * durable: in mem_insert before the WAL append, and under publish_lock before block numbers are given out. A step
 * already past its check completes. The pointer is thread-local, which is right only because every such step runs
 * on the request thread (scheduler helpers never publish): a path that publishes from a helper thread has to pass the
 * flag on explicitly. Embedded use never sets it, so nothing is abandoned there.
 * Two workers of the engine set it as well, around what they ask of a cluster volume's stripe members: the clean-up
 * (ecgcmk_work) and a settle's put (settle_put_as). Their flag is raised when the engine stops, and the chunk server's
 * client (server/chunksrv.c call_over) then gives up a call it waits in: a close must not wait for a member that is
 * dead or hangs. */
extern __thread const volatile int *cur_abandon;
static inline int eng_abandoned(void)
{
    const volatile int *f = cur_abandon;
    return f && __atomic_load_n(f, __ATOMIC_ACQUIRE) ? TSDB_ERR_ABANDONED : 0;
}
/* 0 while healthy; TSDB_ERR_IO with the message (directory, what failed, errno) once failed. */
int eng_failed_msg(struct eng *db, char *msg, size_t len);

codec_ctx *cc_get(struct eng *db);
void cc_put(struct eng *db, codec_ctx *c);
extern __thread size_t cc_gets; /* contexts this thread took (db.c); for tests: statistics alone take none */

/* classes.c: the partition key of a row, and a key's class and time range [lo, hi) (hi saturates at INT64_MAX
 * for the last partition, which then holds INT64_MAX itself) */
int64_t partition_of(struct eng *db, uint32_t series, int64_t ts);
void partition_range(const struct eng *db, int64_t key, int64_t *lo, int64_t *hi);
/* A drop (eng_drop_before) is under way that retires this partition: no new merge or rewrite may start in it, or
 * the drop could wait for as long as merges keep being selected. Caller holds db->lock. */
bool partition_dropping(const struct eng *db, int64_t key);
/* merge.c: p->ttl_any / ttl_all for retention generation gen (db->lock held): when some row / every row and tombstone of
 * p has expired by retention "now" (INT64_MAX: never / not known). The TTL pass's and the cluster settle policy's. */
void ttl_compute_locked(struct eng *db, struct part *p, uint32_t gen);
int partition_class(const struct eng *db, int64_t key);
/* Lists committed parts, taking over the caller's references. Caller invokes
 * manifest_publish(db) after releasing publish_lock. Cannot fail: once listed,
 * the parts are published and must not be discarded. */
void db_add_parts(struct eng *db, part **ps, size_t n);
/* Standalone publisher gate against unlocked drop intent I/O (db.c): called under publish_lock before parts_commit
 * (never holding latest_rw) and ended under db->lock when listed (or via db_pub_end on error). */
void db_pub_begin(struct eng *db, part **ps, size_t n);
void db_pub_end_locked(struct eng *db);
void db_pub_end(struct eng *db);
void db_wait_merges(struct eng *db, int64_t partition);
/* Per-partition non-EC part-count cap (default PARTS_TO_THROW_INSERT; tests may lower it; 0 disables). */
extern atomic_size_t parts_to_throw_insert;
void db_recompute_max_parts_locked(struct eng *db);
int eng_check_part_cap(struct eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n, int ucls,
                       uint64_t gen);
bool partcap_set_skip(bool skip);
void partcap_clear_last_refused(void);
bool partcap_take_last_refused(uint32_t *vol_out);
extern void (*partcap_test_after_precheck)(void *arg);
extern void *partcap_test_after_precheck_arg;
void db_stall_clear_locked(struct eng *db, int64_t partition); /* a merge of the partition committed */
/* How long (ms) db_wait_merges lets a partition's part count stand while no merge of it runs, before an insert goes on;
 * a variable so that tests can shorten it. */
extern atomic_int wait_stall_ms;
/* test hook: the merge thread's merges sleep this many ms (0: off) and then fail with TSDB_ERR_IO, like a merge
 * output that cannot be written (ENOSPC, EIO before it has a name): nothing is marked, the sources stay */
extern atomic_int merge_fault_ms;
/* the background merges' cap is per device (src/merge.c): its size, and a test hook that gives a volume a fake device */
int merge_slot_limit(void);
dev_t merge_dev_of(struct eng *db); /* the device a volume's merges are counted on (its directory's st_dev) */
extern dev_t (*merge_test_dev)(struct eng *db);
extern void (*_Atomic merge_test_busy)(void); /* test hook: called between a refused slot and the queue for one */
/* test hook on the slot queue, called with the device's mutex held (so the events are in one order, and the hook takes
 * no engine lock): what happened to a thread's request for a slot. `w` names the queue place (a waiter), `arg` is the
 * number of waiters ahead at MERGE_EV_QUEUED. test_failstop merge_slots_fair judges the order of the hand-offs by them. */
enum { MERGE_EV_REFUSED = 1, MERGE_EV_TAKEN, MERGE_EV_LATE, MERGE_EV_QUEUED, MERGE_EV_HANDOFF, MERGE_EV_GRANTED,
       MERGE_EV_GAVEUP };
extern void (*_Atomic merge_test_slot)(int ev, struct eng *db, const void *w, int arg);
/* planted bugs of the queue (tests: test_failstop --only-merge-fair --mutant): MERGE_MUT_POLL no queue, a refused
 * thread polls for a free slot again; MERGE_MUT_LIFO a waiter queues before the others instead of behind them */
enum { MERGE_MUT_NONE, MERGE_MUT_POLL, MERGE_MUT_LIFO };
extern int merge_test_mutant;
/* planted bugs of the round-to-nearest wrappers (fpmode.h; test_threads, test_levels --mutant) */
enum { FP_MUT_TWA = 1, FP_MUT_PW, FP_MUT_X87, FP_MUT_IX, FP_MUT_COPY, FP_MUT_LTAB, FP_MUT_LTTB, FP_MUT_CLS, FP_MUT_GUARD, FP_MUT_OBS,
       FP_MUT_RESAMPLE };
extern int fp_test_mutant;
size_t partition_part_count_locked(struct eng *db, int64_t partition);
void db_parts_insert_locked(struct eng *db, part *p);
void db_parts_remove_locked(struct eng *db, part *p);
part **db_snapshot(struct eng *db, int64_t start, int64_t end, size_t *n);
void db_release(part **parts, size_t n);

/* merge.c */
struct ecd_cut;
struct requant_plan;
void *merge_thread_main(void *arg);
int merge_parts(struct eng *db, part **src, size_t k, part **out);
int merge_parts_reencode(struct eng *db, part **src, size_t k, const struct ecd_cut *cuts, size_t ncuts,
                         bool keep_tombs, part **out);
int merge_parts_requant(struct eng *db, part **src, size_t k, const struct requant_plan *rq, part **out);
bool merge_commit_locked(struct eng *db, part **src, size_t k, part *out, int rc);

/* insert.c: sorts (stably), keeps the last row per (series, ts), writes one
 * part per partition. Parts are published, or handed back in `collect`. With `refuse` (rows from a caller, not
 * a flush of the WAL), a row at TS_UNREACHABLE fails the insert with TSDB_ERR_INVALID. */
/* ucls >= 0: every series of the batch has that class at every time (cls_uniform); -1: looked up per series. */
/* `fence` (without collect): the caller's lw_enter, left as soon as the parts are published or have failed. */
int insert_rows(struct eng *db, int type, const uint32_t *series, uint32_t const_series, const int64_t *ts,
                const void *v, size_t n, uint64_t wal_seq, part_list *collect, bool refuse, int ucls,
                const uint64_t *gen, struct lw_fence *fence);
int insert_rows_ex(struct eng *db, int type, const uint32_t *series, uint32_t const_series, const int64_t *ts,
                   const void *v, size_t n, uint64_t wal_seq, part_list *collect, bool refuse, int ucls,
                   const uint64_t *gen, struct lw_fence *fence, bool do_quant);
/* Replicated leader parallel bulk insert: runs sort/encode/write/ship/stage outside jr_serial, then acquires
 * lw_enter(jr_serial) only for memtable flush (if pending), MK_COMMIT append+quorum wait, and parts_commit. */
int insert_rows_leader_parallel(struct eng *db, int type, const uint32_t *series, uint32_t const_series,
                                const int64_t *ts, const void *v, size_t n, int ucls, uint64_t gen);
int insert_rows_leader_parallel_ex(struct eng *db, int type, const uint32_t *series, uint32_t const_series,
                                   const int64_t *ts, const void *v, size_t n, int ucls, uint64_t gen,
                                   bool do_quant);
int jr_stage_prepare(struct eng *db, struct part **ps, size_t n, struct jr_staged *out);
void jr_stage_abort(struct eng *db, struct jr_staged *st);

/* Last write wins in real time (memtable.c). Memtable rows rank above every part, so a small write to a key of a
 * large insert, replace or delete must not be acknowledged while that write is between its memtable flush and its
 * publish: it would be older than the large write and still win. The large write describes its keys in a fence
 * (conservatively: a timestamp range per bucket of series), registers it with lw_enter in the same step that
 * decides whether the memtable needs a flush (a row added before is flushed under an older block number, one added
 * after sees the fence), and leaves with lw_leave once its parts are published or have failed. mem_insert waits,
 * holding no lock and before it appends anything, while one of its rows falls inside a registered fence, so
 * nothing the large write waits for (a flush, the WAL writer role, publish_lock) can wait for it. Rows that wait
 * reach the WAL after the publish, so a replay ranks them above the large write as well. A false overlap (another
 * series in the same bucket) only delays a write. A waiter sleeps on the cv of a fence it overlaps, so a large
 * write that leaves wakes only the writes it held. Large writes never wait for small ones: while overlapping large
 * writes follow each other without a gap, a small write into their keys waits for all of them (no ticket order:
 * passing a fence that came later, whose memtable flush has run, would bring the anomaly back). */
#define LW_BUCKETS 4096 /* a power of two: a row's bucket is a mask */
typedef struct lw_fence {
    struct lw_fence *next;
    int64_t lo, hi;   /* every key's timestamp is in [lo, hi]; lo > hi: no keys */
    uint32_t series;  /* nb == 0: the one series */
    uint32_t nb;      /* else LW_BUCKETS buckets of series (local id & (LW_BUCKETS - 1)), each with a range */
    int64_t *r;       /* nb buckets: lo, hi; valid until lw_leave */
    bool r_heap;      /* r was allocated (the thread's table was taken), else it is lw_table_take's */
    pthread_cond_t cv; /* from lw_enter to lw_leave: the writes waiting for this fence (buf_lock) */
    /* held: a waiter counted this large write's thread as held too, through hold_fn(hold_ctx, +1) (buf_lock); the
     * -1 goes to the same hook, whatever tsdb_set_write_wait_hook set since */
    bool held;
    void (*hold_fn)(void *ctx, int delta);
    void *hold_ctx;
    bool serial; /* lw_enter took jr_serial (db->jr was set): lw_leave lets go of it on this, never on db->jr again */
} lw_fence;
/* The thread's fence table (insert.c): taken until lw_table_put; NULL while taken (or on failure). */
void *lw_table_take(size_t bytes);
void lw_table_put(void);
/* The thread's value-import scratch (insert.c -> volumes.c vals_import): NULL while taken (or on failure). */
void *vals_scratch_take(size_t bytes);
void vals_scratch_put(void);
int lw_fence_rows(lw_fence *f, const uint32_t *series, uint32_t const_series, const int64_t *ts, size_t n);
void lw_fence_range(lw_fence *f, uint32_t series, int64_t start, int64_t end); /* [start, end) */
bool lw_enter(struct eng *db, lw_fence *f); /* returns whether the memtable holds rows to flush first */
void jr_serial_lock(struct eng *db);         /* in the order the callers came (a ticket), never a thread's again first */
void jr_serial_unlock(struct eng *db);
void lw_leave(struct eng *db, lw_fence *f);
/* Batch variants for Phase 2 group commit: caller already holds jr_serial_lock; each thread frees its own fence with
 * lw_fence_free() after lw_leave_batch() so __thread lw_table_put() runs on the owning thread. */
bool lw_enter_batch(struct eng *db, lw_fence **fs, size_t n);
void lw_leave_batch(struct eng *db, lw_fence **fs, size_t n);
void lw_fence_free(lw_fence *f);
struct jr_p2_group *jr_p2_group_new(void);
void jr_p2_group_free(struct jr_p2_group *g);
size_t jr_p2_test_queued(struct jr_p2_group *g); /* tests: the large inserts that wait to be committed by another's thread */
int part_list_push(part_list *l, part *p);
int parts_publish(struct eng *db, part **ps, size_t n);

/* the storage engine for one directory; the public API in tsdb.h wraps these */
int eng_open(const char *dir, const tsdb_options *opts, eng **out);
/* the same with the scheduler of the tsdb that owns the engine */
int eng_open_sched(const char *dir, const tsdb_options *opts, sched *s, eng **out);
int eng_close(eng *db);
/* As eng_close, for an engine replaced by a fresh open of its directory (ha.md 15.5): the name strings stay, for the
 * `tsdb_series_name` pointers callers hold until tsdb_close. */
int eng_retire(eng *db, pthread_mutex_t *mu, char ***kept, size_t *nkept, size_t *capkept);
/* Recovery of a halted engine (revalidate.c, ha.md 15.5 step 3 and 4); see tsdb_volume_reopen. */
int wal_verify_tail(eng *db, const char *dir); /* 0 intact, 1 the storage lost what was durable, <0 error */
int wal_relog(eng *db, const char *dir, uint64_t *rows); /* each memtable's segment, written again from memory */
#define WAL_RELOG_FILE "RELOG" /* from here on the files it lists are the log: wal_<seq>.relog, SESSIONS.relog */
#define WAL_RELOG_TMP "RELOG.tmp"
#define SESS_RELOG SESS_FILE ".relog"
bool wal_relog_name(const char *name); /* wal_<seq>.relog, and .relog.tmp until it is whole and synced */
int wal_relog_finish(int dirfd, const char *dir); /* a writer's open: a set that RELOG names takes its names */
extern void (*eng_test_relog_rename)(int dirfd, const char *to); /* tests: just before a segment is replaced */
/* tests: a re-log fails at this step, once: the sync after RELOG got its name, the rename of the second segment, the sync
 * after RELOG is gone */
enum { RELOG_FAIL_NAMED = 1, RELOG_FAIL_HALFWAY, RELOG_FAIL_DONE };
extern int eng_test_relog_fail;
extern void (*eng_test_rest_write)(eng *db); /* tests: just before the rest of a sealed segment is written */
typedef struct reval_part {
    char name[96];
    int64_t partition;
    uint64_t min_block, max_block, rows;
    uint32_t nt;
} reval_part;
int reval_dicts(eng *old, const char *dir, uint64_t *series_added, uint64_t *states_added);
int reval_capture(eng *old, reval_part **out, size_t *n);
void reval_parts(const eng *neu, const reval_part *x, size_t nx, uint64_t *lost, uint64_t *lost_rows);
/* reval_parts as the `check` of eng_reopen: it runs before the new engine's threads start (see there). */
typedef struct reval_check {
    const reval_part *x;
    size_t nx;
    uint64_t lost, lost_rows; /* out */
} reval_check;
void reval_check_open(const eng *neu, void *arg);
void reval_logs(const eng *old, const eng *neu, uint64_t *lost_bytes);
void eng_halt(eng *db);
/* The close of this engine leaves the directory as it is: another engine has it (a retired one's), or an open that failed
 * in the end may have replayed the log already (a halted one's), and what this one still has in memory would be written
 * beside the same rows. What only the memory holds goes into the log instead, which an open takes once (volume_save,
 * src/volumes.c). Without a WAL no open can have taken the rows, so they are flushed as ever. */
static inline bool eng_hands_off(const eng *db)
{
    return db->retiring ||
           (atomic_load(&db->halted) &&
            (db->wal_enabled || atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL) &&
            eng_test_mutant != MUT_HALT_FLUSH);
}
/* A new engine for the directory of `old` (halted, closed afterwards by eng_retire) that takes over its lock.
 * `check(neu, arg)`, when given, runs on the opened engine before its merge and flush threads start: the only moment
 * its parts list is read without a lock and still the one the storage held. */
int eng_reopen(eng *old, const char *dir, const tsdb_options *opts, struct sched *qs, eng **out,
               void (*check)(const eng *neu, void *arg), void *arg);
int eng_series(eng *db, const char *name, int type, uint32_t *id);
int eng_series_ex(eng *db, const char *name, int type, uint8_t flags, uint32_t *id);
int eng_series_ex_hook(eng *db, const char *name, int type, uint8_t flags, uint32_t *id, bool *created,
                       int (*pre_sync)(void *ctx, uint32_t id), void (*post_sync)(void *ctx, int rc), void *pre_ctx);
/* Replica apply variant for S5/S6 MK_LOSSY_CREATE: runs under series.append_lock without d->before_append. */
int eng_series_apply_hook(eng *db, const char *name, size_t len, int type, uint8_t flags, uint32_t id,
                          int (*pre_sync)(void *ctx, uint32_t id), void (*post_sync)(void *ctx, int rc), void *pre_ctx);
int eng_series_lookup(eng *db, const char *name, uint32_t *id);
uint32_t eng_series_count(eng *db);
/* whether part p holds rows or tombstones of a series id >= n (the first such id in *s); db.c */
bool part_beyond_series(const part *p, uint32_t n, uint32_t *s);
const char *eng_series_name(eng *db, uint32_t id);
int eng_series_type(eng *db, uint32_t id);
int eng_series_flags(eng *db, uint32_t id);
static inline ts_mode eng_series_mode(eng *db, uint32_t id)
{
    int t = eng_series_type(db, id);
    int f = eng_series_flags(db, id);
    return series_ts_mode(t, f >= 0 ? (uint32_t)f : 0u);
}
int eng_state(eng *db, const char *name, bool create, uint32_t *code);
/* A replica's clock (replica.c): the newest commit_ms or NOW it applied, from parts at open; never the wall clock. */
int64_t replica_now_ms(eng *db);
void replica_now_advance(eng *db, int64_t ms);
/* Replica only (replica.c): the leader's SERIES and STATE records. The id must be the dictionary's next one or an
 * entry that is there already with this name (and type/flags); anything else is TSDB_ERR_CORRUPT. */
int eng_series_apply(eng *db, const char *name, size_t len, int type, uint8_t flags, uint32_t id);
int eng_state_apply(eng *db, const char *name, size_t len, uint32_t id);

/* ---- HA per-volume session-seq deduplication (src/session.c) ---- */
#define TSDB_SESSION_TAB_MAX 4096u
#define SESS_FILE "SESSIONS"
typedef struct tsdb_write_idemp {
    uint8_t session[16];
    uint64_t seq;
    uint32_t attempt;
} tsdb_write_idemp;
extern __thread const tsdb_write_idemp *cur_write_idemp;
void tsdb_set_write_idemp(const tsdb_write_idemp *idemp);
struct sess_guard {
    uint8_t session[16];
    struct sess_guard *prev, *next;
    size_t waiters;
    void (*hold_fn)(void *, int);
    void *hold_ctx;
    bool held;
    bool active;
};
struct sess_tab *sess_tab_new(size_t cap);
void sess_tab_free(struct sess_tab *st);
void sess_tab_lock_session(struct eng *db, const uint8_t session[16], struct sess_guard *g);
void sess_tab_unlock_session(struct sess_tab *st, struct sess_guard *g);
bool sess_tab_seen(struct sess_tab *st, const uint8_t session[16], uint64_t seq);
void sess_tab_record(struct sess_tab *st, const uint8_t session[16], uint64_t seq);
int sess_tab_pin_reserve(struct sess_tab *st);
void sess_tab_pin_cancel(struct sess_tab *st);
void sess_tab_pin(struct sess_tab *st, uint64_t fno);
void sess_tab_unpin(struct sess_tab *st, uint64_t fno);
void sess_tab_commit_pin(struct sess_tab *st, uint64_t fno, const uint8_t session[16], uint64_t seq);
uint64_t sess_tab_min_pin(struct sess_tab *st);
void sess_tab_wait_pins_below(struct sess_tab *st, uint64_t fno_end);
int sess_tab_merge(struct sess_tab *dst, struct sess_tab *src); /* 0, TSDB_ERR_NOMEM: nothing merged */
int sess_tab_load(struct sess_tab *st, int dirfd); /* no file: 0 */
int sess_tab_load_from(struct sess_tab *st, int dirfd, const char *name); /* no file: TSDB_ERR_NOTFOUND */
int sess_tab_save(struct sess_tab *st, int dirfd, bool fsync);
int sess_tab_save_eng(struct eng *db, bool fsync);
int sess_tab_save_to(struct sess_tab *st, int dirfd, const char *name, bool fsync);
bool sess_tmp_name(const char *name);
const char *eng_state_name(eng *db, uint32_t code);
/* v: slots of `type`; every series must be of that type */
int eng_insert(eng *db, int type, const uint32_t *series, const int64_t *ts, const void *v, size_t n);
int eng_insert_ex(eng *db, int type, const uint32_t *series, const int64_t *ts, const void *v, size_t n,
                  uint32_t write_flags);
/* The calling thread's grow-only buffer `which` (0, 1, 2) of at least `bytes`, for a caller that rearranges a batch
 * before eng_insert (the volume split, narrowed ids): a fresh malloc per batch of 8M rows or more is an mmap whose
 * pages fault in again every time, on every thread at once. Contents are lost when it grows; NULL on failure. */
void *eng_insert_scratch(int which, size_t bytes);
int eng_insert_series(eng *db, int type, uint32_t series, const int64_t *ts, const void *v, size_t n);
int eng_insert_series_ex(eng *db, int type, uint32_t series, const int64_t *ts, const void *v, size_t n,
                         uint32_t write_flags);
int eng_commit(eng *db);
int eng_flush(eng *db);
extern size_t desc_window_rows;
/* Raw rows in time order; v as slots of the series' type. */
/* ---- query internals shared with twa.c (query.c) ---- */
/* A part can have several entries: granules overlapped by a newer tombstone are decoded, filtered and moved to
 * `mem`, so parts[i] answers only for granules [gi[i], gj[i]) and those hold no deleted or expired row. Readers
 * use gi/gj, never part_find on parts[i]: only then do statistics stay exact. */
typedef struct snapshot {
    part **parts;
    uint32_t *gi, *gj; /* per entry: the granules of the series in the range */
    size_t np;
    mem_run *mem; /* rows of the series from memtables, oldest memtable first, and from parts with deletes */
    uint64_t *mprio; /* per run: its priority on equal timestamps */
    size_t nmem;
    int64_t start, end; /* the range gi/gj were found for */
    uint64_t lossy_finer_seq; /* W15: ignore finer lossy entries installed after this snapshot */
    bool borrowed;      /* parts[0..np) are pinned by a qcut: do not part_ref / part_unref */
    bool parts_owned;   /* parts array itself is heap-allocated and freed on release */
    part *inline_parts[64];
    uint32_t inline_gi[64], inline_gj[64];
} snapshot;
int snapshot_take(struct eng *db, uint32_t series, size_t w, int64_t start, int64_t end, snapshot *s);
void snapshot_release(snapshot *s);

/* One engine as of one instant, for every series of a multi-series request (tsdb_query_multi): the parts list,
 * the memtables with the last WAL sequence they may show, taken under db->lock like a snapshot. Snapshots of the
 * request's series are cut from it, so an insert is seen by all of them or by none. The parts are referenced once
 * per engine, not per series. */
typedef struct qcut {
    struct eng *db;
    part **parts;
    size_t np;
    bool has_range;
    int64_t rstart, rend;
    memtable *ms[MAX_FLUSHING + 1]; /* the flushing memtables, oldest first, then the active one */
    size_t nms;
    bool has_active;               /* ms[nms - 1] was the active memtable: read under buf_lock */
    memtable *tails[MAX_TAILS];
    size_t ntails;
    uint64_t visible, tail_visible; /* rows with a higher lsn came after the cut */
    uint64_t lossy_finer_seq;       /* W15: ignore finer lossy entries installed after this cut */
} qcut;
typedef struct qcuts {
    pthread_mutex_t lock;
    qcut **c; /* each cut on its own: a pointer handed out stays valid while the array grows */
    size_t n, cap;
    bool has_range;
    int64_t rstart, rend;
} qcuts;
/* Per-thread route and cut cache during tsdb_query_multi (volumes.c / query.c / multi.c): holds one eng_ref on the
 * current volume while executing a run of series so consecutive series on the same volume skip t->lock, eng_ref/unref,
 * and cur_cuts->lock. Released before any blocking wait, user callback delivery, volume switch, or worker exit. */
typedef struct route_cache {
    struct tsdb *t;
    struct eng *e;
    uint32_t vol;
    int depth;
    qcuts *cuts;
    qcut *cut;
} route_cache;
extern __thread route_cache *cur_route;
void route_cache_release(route_cache *rc);
/* One engine's cut on its own (latest.c): taken, then released, by the caller; the qcut is not heap-allocated. */
int cut_take(struct eng *db, qcut *c);
int snapshot_cut(struct eng *db, const qcut *c, uint32_t series, size_t w, int64_t start, int64_t end, snapshot *s);
void cut_release(qcut *c);
/* A request's cuts (qcuts) keep each engine they cut allocated, with its directory open, until the request ends;
 * a recovery does not wait for them (volumes.c: the engine it replaced is retired by the last cut's drop) */
void eng_cut_hold(struct eng *db);
void eng_cut_drop(struct eng *db);
extern __thread qcuts *cur_cuts; /* the multi-series request this thread works for; NULL elsewhere */
void qcuts_init(qcuts *cs);
void qcuts_init_range(qcuts *cs, bool has_range, int64_t rstart, int64_t rend);
void qcuts_free(qcuts *cs);
/* The calling thread's cuts and cached route, put aside while a callback of the host runs, which may call tsdb again: a
 * query of its own sees what was written since the cut, and leaves nothing of itself in the request's cuts (an engine of
 * another database it opens and closes would be freed under them). */
typedef struct host_scope {
    qcuts *cuts;
    route_cache *route;
} host_scope;
static inline host_scope host_enter(void)
{
    host_scope h = {cur_cuts, cur_route};
    cur_cuts = NULL;
    cur_route = NULL;
    return h;
}
static inline void host_leave(host_scope h)
{
    cur_cuts = h.cuts;
    cur_route = h.route;
}
uint64_t mem_prio(const snapshot *sn, size_t i);
/* whether mem run i came from a memtable, not from part granules decoded around tombstones */
bool mem_from_memtable(const snapshot *sn, size_t i);
/* Entry i's granules that may hold rows in [start, end): part_find limited to the entry's window. */
void snap_find(const snapshot *sn, size_t i, uint32_t series, int64_t start, int64_t end, uint32_t *gi,
               uint32_t *gj);
/* Granules [*gi, *gj) of series s that may hold rows in [start, end). */
void part_find(const part *p, uint32_t s, int64_t start, int64_t end, uint32_t *gi, uint32_t *gj);
/* part_find under a SIGBUS guard (busguard.h): 0, or TSDB_ERR_IO after a fault in p's mapping (p is then marked).
 * With `bounds`, first the cheap check that s lies in p's runs at all (*gi = *gj = 0 when not). */
int part_find_g(const part *p, const char *what, bool bounds, uint32_t s, int64_t start, int64_t end, uint32_t *gi,
                uint32_t *gj);
/* gx_ts_min and gx_ts_max of granule g, and gx_load(p, g, want, out), under the same guard: 0 or TSDB_ERR_IO */
int gx_bounds_g(const part *p, const char *what, uint32_t g, int64_t *mn, int64_t *mx);
int gx_load_g(const part *p, const char *what, uint32_t g, unsigned want, granule *out);
typedef struct src {
    const part *p;   /* NULL for a memtable run */
    uint32_t gi, gj; /* granules still to load */
    uint64_t prio;   /* newer sources win on equal timestamps */
    uint32_t at;     /* and of one part's sources (its granules, the runs decoded between them) the later one: the first
                        granule. A series may hold many rows of one timestamp, and a granule's edge fall between them */
    bool loaded;
    size_t pos, n;   /* rows [pos, n) of ts/v are in range and unread */
    int64_t *ts;
    uint8_t *v;      /* slots of `type` */
    int type;
    size_t w;        /* slot width */
    bool own;        /* ts/v are decode buffers owned by the cursor, */
    uint32_t cap;    /* of room for cap rows */
    const struct vfilter *vf; /* granules without a match are not decoded: only for a source alone in its time */
} src;
void src_init_part(src *c, const part *p, uint32_t gi, uint32_t gj, int type);
void src_init_mem(src *c, const mem_run *r, uint64_t prio, int type);
void src_free(src *c);
typedef int (*slot_fn)(void *ctx, const int64_t *ts, const void *v, size_t n);
/* Emits the union of the sources in time order according to `mode` (DUP: all rows in insertion order,
 * UNIQUE: newest row per timestamp, COUNTER: sum same-ms int64 deltas). */
int merge_stream(codec_ctx *cc, src *cur, size_t nc, ts_mode mode, int64_t start, int64_t end, slot_fn fn, void *ctx);
int eng_query_raw_ex(eng *db, uint32_t series, int64_t start, int64_t end, bool descending, size_t limit,
                     slot_fn fn, void *ctx);
/* The newest row of each of n series of one engine, at one cut of it (latest.c; design-latest.md section 5). `ends`
 * (per series) or `end`: only rows before it. Default: the newest row whose last-write-wins value is not null;
 * with_nulls: the newest row. out[i].status is TSDB_ERR_NOTFOUND for a local id that names no series. */
typedef struct latest_row {
    int32_t status;
    uint8_t kind; /* tsdb_latest_kind */
    uint8_t type;
    int64_t ts;
    uint64_t slot; /* the value, zero-extended slot bits of the series' type */
} latest_row;
int eng_latest(eng *db, const uint32_t *local, size_t n, const int64_t *ends, int64_t end, bool with_nulls,
               latest_row *out);
int eng_latest_search(eng *db, const uint32_t *local, size_t n, const int64_t *ends, int64_t end, bool with_nulls,
                      latest_row *out); /* every id searched on one cut (the slow path) */
/* The warmer's fill: the newest non-null row in the parts of the cut (no memtable in it), no cutoff. */
int eng_latest_fill(eng *db, const qcut *c, const uint32_t *local, size_t n, latest_row *out);
/* The latest table (design-latest.md steps 2): created at open when the options and the role allow, rebuilt from
 * the parts after cls_check_parts and before the WAL replay, closed with the engine. */
int latest_open(eng *db);       /* the table, empty (NULL db->lt: off) */
int latest_build(eng *db);      /* every part's runs folded in; the volume's pages reserved first */
void latest_start(eng *db);     /* the warmer thread, once the engine is up */
void latest_stop(eng *db);      /* stops the warmer (eng_halt) */
bool latest_info(eng *db, tsdb_latest_stats *st); /* tsdb_get_latest_stats; false without a table (all zero) */
bool latest_stats(eng *db, uint64_t out[6]); /* tests: see tsdb_test_latest_stats */
void latest_close(eng *db);     /* frees the table and gives its pages back to the budget */
/* A publisher's write section: lt_begin takes latest_rw for writing (no-op without a table); lt_fold, after
 * parts_commit succeeded and before the parts are listed, folds their fold lists and tombstones in block order;
 * the caller then lists them (under db->lock); lt_end bumps lgen, releases the lock and hints the warmer with the
 * ids the fold made unknown. Parts without a fold list (tombstone-only parts) fold only their tombstones. */
typedef struct lt_sec {
    uint32_t *id;
    size_t n, cap;
    bool oom;
    bool win;           /* a large flush's window (3.2) is open: lt_end closes it */
    const lfold **note; /* the window's folds left for the write section (a null over a known row) */
    size_t nnote, capnote;
    bool noteoom;       /* a note did not fit: the write section folds every list */
    void **dfree; /* the fold lists, freed by lt_end after the lock is released: at 10^6 series one is 40 MB, and its */
    size_t ndfree; /* munmap (2 ms) stalled every lookup */
    bool no_lgen;  /* tests (salvagelatest mutant): skip lgen++ in lt_end */
} lt_sec;
void lt_begin(eng *db, lt_sec *sec);
/* lt_begin for a flush's parts: a long fold list is stored in a window without the lock (3.2) */
void lt_begin_flush(eng *db, lt_sec *sec, part **ps, size_t n);
void lt_fold(eng *db, lt_sec *sec, part **ps, size_t n);
void lt_end(eng *db, lt_sec *sec);
/* in a write section of lt_begin: */
void lt_retention_lowered(eng *db, lt_sec *sec, uint32_t series, int64_t oldc);
void lt_merge_marks(eng *db, lt_sec *sec, part **src, size_t k);
void lt_salvage_marks(eng *db, lt_sec *sec, part **src, size_t k);
void lt_drop_floor(eng *db, int64_t ts);
/* the part writer's side: add the rows of one granule of `series` (strictly increasing ts, slots of type) */
int lf_granule(struct lfold **lf, size_t *n, size_t *cap, uint32_t series, int type, const int64_t *ts,
               const void *v, size_t cnt, uint32_t nulls);
int lf_summary(struct lfold **lf, size_t *n, size_t *cap, uint32_t series, int type, const struct granule *sg);
/* LTTB downsampling to `threshold` points (>= 3) of the known, finite values; state series: TSDB_ERR_INVALID.
 * desc: the same points newest first; `keep` (0: all) is how many of them the caller takes at most, which bounds
 * what newest first holds in memory (fn still decides when to stop). */
int eng_query_lttb(eng *db, uint32_t series, int64_t start, int64_t end, size_t threshold, bool desc, size_t keep,
                   slot_fn fn, void *ctx);
extern size_t lttb_buffer_bytes; /* tests make it small to exercise the two-pass way */
extern size_t local_piece_bounds; /* local periods per window of tsdb_query_group_local (0: default); tests */
extern size_t agg_dense_buckets; /* the most buckets one dense array holds (0: the default); for tests */
extern size_t dense_chunk;       /* buckets per item of the passes over a dense array (0: the default); for tests */
extern size_t agg_dense_states;  /* bucket states of all dense arrays so far (src/query.c); for tests */
extern size_t local_twa_listed;  /* bounds local TWAs have listed so far (src/calendar.c); for tests */
/* Buckets newest first with desc; at most limit non-empty ones (0: all), computing only about as many. */
int eng_query_group(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                    size_t limit, tsdb_bucket **out, size_t *nout);
/* the same with the first and the last value: tsdb_first_last_bucket results */
int eng_query_first_last(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                         size_t limit, tsdb_first_last_bucket **out, size_t *nout);
/* the values of a regular grid (resample.c); the caller checked opts, and sent slots are the series' type or float64 */
int eng_query_resample(eng *db, uint32_t series, int64_t start, int64_t end, int64_t step,
                       const tsdb_resample_opts *opts, slot_fn fn, void *ctx);
/* planted bugs of tests/test_qfeatures.c (--mutant) */
extern int rs_test_mutant;
enum { RS_MUT_GAP = 1, RS_MUT_DUP, RS_MUT_NOBEFORE, RS_MUT_CUTS };
/* the same with the spread: tsdb_spread_bucket results */
int eng_query_spread(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                     size_t limit, tsdb_spread_bucket **out, size_t *nout);
/* Order and limit for a bucketed query (query.c has the design): run computes the non-empty buckets of
 * [lo, hi), whose ends are bucket edges or the query's, ascending, as rows of `row` bytes (malloc'ed; NULL
 * when none); bound finds the newest (newest true) or oldest time in [lo, hi) after or before which every
 * bucket is empty, false when all are (a sentinel such as lo - 1 would overflow at lo = INT64_MIN). */
typedef struct bk_windows {
    const bucketer *bk;
    bool desc;
    size_t limit;
    size_t row;
    void *ctx;
    int (*run)(void *ctx, int64_t lo, int64_t hi, void **res, size_t *n);
    bool (*bound)(void *ctx, int64_t lo, int64_t hi, bool newest, int64_t *at);
} bk_windows;
int bucket_windows(const bk_windows *w, int64_t start, int64_t end, void **out, size_t *nout);
int bucketer_init(bucketer *bk, int64_t start, const tsdb_group *g);
/* Bounds must be strictly increasing (bounds_check: 0 or TSDB_ERR_INVALID). checked: the caller has checked them,
 * once for many series (tsdb_query_multi), as a check per series costs a pass over every bound for each. */
int bounds_check(const int64_t *bounds, size_t n);
extern size_t bounds_checked; /* bounds that bounds_check has looked at so far (src/query.c); for tests */
int bucketer_bounds(bucketer *bk, const int64_t *bounds, size_t n, bool checked);
/* tsdb_query_bounds, tsdb_query_spread_bounds (kind TSDB_MULTI_SPREAD) and tsdb_query_twa_bounds (TSDB_MULTI_TWA,
 * opts unused, twa used) in one, with the bounds checked or not (volumes.c) */
/* Whether o's filter suits the type of the series, for a call that ends before a query looks (it found no rows, and so
 * has nothing to ask): 0 or TSDB_ERR_INVALID, as with rows. o may be NULL. */
int query_filter_ok(tsdb *t, tsdb_sid series, const tsdb_query_opts *o);
int query_bounds_of(tsdb *t, int kind, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                    bool checked, const tsdb_query_opts *opts, const tsdb_twa_opts *twa, void **out, size_t *nout);
int64_t bucketer_key(const bucketer *bk, int64_t ts);    /* the bucket of ts */
int64_t bucketer_start(const bucketer *bk, int64_t key); /* the first instant of bucket key */
/* Time-weighted averages (twa.c). */
int eng_query_twa(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk,
                  const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);
int eng_optimize(eng *db);
int eng_drop_before(eng *db, int64_t ts);
int drop_retire(eng *db, int64_t ts); /* its part after the flush (also a replica's apply of a DROP) */
/* The feed's open: a DROP marker's retire, done again (feedlog.c). seq: the marker's segment, block: its block. */
int drop_redo(eng *db, uint64_t seq, uint64_t block, int64_t ts);
int eng_get_stats(eng *db, tsdb_stats *st);
int eng_get_volume_stats(eng *db, tsdb_volume_stats *vs);

static inline int64_t eng_wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static inline int64_t eng_mono_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static inline int64_t eng_mono_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

/* Optional WAL fdatasync latency observer (defined in src/memtable.c, set via eng_set_wal_sync_observer). */
typedef void (*eng_wal_sync_fn)(int64_t ns);
extern _Atomic eng_wal_sync_fn eng_wal_sync_obs;
/* Optional process-wide engine disk I/O observer (defined in src/memtable.c, set via eng_set_io_observer). */
extern _Atomic eng_io_obs_fn eng_io_obs;
void eng_set_open_cvol_num_want(uint32_t vol);
int eng_foreach_part(eng *db, void (*fn)(void *ctx, const tsdb_part_info *info), void *ctx);
int eng_refresh(eng *db);
int eng_series_reload(eng *db); /* followers: SERIES appended since, when it grew */
/* retention.c */
static inline uint8_t cls_byte(eng *db, uint32_t s)
{
    cls_table *t = atomic_load_explicit(&db->cls_tab, memory_order_acquire);
    return t && s < t->cap ? atomic_load_explicit(&t->b[s], memory_order_relaxed) : 0;
}
/* The class of series s at ts and the time range [*lo, *hi) around ts where it holds. */
int cls_at(eng *db, uint32_t s, int64_t ts, int64_t *lo, int64_t *hi);
/* The class of every series of a batch when they share one with no switch (and none is fresh), else -1. */
int cls_uniform(eng *db, const uint32_t *ids, uint32_t cs, size_t n);
void cls_setup(eng *db, int classes);
int cls_open(eng *db, bool read_only);
int cls_cut_tail(eng *db); /* a writer's open, once its checks passed: cuts the torn tail cls_open found */
int cls_reload(eng *db);
void cls_close(eng *db);
/* Fresh series of a large insert get their class from its rows (once, from the beginning of time). */
int cls_classify_insert(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n);
/* The same for the fresh series of a memtable about to be flushed (caller holds flush_lock). */
int cls_classify_memtable(eng *db, const memtable *m);
/* A replicated leader decides the fresh series of its active memtable before mt_flush_ex seals it, so their CLASS
 * markers are in the segment their rows are in (a replica flushes a segment once a later one exists, and must know
 * the class first); at the flush itself a leader then decides class 0 only, as a replica does. flush_lock held. */
struct cls_dropped {
    struct cls_dropped *next;
    int64_t end;    /* the dropped partition's end */
    uint64_t need;  /* durable once dsync_done >= need */
    uint32_t n;     /* ids[0..n): the part's series, ascending; UINT32_MAX: every series */
    uint32_t ids[];
};

/* A dropped part p (db_retire_locked, db->lock held): its series keep the partition's end as a lower bound on a switch's T
 * until a directory fsync begun after the rename succeeded. */
void cls_dropped_note(struct eng *db, const struct part *p);
/* At most this many flushed memtables are kept in the wtail list; older ones fold into the bound for every
 * series (wtail_all_*). A test hook may lower it. */
#define CLS_WTAIL_CAP 64
extern _Atomic size_t cls_wtail_cap;
int cls_classify_active(eng *db);
/* eng_optimize of the partitions `keys` only, with no flush first (merge.c) */
int eng_optimize_keys(eng *db, const int64_t *keys, size_t nkeys);
/* After a flush (flush_lock held): a series of a long class that got much faster moves to a shorter one. */
int cls_flush_guard(eng *db, const memtable *m);
/* After an idle merge left one part in its partition: series whose rate left their class's band move. */
int cls_observe(eng *db, part *p);
/* A flushed memtable whose segment may still be replayed: its series' newest timestamps, built before the flush
 * takes its locks (NULL on ENOMEM), then added under db->lock (which also drops entries no longer replayable). */
struct cls_wtail *cls_wal_tail_new(const memtable *m, bool track_min_ts); /* unsorted (sorted lazily); built before any lock */
/* db->lock held: lists e (NULL: out of memory) and unlists what can no longer be replayed into *dead, which the caller
 * hands to cls_wal_tail_fold once it has let go of its locks */
void cls_wal_tail_locked(eng *db, struct cls_wtail *e, uint64_t seq, uint64_t fno_end, int64_t max_ts,
                         struct cls_wtail **dead);
void cls_wal_tail_fold(eng *db, struct cls_wtail *dead); /* flush_lock held, no other engine lock */
void cls_wtail_sort_listed(eng *db); /* flush_lock held, no other engine lock: sorts listed entries for O(log n) lookup */
int64_t cls_wal_newest_locked(eng *db, uint32_t s);      /* db->lock held: newest ts for s in wtail */
int64_t cls_test_wal_newest(eng *db, uint32_t s);      /* tests: the bound the WAL tail gives series s */
/* Placements (large inserts, replaces, flushes) hold the class/lossy history frozen from their first lookup until
 * their parts are listed; a switch waits a few ms for them, then tries later. Never nested, and never held while waiting for a flush or a
 * merge (a switch holds flush_lock and the merge thread switches). Returns true if cls_rw rdlock was taken. */
bool cls_freeze(eng *db);
void cls_thaw(eng *db, bool held);
/* At open: every part's rows lie in its partition's range, sorted, and in the class the history gives their
 * series there (TSDB_ERR_CORRUPT with a log line otherwise). */
int cls_check_parts(eng *db);
int eng_series_class(eng *db, uint32_t series, int *cls);
/* The switch generation, read (acquire) before series_check reads the class bytes: a large insert that finds it
 * changed once it holds cls_rw looks every class up again. */
uint64_t cls_gen_now(eng *db);
/* test hook: switch series to cls at the computed T, or at *at when that is later */
int eng_class_switch(eng *db, uint32_t series, int cls, const int64_t *at);
/* Replica only (replica.c): the leader's CLASS record (classes.c cls_apply). */
int cls_apply(eng *db, uint32_t series, int cls, int64_t at, uint64_t record_off);
int cls_purge(eng *db, uint32_t series, int cls, int64_t at, uint64_t record_off); /* before cls_apply, any lock free */
int tsdb_test_class_switch(struct tsdb *t, tsdb_sid series, int cls, const int64_t *at); /* through the volumes */
/* An id no volume can have by its bits: a zero volume field (an id cut to 32 bits) or bits 48-63 set. Queries answer
 * TSDB_ERR_INVALID for it, so a truncated id does not look like an empty range; a well formed id that is unknown
 * (a series a follower has not seen yet) answers no rows. */
static inline bool sid_malformed(tsdb_sid id) { return (id >> 48) != 0 || (id >> 32) == 0; }
/* test hook: fn(arg) runs in every large insert, replace and delete after its parts were written, before it commits */
void tsdb_test_precommit(struct tsdb *t, void (*fn)(void *), void *arg);
/* test: how often small writes waiting for a large write's publish woke up, over every open volume (lw_wakeups) */
uint64_t tsdb_test_fence_wakeups(struct tsdb *t);
/* test hook: fn(arg) runs inside every placement, before its sorted rows are grouped into parts */
void tsdb_test_midplace(struct tsdb *t, void (*fn)(void *), void *arg);
bool tsdb_test_latest_stats(struct tsdb *t, uint64_t out[6]);
void tsdb_test_latest_hook(struct tsdb *t, void (*fn)(void *, int), void *arg);
bool tsdb_test_latest_wr_held(struct tsdb *t); /* the table's lock is held for writing (tests) */
void tsdb_test_latest_window(int min); /* flushes with this many series or more use the 3.2 window (process-wide) */
void tsdb_test_latest_nowarm(int on); /* engines opened while on start no warmer (process-wide) */
/* tests: fn(arg, 0) runs in tsdb_volume_reopen before it halts the old engine, fn(arg, 1) once the new engine is
 * open and its threads run; a reference on a series' engine as a
 * name or type lookup holds it between its route and its use (tsdb_test_meta_use reads the type through it) */
void tsdb_test_reopen_hook(void (*fn)(void *, int phase), void *arg);
void *tsdb_test_meta_hold(struct tsdb *t, tsdb_sid id);
struct eng *tsdb_test_engine(struct tsdb *t, uint32_t vol); /* tests/test_keep.c: no reference taken */
int tsdb_test_meta_use(void *hold);
void tsdb_test_meta_release(void *hold);
int tsdb_test_deferred_retires(struct tsdb *t); /* retired engines a multi call's cut still keeps */
size_t tsdb_test_kept_names(struct tsdb *t); /* name strings of retired engines still kept (not adopted by a new one) */
/* test hook: the WAL tail kept for switches, and how far segments are unlinked (durably) */
void tsdb_test_wal_state(struct tsdb *t, size_t *nwtail, uint64_t *removed, uint64_t *removed_synced);
/* test hook: every granule of the first volume, with its partition's class (tests/test_classes.c) */
typedef struct tsdb_test_granule {
    uint32_t series, count;
    int64_t ts_min, ts_max;
    uint32_t grows;
} tsdb_test_granule;
void tsdb_test_granules(struct tsdb *t, void (*fn)(void *ctx, int cls, uint32_t i, const tsdb_test_granule *g),
                        void *ctx);

/* test hook (R7, tests/test_settle_oracle.c): flags (eng_test_mark_ec's EC_MARK_*) every listed part that pick names
 * (its volume, partition key, level and rows), in memory only; returns how many turned settled (not a part already
 * marked, nor one a merge holds) */
size_t tsdb_test_mark_ec(struct tsdb *t, unsigned flags,
                         bool (*pick)(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows),
                         void *ctx);
/* test hook (R7 stage 3, tests/test_settle_oracle.c): eng_settle of the parts pick names, key by key; *settled counts
 * the parts that turned .ec; 0 or the first result that is not 0 or TSDB_ERR_NOTFOUND */
int tsdb_test_settle(struct tsdb *t,
                     bool (*pick)(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows),
                     void *ctx, size_t *settled);
/* test hook (R10, tests/test_settle_oracle.c): eng_reencode on every partition with >= 2 parts including at least one
 * .ec part (with suffix_only, skips the oldest part when >= 3 parts so tombstones over older parts are exercised);
 * *reencoded counts partitions re-encoded; 0 or the first error other than NOTFOUND */
int tsdb_test_reencode(struct tsdb *t, bool suffix_only, size_t *reencoded);
/* test hook (tests/test_settle_oracle.c): the tier cache's granules read again as whole cells; drop empties it first */
uint64_t tsdb_test_ec_retries(struct tsdb *t, bool drop);

/* R13 (r13-fault): live update of a health monitor's probe stall threshold (down_ms) under leaf h->mu. */
void tsdb_health_set_down_ms(tsdb_health *h, int down_ms);
/* R13 (r13-dev): reset a domain unconditionally to UP with cleared failure/flap history after adopting a replacement disk. */
void tsdb_health_reset_up(tsdb_health *h, int dom);

int ret_open(eng *db, bool read_only);
int ret_reload(eng *db);
int ret_cut_tail(eng *db); /* a writer's open, once its checks passed: cuts the torn tail ret_open found */
void ret_close(eng *db);
#define RET_CLOCK_PAGE 4096
#define RET_CLOCK_FAILOVER_MARGIN_MS 2000 /* F4: leader clamps now to committed MK_NOW + this; promoted replica adds it */
#define CLK_F_LOG 1u   /* stored by a replica: log time (the leader's now), not this host's clock */
#define CLK_F_LEAD 2u  /* a writer's tick: a now it used plus RET_CLOCK_LEAD_MS (a reader takes the lead off) */
#define CLK_F_TEST 4u  /* stored under a test clock (tsdb_options.clock_ms): another time line than the wall clock's */
#define CLK_F_EXACT 8u /* slot also carries exact newest now + exact_hash (RO/follower takes max(exact, floor - lead)) */

int ret_clock_init(eng *db);  /* the floor of now at open: parts and CLOCK (made by a writer's first open) */
int ret_clock_tick(eng *db);  /* the flusher: CLOCK kept ahead of the clock (a failed store is logged, never fatal) */
extern int ret_clock_clamp_test;        /* test hook: clamp now to CLOCK under a clock_ms test clock too */
extern _Atomic int ret_clock_test_hold; /* test hook: the flusher's ticks store nothing while set */
extern _Atomic int ret_clock_test_fail; /* test hook: every CLOCK store fails with ENOSPC while set... */
extern _Atomic int ret_clock_test_failed; /* ...and counts here */
extern void (*eng_test_close_hook)(eng *db); /* test hook: called by eng_close after its graveyard purge */
int ret_clock_close(eng *db, int64_t log_now); /* a clean close: CLOCK holds exactly the newest now handed out */
int64_t eng_now_ms(eng *db);
int64_t eng_now_ms_for_marker(eng *db); /* leader MK_NOW payload: clamped to CLOCK, not to clk_now_bound */
void ret_clock_set_leader_bound(eng *db, bool on); /* F4: arm/clear clk_now_bound under lead_mu */
int ret_clock_encode_snapshot(eng *db, uint8_t buf[2 * RET_CLOCK_PAGE], bool *have_out);
int ret_clock_read_at(int dfd, int64_t *floor_out, uint64_t *flags_out, bool *found_out);
int ret_clock_write_at(int dfd, int64_t floor, uint64_t flags, bool sync);
int64_t eng_retention(eng *db, uint32_t series);
int64_t eng_retention_default(eng *db);
int64_t eng_cutoff(eng *db, uint32_t series); /* rows before it have expired; INT64_MIN when none */
int64_t eng_cutoff_at(eng *db, uint32_t series, int64_t now);
/* R8 (query.c): the rows of `series` in [start, end) of exactly parts[0 .. np), no clamp (src/ecdigest.c) */
int eng_query_raw_parts(eng *db, part **parts, size_t np, uint32_t series, int64_t start, int64_t end, slot_fn fn,
                        void *ctx);
int eng_query_raw_parts_nosum(eng *db, part **parts, size_t np, uint32_t series, int64_t start, int64_t end, slot_fn fn,
                              void *ctx);
int eng_set_retention(eng *db, uint32_t series, int64_t limit_ms);
int eng_set_retention_all(eng *db, int64_t limit_ms);
/* Replica only: the leader's RETENTION record for `series`, which has record_off in the leader's file (replica.c). */
int eng_retention_apply(eng *db, uint32_t series, int64_t limit_ms, uint64_t record_off);
/* delete.c */
int eng_delete_range(eng *db, uint32_t series, int64_t start, int64_t end);
int eng_replace_range(eng *db, int type, uint32_t series, int64_t start, int64_t end, const int64_t *ts,
                      const void *v, size_t n);
int eng_replace_range_ex(eng *db, int type, uint32_t series, int64_t start, int64_t end, const int64_t *ts,
                         const void *v, size_t n, uint32_t write_flags);
/* merge.c */
typedef struct sum_pol_snap {
    uint32_t sid;
    int64_t after;
    int64_t iv;
} sum_pol_snap;

typedef struct sum_sel_plan {
    int64_t now;
    uint32_t gen;
    sum_pol_snap *pols; /* sorted by sid, only series present in the selected partition */
    size_t npols;
} sum_sel_plan;

static inline void sum_sel_plan_free(sum_sel_plan *sp)
{
    free(sp->pols);
    sp->pols = NULL;
    sp->npols = 0;
}

/* drops partitions every series of which has expired (sets *dropped) and selects a part to rewrite
 * without its expired rows (returns 1, sel[0] marked merging and referenced); caller holds db->lock */
size_t ttl_select_locked(eng *db, part **sel, bool *dropped, bool *sync_wal, char drop_intent[64]);
size_t summary_select_locked(eng *db, part **sel, bool *sync_wal, sum_sel_plan *plan_out);
int merge_parts_summary(eng *db, part **src, size_t k, const sum_sel_plan *plan, part **out);
int merge_parts_summary_pending(eng *db, part **src, size_t k, const sum_sel_plan *plan, part **out);
int merge_parts_reencode_summary(struct eng *db, part **src, size_t k, const struct ecd_cut *cuts, size_t ncuts,
                                 bool keep_tombs, const sum_sel_plan *plan, part **out);
int sum_build_plan_for_parts(eng *db, part *const *pin, size_t np, int64_t now, sum_sel_plan *plan_out,
                             bool *any_elig_out);
int sum_build_plan_for_parts_locked(eng *db, part *const *pin, size_t np, int64_t now, sum_sel_plan *plan_out,
                                    bool *any_elig_out);
bool sum_plan_is_stale_pub(eng *db, const sum_sel_plan *plan);
bool sum_key_is_open_locked(eng *db, part *const *parts, size_t np, int64_t now, const sum_sel_plan *plan,
                            bool *sync_wal_out);
/* Leader-made summary rewrite for replicated volumes (non-EC and cluster EC young-only keys; D4). */
enum { SUM_LDR_PRE_MARKER = 1, SUM_LDR_POST_MARKER = 2, SUM_LDR_MID_INTENT = 3 };
extern void (*_Atomic sum_leader_test_hook)(struct eng *db, int step);
int eng_summary_rewrite_leader(eng *db, int64_t key);
bool merge_commit_locked_summary(eng *db, part **src, size_t k, part *out, int rc, const sum_sel_plan *plan,
                                 bool *stale_out);
/* R13 r13-fill: test mutant getters (always false when TSDB_TEST_HOOKS is off). */
bool eng_disk_fill_no_release(void);
#ifdef TSDB_TEST_HOOKS
/* heal harness (src/part.c): flip a byte in this process's view of a part's mapping only; TSDB_TEST_CRC32=1 */
int part_test_private_flip(part *p, size_t off);
int part_test_private_restore(part *p, int dirfd, size_t off); /* the page cache after a repair write */
bool part_test_crc32(void);
#endif
bool eng_disk_fill_merge_on(void);

#endif
