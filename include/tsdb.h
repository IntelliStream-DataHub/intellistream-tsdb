/* SPDX-License-Identifier: Apache-2.0 */
/*
 * tsdb - an embedded time series database in the spirit of ClickHouse MergeTree.
 *
 * Data model: named series of (DateTime64(3) timestamp, value) points.
 * Timestamps are milliseconds since the Unix epoch (int64). A series has one
 * value type, chosen when it is created: float32 (the default), float64,
 * int64, bool, or state (a string from a small set, stored as a code). Any
 * value may be null: unknown, skipped by aggregates.
 *
 * Storage: every insert writes an immutable, sorted "part" file. Parts are
 * grouped into time partitions and merged in the background, exactly like
 * MergeTree. Inside a part, rows are sorted by (series, ts) and cut into
 * granules of up to `granule_rows` rows. Timestamps use grid or delta
 * encoding, values use scaled decimal integers, XOR, bit deltas, byte-split,
 * ALP_rd, or merge-time dictionaries (TSDB_VALUES_AUTO), and each block is
 * compressed with ZSTD when that helps. Every granule carries min/max/sum/count,
 * so aggregates over fully covered granules never touch the compressed data.
 *
 * All functions are thread safe. Time ranges are half open: [start, end).
 */
#ifndef TSDB_H
#define TSDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The release version, also in the file VERSION; `make check-version` makes sure they agree. 0.x may still
 * change the on-disk format and the wire protocol; 1.0 freezes them (docs/compatibility.md). */
#define TSDB_VERSION_MAJOR 0
#define TSDB_VERSION_MINOR 14
#define TSDB_VERSION_PATCH 0
#define TSDB_VERSION "0.14.0"

/* The version of the library that is linked in, "MAJOR.MINOR.PATCH" (the macros above are the version the
 * header was written for). */
const char *tsdb_version(void);

typedef struct tsdb tsdb;

/* A series id: 64 bits, handed out by tsdb_series* and valid for the life of the database (ids are never reused;
 * another database, an import included, gives the same name another id). Its layout:
 *
 *   bits 0-31   the series' index in its volume (0 .. 2^31 - 2)
 *   bits 32-47  the volume's number plus one (1 .. 65535; the database directory is volume 0)
 *   bits 48-63  zero
 *
 * so every id lies in [2^32, 2^48) and 0 is never one (TSDB_SID_NONE). Ids are not dense: do not loop over
 * 0 .. tsdb_series_count() - 1; use tsdb_series_foreach, or TSDB_SID(v, 0 .. tsdb_volume_series_count(db, v) - 1).
 * An id the database never handed out (bits 48-63 set, a volume field of zero, as a 32-bit truncation has, or one
 * beyond the volumes, a local index beyond the volume's series) is unknown to every call and touches no series:
 * TSDB_ERR_NOTFOUND, or TSDB_ERR_INVALID where a call says so (writes). Queries answer no rows for an unknown id
 * that is well formed (a follower may not know the series yet) and TSDB_ERR_INVALID for one no volume can have
 * (bits 48-63 set or a zero volume field), so a truncated id never reads as an empty range. */
typedef uint64_t tsdb_sid;
#define TSDB_SID(volume, local) ((((tsdb_sid)(volume) + 1) << 32) | (uint32_t)(local))
#define TSDB_SID_VOLUME(id) ((uint32_t)((id) >> 32) - 1) /* of a valid id */
#define TSDB_SID_LOCAL(id) ((uint32_t)(id))
#define TSDB_SID_NONE ((tsdb_sid)0) /* never a series */

enum {
    TSDB_OK = 0,
    TSDB_ERR_IO = -1,
    TSDB_ERR_NOMEM = -2,
    TSDB_ERR_CORRUPT = -3,
    TSDB_ERR_INVALID = -4,
    TSDB_ERR_LOCKED = -5,
    TSDB_ERR_NOTFOUND = -6,
    TSDB_ERR_TOO_MANY_BUCKETS = -7,
    TSDB_ERR_STOPPED = -8, /* a query callback returned non-zero, or the db is closing */
    TSDB_ERR_READONLY = -9,
    /* -10 to -15 are the HA track's (docs/ha.md); their wire bodies are defined once in tsdb_protocol.h (version 13) */
    TSDB_ERR_MOVED = -10,       /* tsdbd: another node owns the volume; definitely not applied (body: tsdb_wire.h) */
    TSDB_ERR_UNAVAILABLE = -11, /* tsdbd: storage is unavailable, or a partition hit the part-count cap, or embedded
                                 * tsdb_stats_settle timeout / tsdb_volume_quiesce; definitely not applied (ha.md 15.4) */
    TSDB_ERR_PARTIAL = -12,     /* tsdbd: a frame spanning volumes was applied for some of them (per-row bits) */
    TSDB_ERR_DROPPED = -13,     /* tsdbd: below the volume's drop watermark; never applied, never resend (final) */
    TSDB_ERR_ABANDONED = -14,   /* a request that was parked on a stuck volume and discarded its work (ha.md 15.3) */
    TSDB_ERR_DENIED = -16, /* tsdbd: the user holds no right for this (or the series does not exist) */
    TSDB_ERR_AUTH = -17,   /* tsdbd: login failed or is required first */
    TSDB_ERR_FEED_GONE = -18,  /* the change feed no longer keeps what follows the position asked for */
    TSDB_ERR_FEED_RESET = -19, /* the position belongs to another history (feed enabled anew, a restore): start again */
    TSDB_ERR_SUMMARIZED = -20, /* below the series' summary horizon; never applied, never resend (final) */
};

/* The ends of the time axis, for query ranges. Ranges are half-open, [start, end), so no range reaches a row at
 * TSDB_TS_MAX: writes refuse one (TSDB_ERR_INVALID), and the last instant a row may have is TSDB_TS_MAX - 1. */
#define TSDB_TS_MIN INT64_MIN
#define TSDB_TS_MAX INT64_MAX

/* Value encodings. AUTO stores a granule as scaled decimal integers when that
 * is exactly lossless (typical for sensor readings); otherwise it keeps the
 * smallest of XOR, bit deltas, byte split and ALP_rd after ZSTD. Background
 * merges also try a dictionary of the granule's distinct values (readings
 * converted to other units), and re-encode what inserts wrote. GORILLA and
 * CHIMP force one XOR codec for every granule. All are lossless. */
enum { TSDB_VALUES_AUTO = 0, TSDB_VALUES_GORILLA = 1, TSDB_VALUES_CHIMP = 2 };

/* The most memtable rows of one volume before a flush (tsdb_options.buffer_rows): writes are held back at twice
 * that, which must stay well below one series' row cap (2^31 - 1) and bound the copy a growing series makes
 * under the volume's buffer lock */
#define TSDB_BUFFER_ROWS_MAX ((size_t)1 << 24)

typedef struct tsdb_options {
    int64_t partition_ms;    /* the base partition, fixed at creation; default 1 day. With partition_classes,
                              * a series slower than about one row per 1.3 s (at the defaults: under 8
                              * granules per day) gets partitions of 7, 28 or 364 base partitions, chosen
                              * from its rate (and at most an eighth of its retention) */
    uint32_t granule_rows;   /* fixed at creation; default 8192 */
    int zstd_level;          /* default 1; 0 disables zstd. Merges write at this level; see insert_zstd_level */
    int value_codec;         /* TSDB_VALUES_AUTO (default), _GORILLA or _CHIMP; tsdb_open refuses others */
    int fsync;               /* fsync parts, WAL and dictionaries before relying on them; default 1. With 0,
                              * a power loss (not a process crash) can leave files that fail their checks
                              * at the next open, which then needs an operator (docs/design.md) */
    int merge_threads;       /* background merge threads; default 2, 0 disables merges */
    int query_threads;       /* threads of the database's query scheduler, the calling threads included (it
                              * starts query_threads - 1 helpers, shared by every volume); default: every
                              * logical CPU, capped at 256 */
    size_t buffer_rows;      /* memtable rows before it is flushed into parts; default 1M, at most
                              * TSDB_BUFFER_ROWS_MAX (an open with more is TSDB_ERR_INVALID) */
    int flush_interval_ms;   /* memtable age before it is flushed into parts; default 5000 */
    int wal_sync_ms;         /* 0: every small write waits for fsync (group commit, default);
                              * N > 0: the WAL is fsync'd every N ms in the background;
                              * -1: no WAL, small writes live only in memory until flushed */
    size_t wal_max_batch_rows; /* tsdb_insert below this goes WAL + memtable, else straight to a part; default 65536 */
    uint64_t max_part_bytes; /* background merges never produce parts larger than this; default 4 GiB */
    int read_only;           /* open without writing, merging or locking exclusively */
    int follow;              /* read_only, and keep following a writer: new parts, merges and WAL rows */
    int refresh_ms;          /* how often a follower polls the writer's MANIFEST; default 100 */
    int merge_idle_s;        /* a partition that got no new part for this long is merged down to one part
                              * (up to max_part_bytes) in the background, and a part an insert wrote that is
                              * left with nothing to merge with is rewritten alone, once, at merge effort
                              * (whatever its size: this rewrite ignores max_part_bytes); default 300 (0 too),
                              * -1 never */
    int obsolete_part_lifetime_s; /* writer: parts replaced by merges are deleted this long after,
                                   * so readers on other hosts (NFS) can finish with them; default 480 */
    int verify_checksums;    /* queries check each granule's checksum before decoding it (TSDB_ERR_CORRUPT
                              * on a mismatch); default 0: storage with checksums of its own (ZFS, ECC
                              * memory) catches the damage already, and without it damaged values can be
                              * returned without an error. Merges check what they decode, so damage is
                              * never rewritten under a fresh checksum; structural checksums (part header,
                              * footer and index, WAL, MANIFEST, dictionaries) are always checked. */
    int retention_merge_s;   /* a part holding rows past their series' retention is rewritten without them
                              * once it is this old; default 3600 (0 too), -1 never (merges still drop them) */
    int64_t (*clock_ms)(void *arg); /* the wall clock retention reads, ms since the epoch; NULL: CLOCK_REALTIME.
                                     * For tests: it may step back and forth like a real clock */
    void *clock_arg;
    int create_volumes;      /* 1 (default): tsdb_series_at and tsdb_series_create add a volume for a path that
                              * is not one yet, with the checks of tsdb_volume_add. 0: such a path is
                              * TSDB_ERR_NOTFOUND, and volumes are added only by tsdb_volume_add(_dir). tsdbd and
                              * tsdb-cli set 0: a client must not choose where the server writes */
    int request_threads;     /* threads one query (or one tsdb_query_multi call) uses at most, its caller
                              * included; 0 (default): query_threads */
    int partition_classes;   /* fixed at creation; 1 (default): a partition length per series from its rate
                              * (see partition_ms), so slow series pay little per partition; 0: every series
                              * in base partitions. Off by itself when partition_ms is below 4 ms */
    int pin_index;          /* 1: each part's granule index and tombstones are copied into memory when the open
                              * checks them, and read from that copy: damage that reaches the file later (a
                              * misdirected write, a misread page) cannot change what queries see. Costs about 32
                              * to 51 bytes of RAM per granule, in every process that opens the part
                              * (tsdb_volume_stats.pinned_bytes). Default 0: read in place from the mapping (page
                              * cache); damage after the open gives wrong answers or TSDB_ERR_CORRUPT, never a
                              * read outside the part or a write outside a buffer. Independent of verify_checksums */
    int insert_zstd_level;   /* zstd level of the parts inserts and memtable flushes write; default 0: none, which
                              * makes them faster to write and larger until merged. Background merges re-encode
                              * every such part at zstd_level: with others, or alone once its partition is idle
                              * (merge_idle_s; with merge_idle_s = -1 or merge_threads = 0 a part no merge
                              * combines stays as inserted). -1: zstd_level, as merges (the earlier behaviour) */
    int stats;               /* statistics of what is stored (docs/design-stats.md). -1: off (no event ring, no sweeper
                              * thread: tsdb_get_volume_stats' column totals stay 0); 0 (default): lazy, the sweeper
                              * starts at the first tsdb_get_volume_stats or tsdb_stats_settle call; 1: it starts with
                              * the open and follows it (tsdbd's default). Query counters (tsdb_query_totals) count
                              * with 0 and 1, and not with -1. Per-series statistics (tsdb_series_stats) work with
                              * all three: they are computed when asked and keep nothing */
    int stats_sweep_mb_s;    /* the sweeper reads at most this many MB/s of granule indexes (a hard cap: more work
                              * makes the numbers older, never the sweeper dearer); 0: 256; negative: no cap */
    size_t latest_cache;     /* bytes of memory for the latest tables of the whole process (16 bytes a series, in
                              * pages of 131,072), shared by its volumes first come, first served; default RAM / 16;
                              * 0: no table, every tsdb_latest is answered from the parts and memtables (the same
                              * answers, 50 to 100 times slower per series). Followers and read-only opens keep none.
                              * A series beyond the budget is answered the same way (design-latest.md) */
    int stats_recompute_s;   /* the per-tenant numbers of a partition that a merge or a delete changed are counted
                              * again at most this often (seconds); 0: 30 (docs/design-stats.md, ST4) */
    int stats_resident_s;    /* the sampled page-cache residency of a part is taken again after this many seconds;
                              * 0: 600 */
    const char *const *tenants; /* tenant prefixes (a name's tenant is the longest prefix it starts with); the
                              * strings are copied at the open. NULL, 0: none, every series is in tenant "(none)" */
    size_t ntenants;
} tsdb_options;

void tsdb_options_init(tsdb_options *opts);
int tsdb_open(const char *dir, const tsdb_options *opts, tsdb **out);
int tsdb_close(tsdb *db);
const char *tsdb_strerror(int err);
/* Parts are read in place through mmap. A read error of the disk, or a part file truncated or failing under the
 * mapping (NFS), raises SIGBUS in the thread that reads it, which ends the process. Once this is called, a SIGBUS
 * inside a part's mapping during one of tsdb's guarded reads (granule decodes, index searches, merge and settle
 * copies, statistics) fails that call with TSDB_ERR_IO instead and marks the part damaged (out of merges and drops, one
 * line on stderr naming it); other parts and volumes go on. Every other SIGBUS goes to the handler that was there
 * before (chained, SA_SIGINFO or plain), or ends the process as by default. tsdb_open never installs it: a host that
 * handles SIGBUS itself (a JVM does) decides. Call it once, early; a handler installed later replaces it. tsdbd calls
 * it at start. 0; TSDB_ERR_INVALID when the handler did not take (AddressSanitizer keeps SIGBUS for itself unless
 * ASAN_OPTIONS has handle_sigbus=0; a ThreadSanitizer build never installs it), and also when it was installed and a
 * handler set later has replaced it (it is not taken back: that handler decides whether to chain to it);
 * TSDB_ERR_IO when sigaction failed. */
int tsdb_sigbus_guard_install(void);

/* ---- value types ---- */
typedef enum tsdb_type {
    TSDB_FLOAT32 = 0,
    TSDB_FLOAT64 = 1,
    TSDB_INT64 = 2,
    TSDB_BOOL = 3,
    TSDB_STATE = 4,   /* a code from tsdb_state(); the names live in a per-volume dictionary */
    TSDB_COUNTER = 5, /* persistent int64 delta counter; same-ms writes coalesce by summing */
} tsdb_type;

/* A column of values. `values` points at float, double, int64_t, uint8_t
 * (bool: 0 or 1) or uint32_t (state codes) according to `type`. `valid` is a
 * bitmap, bit i (LSB first) set when value i is known; NULL means all are
 * known. A null's value is ignored on input and unspecified on output.
 *
 * Reserved as the representation of null, so they read back as null: the
 * int64 value INT64_MIN, state code 0, and one NaN payload per float type
 * (TSDB_NULL_F32_BITS, TSDB_NULL_F64_BITS). Other NaNs are values: ignored
 * by min/max, they propagate into sum. */
typedef struct tsdb_values {
    tsdb_type type;
    const void *values;
    const uint8_t *valid;
} tsdb_values;

#define TSDB_NULL_F32_BITS 0x7fc01001u
#define TSDB_NULL_F64_BITS 0x7ff8000000001001ull

/* ---- series ----
 * A series is stored in one volume: the database directory itself, or the
 * directory given to tsdb_series_at when the series is created (for example
 * one per NFS mount, to spread writes over them). Series created with the
 * same path share that volume. The path only matters at creation: it must be
 * absolute, without control characters or "." and ".." components
 * (TSDB_ERR_INVALID), and name a volume (TSDB_ERR_NOTFOUND otherwise, unless
 * create_volumes adds it). A symlink to a volume names that volume. Names
 * are unique in the whole database: asking for an existing name with another
 * path returns the existing series, in the volume it was created in. */
int tsdb_series(tsdb *db, const char *name, tsdb_sid *id);        /* get or create in the database directory */
int tsdb_series_at(tsdb *db, const char *name, const char *path, tsdb_sid *id); /* get or create in volume `path` */
int tsdb_series_lookup(tsdb *db, const char *name, tsdb_sid *id); /* TSDB_ERR_NOTFOUND if missing */
/* Series creation flags (stored in SERIES metadata, immutable after creation).
 * By default (flags = 0), a series allows multiple rows at the same millisecond
 * timestamp, preserved in insertion order. Passing TSDB_SERIES_UNIQUE_TS opts
 * into unique timestamps per series (last-write-wins). Refused (TSDB_ERR_INVALID)
 * on TSDB_COUNTER series, which always coalesce same-ms deltas by summing. */
enum {
    TSDB_SERIES_UNIQUE_TS = 1u << 0,
};

/* Get or create a series of `type` in volume `path` (NULL: the database
 * directory) with `flags` (0 or TSDB_SERIES_UNIQUE_TS). An existing series
 * keeps its type and flags: asking for another type or flags is TSDB_ERR_INVALID.
 * tsdb_series and tsdb_series_at create float32 series with flags = 0;
 * tsdb_series_create creates a series of `type` with flags = 0. */
int tsdb_series_create(tsdb *db, const char *name, tsdb_type type, const char *path, tsdb_sid *id);
int tsdb_series_create_ex(tsdb *db, const char *name, tsdb_type type, const char *path, uint32_t flags, tsdb_sid *id);
int tsdb_series_type(tsdb *db, tsdb_sid id, tsdb_type *type);
int tsdb_series_flags(tsdb *db, tsdb_sid id, uint32_t *flags);

/* ---- opt-in error-bounded lossy compression ----
 * Every series created through tsdb_series / tsdb_series_at / tsdb_series_create /
 * tsdb_series_create_ex is lossless by default (TSDB_LOSSY_NONE). Lossy compression is
 * strictly opt-in per series via tsdb_series_create_lossy or tsdb_series_set_lossy.
 * Float32 and float64 series only; int64, bool, state and counter reject non-NONE modes
 * with TSDB_ERR_INVALID. Values are rounded/smoothed once on write before the WAL; queries
 * and merges never re-round. */
typedef enum tsdb_lossy_mode {
    TSDB_LOSSY_NONE = 0,     /* default: exact lossless storage */
    TSDB_LOSSY_STEP10 = 1,   /* step = 10^-exp (f32: -6..10, f64: -6..15); max error = step/2 */
    TSDB_LOSSY_STEP2 = 2,    /* step = 2^-exp  (f32: -10..24, f64: -10..30); max error = step/2 */
    TSDB_LOSSY_MANTISSA = 3, /* keep exp stored mantissa bits (f32: 1..22, f64: 1..51); rel error = 2^-(exp+1) */
    TSDB_LOSSY_BOUND = 4,    /* arbitrary error bound +-band > 0 (adaptive arb-q + int-PLA, BLK_QUANT_STEP) */
    TSDB_LOSSY_DEADBAND = 5, /* declared client-side deadband / store-on-change (band >= 0, max_gap_ms >= 0) */
    TSDB_LOSSY_SWINGDOOR = 6, /* declared client-side swinging door compression (band >= 0, max_gap_ms >= 0) */
} tsdb_lossy_mode;

typedef struct tsdb_lossy {
    tsdb_lossy_mode mode;
    int32_t exp;        /* STEP10 / STEP2 / MANTISSA exponent; 0 for NONE, BOUND, DEADBAND, SWINGDOOR */
    double band;        /* BOUND: e > 0; DEADBAND/SWINGDOOR: e >= 0 (0.0 = exact store-on-change); 0.0 otherwise */
    int64_t from_ts;    /* effective from this timestamp (inclusive); INT64_MIN = all timestamps / now */
    int64_t max_gap_ms; /* DEADBAND/SWINGDOOR: forced-write max gap >= 0 (0 = unbounded); must be 0 for NONE..BOUND */
} tsdb_lossy;

#define TSDB_LOSSY_HISTORY_MAX 64
#define TSDB_LOSSY_TS_NOW INT64_MIN /* for tsdb_series_set_lossy: effective from now (or past newest row if finer) */
#define TSDB_LOSSY_TS_ALL INT64_MIN /* for tsdb_series_create_lossy: effective for all timestamps */

enum {
    TSDB_LOSSY_F_ABS = 1u << 0,       /* range includes an absolute-error lossy mode (STEP10, STEP2, BOUND) */
    TSDB_LOSSY_F_REL = 1u << 1,       /* range includes a relative-error lossy mode (MANTISSA) */
    TSDB_LOSSY_F_DEADBAND = 1u << 2,  /* answer span includes a declared DEADBAND filter */
    TSDB_LOSSY_F_SWINGDOOR = 1u << 3, /* answer span includes a declared SWINGDOOR filter */
    TSDB_LOSSY_F_SUMMARY = 1u << 4,   /* answer read canonical or physical GT_SUMMARY data */
    TSDB_LOSSY_F_SUMMARY_APPROX = 1u << 5, /* TSDB_QOPT_APPROXIMATE counted a summary interval whole */
};

/* Summary policy bounds (docs/design-lossy.md §7.3). */
#define TSDB_SUMMARY_MIN_HORIZON_MS (3LL * 86400000LL) /* 3 days */
#define TSDB_SUMMARY_MIN_INTERVAL_MS 60000LL           /* 1 minute */
#define TSDB_SUMMARY_MAX_INTERVAL_MS 86400000LL        /* 1 day (UTC) */

/* Query option flags (tsdb_query_opts.flags / tsdb_twa_opts.flags). */
enum {
    TSDB_QOPT_APPROXIMATE = 1u << 0, /* allow finer/unaligned buckets over summarized ranges (whole interval) */
};

enum {
    TSDB_WRITE_EXACT = 1u << 0, /* bypass lossy rounding on write (for repair / exact import) */
};

#define TSDB_LOSSY_MULTI_MAX 65536u /* max series ids in one tsdb_series_set_lossy_multi call */

/* Get or create a series with an opt-in lossy setting. If `lossy` is NULL or has
 * mode == TSDB_LOSSY_NONE, creates a lossless series identical to tsdb_series_create_ex.
 * If the series already exists, returns its id when type, flags and lossy setting match,
 * or TSDB_ERR_INVALID otherwise. */
int tsdb_series_create_lossy(tsdb *db, const char *name, tsdb_type type, const char *path, uint32_t flags,
                             const tsdb_lossy *lossy, tsdb_sid *id);
/* Get or create a series with a full timestamp-ordered lossy history (1..TSDB_LOSSY_HISTORY_MAX entries,
 * strictly increasing from_ts). Used by import and replication to create a series with its full history
 * atomically in one step. If the series already exists, accepts idempotent retry only when type, flags,
 * and every history entry match; otherwise returns TSDB_ERR_INVALID. */
int tsdb_series_create_lossy_history(tsdb *db, const char *name, tsdb_type type, const char *path, uint32_t flags,
                                     const tsdb_lossy *hist, size_t n, tsdb_sid *id);
/* Change an existing float series' lossy setting from `lossy->from_ts` (TSDB_LOSSY_TS_NOW:
 * current time). When making a series finer (including back to TSDB_LOSSY_NONE), the effective
 * timestamp is moved past every row the series holds and never below now so no previously
 * rounded row is ever reported under a tighter bound. `*effective_from_ts` (optional) receives
 * the durable effective timestamp. */
int tsdb_series_set_lossy(tsdb *db, tsdb_sid id, const tsdb_lossy *lossy, int64_t *effective_from_ts);
/* Change the lossy setting of `n` (1..TSDB_LOSSY_MULTI_MAX) distinct float series in list order.
 * Rejects duplicate ids before recording anything. On partial progress across volumes/batches,
 * returns TSDB_ERR_PARTIAL with `*done` (optional) set to the count applied; `effective_from_ts`
 * (optional, length `n`) receives each applied series' durable effective timestamp. */
int tsdb_series_set_lossy_multi(tsdb *db, const tsdb_sid *ids, size_t n, const tsdb_lossy *lossy,
                                int64_t *effective_from_ts, size_t *done);
/* Current (newest) lossy setting of `id` (mode == TSDB_LOSSY_NONE for lossless series). */
int tsdb_series_lossy(tsdb *db, tsdb_sid id, tsdb_lossy *out);
/* Full timestamp-ordered lossy setting history of `id` (at most `cap` written; `*count` is total). */
int tsdb_series_lossy_history(tsdb *db, tsdb_sid id, tsdb_lossy *out, size_t cap, size_t *count);
/* Conservative upper error bound for `id` over [start, end) from its lossy history. */
int tsdb_series_lossy_bound(tsdb *db, tsdb_sid id, int64_t start, int64_t end, double *max_abs_error,
                            double *max_rel_error, uint32_t *flags);

/* Offline historical requantization (tsdb_requantize flags). */
enum {
    TSDB_REQUANT_DRY_RUN = 1u << 0, /* estimate bytes & check D19 >10% range guard without modifying LOSSY/data */
    TSDB_REQUANT_FORCE = 1u << 1,   /* allow step/bound > 10% of observed value range (D19) */
    TSDB_REQUANT_ALL = 1u << 2,     /* target all float series with active lossy setting (or all floats with spec) */
};

typedef struct tsdb_requant_stats {
    uint64_t series_considered; /* float series matching target selection */
    uint64_t series_rewritten;  /* series with at least one lossless row requantized (or planned on dry-run) */
    uint64_t series_skipped;    /* lossless (no spec), non-float, or already-lossy-from-all series skipped */
    uint64_t series_guard_fail; /* series refused by D19 (>10% observed value range without TSDB_REQUANT_FORCE) */
    uint64_t parts_rewritten;   /* on-disk non-EC parts rewritten (or planned on dry-run) */
    uint64_t ec_parts_skipped;  /* settled .ec / settling parts skipped cleanly without touching EC metadata */
    uint64_t rows_rewritten;    /* total rows processed into rewritten parts */
    uint64_t bytes_before;      /* bytes before requantize (granule bytes on dry-run; part bytes on apply) */
    uint64_t bytes_after;       /* bytes after requantize (estimated granule bytes on dry-run; part bytes on apply) */
} tsdb_requant_stats;

typedef struct tsdb_requant_series_report {
    const char *name;
    tsdb_type type;
    tsdb_lossy setting;
    uint64_t rows;
    uint64_t bytes_before;
    uint64_t bytes_after;
    double val_min;
    double val_max;
    double max_abs_error;
    double max_rel_error;
    double step_or_bound; /* step for STEP10/STEP2, band for BOUND, 0 for MANTISSA */
    double range_pct;     /* 100 * step_or_bound / (val_max - val_min), 0 if range == 0 or MANTISSA */
    int guard_exceeded;   /* non-zero if D19 >10% range guard triggered */
    int skipped;          /* non-zero if untouched (lossless, non-float, already-lossy, or no eligible rows) */
} tsdb_requant_series_report;

typedef void (*tsdb_requant_cb)(void *ctx, const tsdb_requant_series_report *rep);

/* Offline, crash-safe requantization of historical lossless rows in `dir`.
 * Opens `dir` with the exclusive writer lock (returns TSDB_ERR_LOCKED if a live writer owns it;
 * writer open replays any pending WAL segments into parts) and quiesces any tier settle workers.
 * Never touches lossless series (TSDB_LOSSY_NONE) unless `spec != NULL`.
 * Never re-quantizes rows already covered by a lossy history entry (only the lossless prefix
 * before the series' first lossy entry is quantized once, preventing double rounding and BOUND
 * drift). Refuses a conflicting `spec` on an already-lossy series even with TSDB_REQUANT_FORCE.
 * Enforces the D19 guard across all volumes before modifying any volume: refuses a step/bound
 * exceeding 10% of a series' observed value range with TSDB_ERR_INVALID unless TSDB_REQUANT_FORCE
 * is set. On TSDB_REQUANT_DRY_RUN, META, LOSSY, and series data are not modified.
 * On a real run that updates a series (both `spec != NULL` and active-setting `FROM_NOW` runs),
 * LOSSY history is durably updated from TSDB_LOSSY_TS_ALL before any part is rewritten so every
 * stored row remains accurately documented by LOSSY. Live read-only followers must be reopened
 * after an offline requantize because LOSSY may be atomically replaced at the same file size.
 * Specify either `series_name` OR TSDB_REQUANT_ALL (not both, not neither).
 * `cb` (optional) receives a per-series report; `out` (optional) receives totals. */
int tsdb_requantize(const char *dir, const char *series_name, const tsdb_lossy *spec, uint32_t flags,
                    tsdb_requant_cb cb, void *ctx, tsdb_requant_stats *out);

/* ---- rule-based lossy defaults (docs/design-lossy.md §5.4–§5.5, D16) ----
 * Rules match series names using tsdb selector kinds: all, prefix, name, glob.
 * When no rule matches, plain series creation remains 100% lossless (TSDB_LOSSY_NONE).
 * Explicit settings passed to tsdb_series_create_lossy* override matching rules.
 * Rules are stored durably in LOSSY (requires=lossy) and replicated via MK_LOSSY. */
enum {
    TSDB_LOSSY_SEL_ALL = 0,
    TSDB_LOSSY_SEL_PREFIX = 1,
    TSDB_LOSSY_SEL_NAME = 2,
    TSDB_LOSSY_SEL_GLOB = 3,
};

enum {
    TSDB_LOSSY_RULE_EXISTING = 1u << 0, /* apply to existing matching series as well as future ones */
};

#define TSDB_LOSSY_RULE_PAT_MAX 1024
#define TSDB_LOSSY_RULE_ALL_VOLUMES 0xffffu /* matches TSDB_VOL_ANY; 0 names the root volume */

typedef struct tsdb_lossy_rule {
    uint64_t id;                           /* monotonic per-volume rule id (>= 1) */
    uint32_t volume;                       /* volume index (0 = root) */
    uint32_t flags;                        /* 0 = future-only, TSDB_LOSSY_RULE_EXISTING = existing + future */
    uint32_t sel_kind;                     /* TSDB_LOSSY_SEL_ALL .. TSDB_LOSSY_SEL_GLOB */
    uint32_t first_id;                     /* first local series id created after the rule */
    tsdb_lossy cfg;                        /* lossy setting (mode, exp, band, from_ts) */
    char pattern[TSDB_LOSSY_RULE_PAT_MAX]; /* NUL-terminated selector pattern ("" for ALL) */
} tsdb_lossy_rule;

/* Add a lossy rule on `volume` (or TSDB_LOSSY_RULE_ALL_VOLUMES for every volume).
 * Volume 0 names the root volume on a single-server database (TSDB_ERR_NOTFOUND on a cluster).
 * `flags`: 0 (future-only) or TSDB_LOSSY_RULE_EXISTING (existing + future; enforces P3/P4:
 * skips incompatible series types and refuses finer changes or non-increasing from_ts).
 * When `volume` is a single volume and `rule_id` is non-NULL, stores the assigned rule id.
 * Across multiple volumes, returns 0 if all succeeded, first error if none did, or TSDB_ERR_PARTIAL. */
int tsdb_lossy_rule_add(tsdb *db, uint32_t volume, uint32_t sel_kind, const char *pattern,
                        const tsdb_lossy *cfg, uint32_t flags, uint64_t *rule_id);
/* Drop an active rule by `rule_id` on `volume` so future series no longer match it.
 * Existing series that already received the rule's entry keep their documented history. */
int tsdb_lossy_rule_drop(tsdb *db, uint32_t volume, uint64_t rule_id);
/* List active lossy rules on `volume` (or TSDB_LOSSY_RULE_ALL_VOLUMES for every volume).
 * Writes up to `cap` entries to `out` and sets `*count` to the total active rule count. */
int tsdb_lossy_rule_list(tsdb *db, uint32_t volume, tsdb_lossy_rule *out, size_t cap, size_t *count);

/* ---- age-based summary policies (docs/design-lossy.md §7.2-7.4, Phase D D2) ----
 * Every series defaults to disabled (summarize_after_ms == 0, interval_ms == 0: 100% lossless,
 * no downsampling). When enabled, rows older than the aligned horizon are viewed (and later
 * rewritten) as canonical GT_SUMMARY granules. Stored durably in LOSSY alongside quantization
 * and filter histories (orthogonal to them) and replicated via MK_LOSSY. */
typedef struct tsdb_summary_policy {
    int64_t summarize_after_ms; /* 0 = disabled; else >= TSDB_SUMMARY_MIN_HORIZON_MS and >= interval_ms */
    int64_t interval_ms;        /* 0 when disabled; else 1m..1d, divides 86400000 and volume partition_ms */
} tsdb_summary_policy;

typedef struct tsdb_summary_rule {
    uint64_t id;                           /* monotonic per-volume summary rule id (>= 1) */
    uint32_t volume;                       /* volume index (0 = root) */
    uint32_t flags;                        /* 0 = future-only, TSDB_LOSSY_RULE_EXISTING = existing + future */
    uint32_t sel_kind;                     /* TSDB_LOSSY_SEL_ALL .. TSDB_LOSSY_SEL_GLOB */
    uint32_t first_id;                     /* first local series id created after the rule */
    tsdb_summary_policy policy;            /* summary policy */
    char pattern[TSDB_LOSSY_RULE_PAT_MAX]; /* NUL-terminated selector pattern ("" for ALL) */
} tsdb_summary_rule;

/* Set or disable (summarize_after_ms == 0 && interval_ms == 0) the summary policy of `id`.
 * Supported types: float32, float64, int64, counter. Refuses bool/state and changing a non-zero
 * interval_ms to a different non-zero interval_ms (TSDB_ERR_INVALID). */
int tsdb_series_set_summary(tsdb *db, tsdb_sid id, const tsdb_summary_policy *policy);
/* Read the active summary policy of `id` (both fields 0 when disabled). */
int tsdb_series_summary(tsdb *db, tsdb_sid id, tsdb_summary_policy *out);
/* Add a summary rule on `volume` (or TSDB_LOSSY_RULE_ALL_VOLUMES for every volume). */
int tsdb_summary_rule_add(tsdb *db, uint32_t volume, uint32_t sel_kind, const char *pattern,
                          const tsdb_summary_policy *policy, uint32_t flags, uint64_t *rule_id);
/* Drop an active summary rule by `rule_id` on `volume`. */
int tsdb_summary_rule_drop(tsdb *db, uint32_t volume, uint64_t rule_id);
/* List active summary rules on `volume` (or TSDB_LOSSY_RULE_ALL_VOLUMES for every volume). */
int tsdb_summary_rule_list(tsdb *db, uint32_t volume, tsdb_summary_rule *out, size_t cap, size_t *count);

/* Fast persistent counter helpers (for TSDB_COUNTER series; TSDB_ERR_INVALID for other types).
 * Same-millisecond increments coalesce by summing deltas (clamped to [INT64_MIN + 1, INT64_MAX]).
 * tsdb_counter_total returns the exact clamped sum of deltas in [start, end) (0 if empty). */
int tsdb_counter_add(tsdb *db, tsdb_sid series, int64_t ts, int64_t delta);
int tsdb_counter_add_batch(tsdb *db, tsdb_sid series, const int64_t *ts, const int64_t *deltas, size_t n);
int tsdb_counter_total(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t *total);
uint64_t tsdb_series_count(tsdb *db); /* in every volume */
/* The series of volume `volume` (0 for a number beyond the volumes): their ids are TSDB_SID(volume, 0 .. n - 1). */
uint32_t tsdb_volume_series_count(tsdb *db, uint32_t volume);
/* Calls fn once for every series (those of one volume in creation order; no order across volumes is promised);
 * stops at the first non-zero return of fn and returns it, 0 when every call returned 0. */
int tsdb_series_foreach(tsdb *db, int (*fn)(void *ctx, tsdb_sid id), void *ctx);
const char *tsdb_series_name(tsdb *db, tsdb_sid id); /* valid until tsdb_close */
const char *tsdb_series_path(tsdb *db, tsdb_sid id); /* its volume's directory */
uint32_t tsdb_volume_count(tsdb *db);                /* 1 + the extra volumes */
const char *tsdb_volume_path(tsdb *db, uint32_t index);
/* Adds volume `path` (made if missing, one level; its parent must exist) and
 * returns its number; a path that is a volume already returns its number.
 * TSDB_ERR_INVALID for a path that is not absolute, holds a control character
 * or a "." or ".." component, lies inside the database directory or another
 * volume or contains one, or is a directory of another database (its root or
 * a volume) or holds tsdb files. tsdb_volume_add_dir does the same without
 * opening the database, also while another process (tsdbd) has it open: that
 * writer opens the volume when a request first names it. */
int tsdb_volume_add(tsdb *db, const char *path, uint32_t *index);
int tsdb_volume_add_dir(const char *dir, const char *path, uint32_t *index);

/* ---- local settled tier (docs/design-cluster-data.md §15.7, E55) ----
 * A single-server database may settle older partitions onto local erasure-coded chunk stores
 * recorded in TIERS beside VOLUMES. Stores are added explicitly by tsdb_tier_add (or
 * tsdb_tier_add_dir while tsdbd runs); each store's META binds it to this database's db_id
 * (written into the root META by the first tier add). */
enum {
    TSDB_TIER_CLASS_UNKNOWN = 0,
    TSDB_TIER_CLASS_NVME = 1,
    TSDB_TIER_CLASS_SSD = 2,
    TSDB_TIER_CLASS_HDD = 3,
};

enum {
    TSDB_TIER_SINGLE_COPY = 1u << 0,      /* redundant underneath (RAID, ZFS, NFS/ZFS); permits m = 0 */
    TSDB_TIER_ALLOW_SHARED_DEV = 1u << 1, /* allow sharing st_dev with /, root, volumes or stores (tests) */
};

/* Adds a tier chunk store at `path` (created one level if absent), with stated device class
 * `tier_class` (NULL, "", "unknown", "nvme", "ssd", or "hdd") and `flags` (0 or TSDB_TIER_*).
 * Refused without TSDB_EC, on a read-only or cluster handle, for an invalid or nested path,
 * a non-empty directory or a store belonging to another database, or a path on the same device
 * (st_dev) as /, the root, any volume or another store unless TSDB_TIER_ALLOW_SHARED_DEV is set.
 * tsdb_tier_add_dir does the same without opening the database, also beside a running writer. */
int tsdb_tier_add(tsdb *db, const char *path, const char *tier_class, uint32_t flags);
int tsdb_tier_add_dir(const char *dir, const char *path, const char *tier_class, uint32_t flags);

enum {
    TSDB_TIER_SET_REDUNDANCY = 1u << 0,
    TSDB_TIER_SET_AFTER = 1u << 1,
    TSDB_TIER_SET_HIGH_PCT = 1u << 2,
    TSDB_TIER_SET_YOUNG_HIGH_PCT = 1u << 3,
    TSDB_TIER_SET_REBUILD_MB_S = 1u << 4,
    TSDB_TIER_SET_SCRUB_MB_S = 1u << 5,
    TSDB_TIER_SET_SCRUB_DAYS = 1u << 6,
};

typedef struct tsdb_tier_settings {
    uint32_t volume;         /* UINT32_MAX: database-wide default; else volume index */
    uint32_t set_mask;       /* TSDB_TIER_SET_* bits selecting which fields to apply */
    uint16_t k, m;           /* redundancy k+m (TSDB_TIER_SET_REDUNDANCY) */
    uint64_t tier_after_s;   /* settle grace in seconds (TSDB_TIER_SET_AFTER) */
    uint32_t tier_high_pct;  /* fast-disk fill mark to start settling (TSDB_TIER_SET_HIGH_PCT) */
    uint32_t young_high_pct; /* fast-disk fill mark to refuse inserts (TSDB_TIER_SET_YOUNG_HIGH_PCT) */
    uint32_t rebuild_mb_s;   /* rebuild pace cap in MB/s (TSDB_TIER_SET_REBUILD_MB_S) */
    uint32_t scrub_mb_s;     /* scrub pace cap in MB/s (TSDB_TIER_SET_SCRUB_MB_S) */
    uint32_t scrub_days;     /* scrub interval in days (TSDB_TIER_SET_SCRUB_DAYS) */
} tsdb_tier_settings;

typedef struct tsdb_tier_store_info {
    uint8_t id[16];
    uint8_t cls;         /* TSDB_TIER_CLASS_* */
    uint8_t single_copy;
    uint8_t state;       /* 0 active, 1 lost, 2 replaced, 3 shrinking, 4 removed */
    char path[4096];
    uint64_t bytes;
    uint64_t damaged_cells;
} tsdb_tier_store_info;

typedef struct tsdb_tier_info {
    size_t nstores;
    tsdb_tier_store_info *stores; /* freed with tsdb_tier_info_free */
    uint16_t k, m;
    int32_t margin;
    uint64_t settles_waiting;
    int64_t days_to_full; /* -1 if unknown */
} tsdb_tier_info;

/* Local tier control (R15): tsdb_tier_set persists global or per-volume settings to TIERS and wakes a live tier;
 * tsdb_tier_lost (--replace when replace_path != NULL, --shrink when NULL), tsdb_tier_salvage, and tsdb_tier_status
 * inspect and manage the local settled tier. */
int tsdb_tier_set(tsdb *db, const tsdb_tier_settings *settings);
int tsdb_tier_lost(tsdb *db, const char *store, const char *replace_path, uint32_t flags);
int tsdb_tier_salvage(tsdb *db, int64_t partition, int all_partitions, int force);
int tsdb_tier_status(tsdb *db, tsdb_tier_info *out);
void tsdb_tier_info_free(tsdb_tier_info *info);

/* Per-process memory budget (bytes) for the local settled tier's decoded granule cache (R15 D16;
 * 0 restores the default of 10% of RAM). Set before tsdb_open. */
void tsdb_tier_set_cache_bytes(size_t bytes);

/* ---- the change feed's disk side (docs/design-cdc.md 2.13) ----
 * Off by default, a persistent property of the database: with it on, the WAL segments a flush, an open or a close
 * no longer needs are kept (fwal_<seq>.log) for 24 hours and 64 GiB per volume (the defaults), and `feed` is in
 * every volume's META requires=, so a release without the feed refuses to open it. Zero fields are the defaults.
 * Enable and disable work on the open writer (the CLI opens one: it fails with TSDB_ERR_LOCKED beside tsdbd), take
 * the VOLUMES lock for the whole call and go root first; a crash in between is finished by the next open (a
 * volume follows the root). Refused (TSDB_ERR_INVALID) with wal_sync_ms = -1 and on a read-only handle.
 * tsdb_feed_new_id gives every volume a new feed_id and raises its numbers by 2^40: run it after a restore. */
typedef struct tsdb_feed_options {
    uint32_t retention_s;   /* 0: 86400 */
    uint64_t max_bytes;     /* per volume, 0: 64 GiB */
    uint32_t min_free_pct;  /* below it the oldest segments go whatever their age, 0: 10 */
} tsdb_feed_options;
typedef struct tsdb_feed_info {
    int on;                 /* this volume has the feed on */
    uint64_t feed_id;
    uint32_t retention_s;
    uint32_t min_free_pct;
    uint64_t max_bytes;
    uint64_t floor_event;   /* every event up to it has been removed */
    uint64_t retained_segments;
    uint64_t retained_bytes; /* of those segments, and (a writer's handle) of the parts that only the feed still keeps */
    uint64_t last_event;    /* the newest event on disk (0.14) */
} tsdb_feed_info;
int tsdb_feed_enable(tsdb *t, const tsdb_feed_options *opts);
int tsdb_feed_disable(tsdb *t);
int tsdb_feed_new_id(tsdb *t);
int tsdb_feed_info_get(tsdb *t, uint32_t volume, tsdb_feed_info *out);

/* ---- reading the change feed ----
 * Every write of the database in the order that decides last-write-wins, per volume. Applied in order, each once, they
 * make a copy that holds what tsdb holds. How rows are applied depends on the series (series_flags, value_type):
 *  - TSDB_SERIES_UNIQUE_TS: upsert by (series, ts). Applying an event twice changes nothing.
 *  - without it (the default of tsdb_series_create): a time may hold several rows, so rows are added, never replaced;
 *  - TSDB_COUNTER: rows are deltas, and those of one time add up.
 * A delete removes its range. The last two kinds must not get an event twice: store the position in the same transaction as
 * the event's effect, and leave out what is at or below the stored position of its volume.
 * An event is returned only once a crash can no longer take the write back. Delivery is at least once: a reader that
 * starts again from a stored position gets everything after it, with the same numbers.
 *
 * Not events: rows that expire by retention (apply the limit: RETENTION events, tsdb_get_retention), summaries of old data
 * and requantizing, merges, flushes, the creation of a series without rows, and a delete that found no rows.
 *
 * tsdb_feed_open checks nothing but its arguments; a position that cannot be served ends its volume at the next
 * tsdb_feed_next (TSDB_FEED_END). A handle is used by one thread at a time and closed before the database. It works on the
 * database's writer and on read-only / following handles (bounded by the writer's FEEDPOS); cluster volumes end with
 * TSDB_ERR_INVALID until cluster feed support is enabled. It reads every record of its volumes, whatever it selects. */
typedef struct tsdb_feed tsdb_feed;

/* A position: every event of `volume` up to `event` is behind it. Store all 24 bytes. */
typedef struct tsdb_feed_cursor {
    uint64_t feed_id; /* the history; another one is TSDB_ERR_FEED_RESET */
    uint64_t event;
    uint32_t check;   /* of the record that holds `event`: catches numbers that another history used again; 0: none */
    uint32_t volume;
} tsdb_feed_cursor;

enum { TSDB_FEED_SEL_ALL = 0, TSDB_FEED_SEL_PREFIX = 1, TSDB_FEED_SEL_NAME = 2, TSDB_FEED_SEL_GLOB = 3 };
typedef struct tsdb_feed_selector {
    uint32_t kind; /* TSDB_FEED_SEL_* */
    const char *pattern;
} tsdb_feed_selector;

/* Where a volume without a cursor starts. No cursors at all: at now, which is what queries made after tsdb_feed_open
 * already show. With cursors of other volumes: the reader that stored them did not know this one (it was added while the
 * reader was away, or no position of it was stored), so it starts at its oldest event and nothing of it is left out in
 * silence: when events of it are gone already it ends with TSDB_ERR_FEED_GONE. (One that holds none of the `ids` asked
 * for, without selectors, starts at now.) TSDB_FEED_FROM_OLDEST: every such volume at the oldest event still kept. */
/* Flags for tsdb_feed_opts.flags. TSDB_FEED_FROM_OLDEST: start volumes without a cursor at the oldest event still kept.
 * TSDB_FEED_REPLICA_OK: on a replicated cluster, allow streaming from an ISR replica (not only the volume's leader). */
enum { TSDB_FEED_FROM_OLDEST = 1, TSDB_FEED_REPLICA_OK = 2 };

typedef struct tsdb_feed_opts {
    const tsdb_sid *ids;                 /* the series wanted: any of these ids, */
    size_t nids;
    const tsdb_feed_selector *selectors; /* or a name that one of these matches; with neither, every series */
    size_t nselectors;
    const uint32_t *volumes;             /* NULL: every volume, also those added later (from their oldest event) */
    size_t nvolumes;
    const tsdb_feed_cursor *cursors;     /* where to go on; of a volume that is not read: TSDB_ERR_INVALID */
    size_t ncursors;
    uint32_t flags;
    /* NULL, or asked for every record of a selected series: 0 leaves it out. Called from tsdb_feed_next. */
    int (*accept)(void *ctx, tsdb_sid id, const char *name);
    void *accept_ctx;
} tsdb_feed_opts;

enum {
    TSDB_FEED_ROWS = 1,      /* n rows of one series, as written: a time may repeat inside it (series_flags: what it means) */
    TSDB_FEED_DELETE = 2,    /* [start, end) of the series was deleted (origin REPLACE: its new rows follow) */
    TSDB_FEED_RETENTION = 3, /* tsdb_set_retention; series TSDB_SID_NONE: the volume's default limit */
    TSDB_FEED_DROP = 4,      /* tsdb_drop_before(end): partitions wholly before `end` are gone, of every series. A partition
                              * is 1, 7, 28 or 364 days long, by the series, so rows before `end` may still be there */
    TSDB_FEED_END = 5,       /* this volume's feed ended with `status`; the others go on. It brings no position to store:
                              * its feed_id is 0 when the volume could not be reached, which tsdb_feed_open refuses */
    TSDB_FEED_POS = 8,       /* from tsdbd only (tsdbc_feed): every event of `volume` up to `event` that the selection takes
                              * has been delivered: {feed_id, event, check, volume} is a cursor to go on from */
};
enum { TSDB_FEED_ORIGIN_WAL = 0, TSDB_FEED_ORIGIN_BULK = 1, TSDB_FEED_ORIGIN_REPLACE = 2, TSDB_FEED_ORIGIN_DELETE = 3 };

typedef struct tsdb_feed_event {
    int32_t kind;       /* TSDB_FEED_ROWS .. */
    int32_t origin;     /* ROWS, DELETE: TSDB_FEED_ORIGIN_* */
    int32_t status;     /* END: TSDB_ERR_FEED_GONE, _FEED_RESET, _INVALID (no feed), _UNAVAILABLE, _IO, _CORRUPT ... */
    int32_t value_type; /* ROWS: the series' type */
    uint32_t volume;
    uint32_t check;     /* the cursor of this event: {feed_id, event, check, volume} */
    uint64_t feed_id;
    uint64_t event;     /* rises within a volume; numbers are left out */
    uint64_t group_last; /* the last event of the same large insert or replace (== event: complete); events left out by the
                            selection count, so compare a position with it, not an event. END and POS too: above event when
                            they come in the middle of a write */
    int64_t commit_ms;  /* the server's clock when it was logged */
    tsdb_sid series;
    const char *name;   /* of the series; NULL for TSDB_SID_NONE and DROP */
    size_t n;           /* ROWS, up to 8192 */
    const int64_t *ts;
    tsdb_values values; /* ROWS */
    int64_t start, end; /* DELETE; DROP: end */
    int64_t limit_ms;   /* RETENTION, 0: none */
    uint32_t series_flags; /* of the series, as tsdb_series_flags: without TSDB_SERIES_UNIQUE_TS a time may hold several rows */
    uint32_t reserved;     /* 0, or TSDB_FEED_EV_* flags (END: SLOT_INVALID / SLOT_MISSING; POS: SLOT_RESYNCING) */
} tsdb_feed_event;

/* Event flags carried in tsdb_feed_event.reserved (protocol >= 19 / F4 slots). */
enum {
    TSDB_FEED_END_SLOT_INVALID = 1, /* END FEED_GONE: the slot was invalidated by age, bytes or free-space cap */
    TSDB_FEED_END_SLOT_MISSING = 2, /* END FEED_GONE: a ready slot has no entry in this volume */
    TSDB_FEED_EV_SLOT_RESYNCING = 4, /* POS/first event: the slot is in resyncing state (redo snapshot + RESYNCED) */
};

/* Durable change-feed slots (F4, docs/design-cdc.md §2.7). */
#define TSDB_FEED_SLOT_NAME_MAX 128u
#define TSDB_FEED_SLOT_DEF_AGE_S (7LL * 86400LL)
#define TSDB_FEED_SLOT_DEF_BYTES (256ULL << 30)
enum {
    TSDB_FEED_SLOT_RESET = 1,       /* tsdb_feed_slot_create: reset existing slot to heads in RESYNCING state */
    TSDB_FEED_SLOT_ALL_VOLUMES = 2, /* cover every volume, including volumes added later */
    TSDB_FEED_SLOT_FROM_OLDEST = 4, /* start a new slot at each volume's oldest retained event instead of head */
};
enum {
    TSDB_FEED_SLOT_RESYNCED = 1,    /* tsdb_feed_slot_advance: snapshot safe, turn RESYNCING -> ACTIVE */
};
enum {
    TSDB_FEED_SLOT_ACTIVE = 0,
    TSDB_FEED_SLOT_RESYNCING = 1,
    TSDB_FEED_SLOT_INVALID = 2,
    TSDB_FEED_SLOT_CREATING = 3,
};
enum {
    TSDB_FEED_SLOT_INV_NONE = 0,
    TSDB_FEED_SLOT_INV_AGE = 1,
    TSDB_FEED_SLOT_INV_BYTES = 2,
    TSDB_FEED_SLOT_INV_FREE = 3,
};

typedef struct tsdb_feed_slot_spec {
    const char *name;        /* 1..128 bytes ([A-Za-z0-9._:@/-]), unique in the database */
    const char *owner;       /* optional owner username (<= 128 bytes; NULL or "" for none) */
    const uint32_t *volumes; /* covered volume numbers when !(flags & TSDB_FEED_SLOT_ALL_VOLUMES); NULL with nvolumes==0 -> all */
    size_t nvolumes;
    int64_t max_age_s;       /* 0: default 7 days */
    uint64_t max_bytes;      /* 0: default 256 GiB per volume */
} tsdb_feed_slot_spec;

typedef struct tsdb_feed_slot_vol_info {
    uint32_t volume;
    uint32_t state;      /* TSDB_FEED_SLOT_* */
    uint32_t inv_reason; /* TSDB_FEED_SLOT_INV_* */
    uint32_t check;
    uint64_t feed_id;
    uint64_t event;
    uint64_t lag_events;
    uint64_t lag_ms;
    uint64_t held_bytes;
} tsdb_feed_slot_vol_info;

typedef struct tsdb_feed_slot_info {
    char name[TSDB_FEED_SLOT_NAME_MAX + 1];
    char owner[TSDB_FEED_SLOT_NAME_MAX + 1];
    uint64_t slot_id;
    uint32_t state;      /* TSDB_FEED_SLOT_* */
    uint32_t flags;      /* TSDB_FEED_SLOT_ALL_VOLUMES */
    uint32_t inv_reason; /* TSDB_FEED_SLOT_INV_* */
    uint32_t reserved;
    int64_t max_age_s;
    uint64_t max_bytes;
    tsdb_feed_slot_vol_info *vols;
    size_t nvols;
} tsdb_feed_slot_info;

int tsdb_feed_open(tsdb *db, const tsdb_feed_opts *opts, tsdb_feed **out);
/* Like tsdb_feed_open, resuming covered volumes from durable slot `slot` (explicit cursors in opts override).
 * Passing slot == NULL is identical to tsdb_feed_open. Works on writers and read-only / following handles. */
int tsdb_feed_open_slot(tsdb *db, const char *slot, const tsdb_feed_opts *opts, tsdb_feed **out);
/* Creates (or with TSDB_FEED_SLOT_RESET, resets to heads in RESYNCING state) a durable slot. Writes up to `cap`
 * initial volume cursors into `start` (may be NULL if cap == 0) and sets `*nout` to the total volume count. */
int tsdb_feed_slot_create(tsdb *db, const tsdb_feed_slot_spec *spec, uint32_t flags, tsdb_feed_cursor *start,
                          size_t cap, size_t *nout);
/* Advances durable slot `name` on the volumes listed in `cursors[0..n)`. Refused with TSDB_ERR_READONLY on
 * read-only / following handles. Cursors at or below the slot's current position are idempotent no-ops. */
int tsdb_feed_slot_advance(tsdb *db, const char *name, const tsdb_feed_cursor *cursors, size_t n, uint32_t flags);
/* Drops durable slot `name` across all covered volumes and the root registry. */
int tsdb_feed_slot_drop(tsdb *db, const char *name);
/* Lists all durable slots and their per-volume positions and lag/held metrics. Free with tsdb_feed_slot_list_free. */
int tsdb_feed_slot_list(tsdb *db, tsdb_feed_slot_info **out, size_t *nout);
void tsdb_feed_slot_list_free(tsdb_feed_slot_info *list, size_t n);
/* The next event: 0 with *ev, whose pointers hold until the next call; TSDB_ERR_STOPPED when none came within timeout_ms
 * (0: look and return, -1: wait for ever); after the last volume's END, that END's status again. */
int tsdb_feed_next(tsdb_feed *f, int timeout_ms, tsdb_feed_event *ev);
/* The positions behind everything tsdb_feed_next has returned (the last event included), one per volume that has not
 * ended, from tsdb_feed_open on: at most cap of them into cur, their number returned. They also move past events the
 * selection left out. Store those of all volumes, also of the quiet ones: a reader that stored none of a volume is told
 * FEED_GONE for it once its oldest events are gone. */
size_t tsdb_feed_position(tsdb_feed *f, tsdb_feed_cursor *cur, size_t cap);
/* Per-volume durable slot flags (0 or TSDB_FEED_EV_SLOT_RESYNCING) for synthesizing POS events. */
uint32_t tsdb_feed_volume_flags(const tsdb_feed *f, uint32_t volume);
void tsdb_feed_close(tsdb_feed *f);

/* ---- writing ----
 * (series, ts) is a unique key, as in ReplacingMergeTree read with FINAL:
 * writing an existing (series, ts) replaces its value, the last write wins
 * (within one batch, the later row), and queries never return duplicates.
 *
 * tsdb_insert returns once the rows are durable (per fsync / wal_sync_ms)
 * and visible. Large batches are written as one part per partition; small
 * ones go through the WAL into the memtable. Rows may be in any order;
 * sorted input (by series, then time) skips the sort. A row at TSDB_TS_MAX
 * fails the whole call with TSDB_ERR_INVALID (and so does tsdb_append, and
 * a replace): no query range could reach it.
 */
int tsdb_insert(tsdb *db, const tsdb_sid *series, const int64_t *ts, const float *values, size_t n);
int tsdb_insert_series(tsdb *db, tsdb_sid series, const int64_t *ts, const float *values, size_t n);

/* The same for any value type, and with nulls. Every series of one call
 * must have the column's type (TSDB_ERR_INVALID otherwise); the float32
 * calls above are these with a float32 column and no nulls. */
int tsdb_insert_values(tsdb *db, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n);
int tsdb_insert_series_values(tsdb *db, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n);
/* Write variants accepting write_flags (0 or TSDB_WRITE_EXACT to bypass lossy rounding). */
int tsdb_insert_values_ex(tsdb *db, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n,
                          uint32_t write_flags);
int tsdb_insert_series_values_ex(tsdb *db, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n,
                                 uint32_t write_flags);

/* ---- deleting ----
 * tsdb_delete_range deletes every value of one series with start <= ts < end.
 * A delete is a write like any other: an insert of the same (series, ts)
 * acknowledged after the delete returned is visible, one acknowledged before
 * it started is gone. It returns once the delete is durable (fsync'd) and
 * visible; it is all or nothing across a crash. A delete costs about what a
 * large insert costs: it flushes the memtable (of all series) and writes and
 * syncs a small part per partition that holds values of the series in the
 * range, without holding up other writers meanwhile; merges absorb those
 * parts and remove the deleted rows for good later. Frequent small deletes
 * thus mean frequent small flushes. start >= end deletes nothing.
 *
 * tsdb_replace_range deletes [start, end) of the series and inserts the n
 * given rows in its place, atomically: a reader, and a crash, sees either the
 * old values or the new ones, never a mix. Every ts must lie in [start, end)
 * (TSDB_ERR_INVALID otherwise); values as in tsdb_insert_series_values. n = 0
 * is a delete. */
int tsdb_delete_range(tsdb *db, tsdb_sid series, int64_t start, int64_t end);
int tsdb_replace_range(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                       const tsdb_values *values, size_t n);
int tsdb_replace_range_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                          const tsdb_values *values, size_t n, uint32_t write_flags);

/* ---- retention ----
 * A series' values older than now - limit_ms disappear; 0 (the default)
 * keeps them. "now" is the wall clock (tsdb_options.clock_ms), but it never
 * goes back, also across restarts (the file CLOCK; after a crash "now" may be
 * up to 10 s ahead of the clock): after the clock is stepped back, nothing
 * expired comes back; a
 * clock stepped forward expires values early, and for good once merges have
 * removed them. Queries stop returning expired values at once; merges remove
 * them in the background, whole partitions go when every series in them has
 * expired. Raising a limit brings back only values merges have not removed yet.
 * The limit is durable when tsdb_set_retention returns.
 * tsdb_set_retention_all sets a persistent default retention for all existing
 * and future series in existing volumes (clearing prior per-series overrides;
 * subsequent tsdb_set_retention calls override individual series). In
 * standalone mode, volumes added later inherit the root volume's default; in a
 * cluster, re-run after adding new volumes.
 * tsdb_set_retention_multi validates all series IDs before applying limit_ms
 * to each listed series in order (not atomic: a failure part-way leaves earlier
 * series changed; idempotent to retry).
 * tsdb_get_retention_default returns the root volume's default (or the first
 * open data volume's default in a cluster handle, where per-volume defaults
 * may differ if changed individually). */
int tsdb_set_retention(tsdb *db, tsdb_sid series, int64_t limit_ms);
int tsdb_set_retention_all(tsdb *db, int64_t limit_ms);
int tsdb_set_retention_multi(tsdb *db, const tsdb_sid *series, size_t n, int64_t limit_ms);
int tsdb_get_retention(tsdb *db, tsdb_sid series, int64_t *limit_ms);
int tsdb_get_retention_default(tsdb *db, int64_t *limit_ms);

/* State dictionary: names <-> codes (1, 2, ...), shared by the state series
 * of one volume. tsdb_state creates a name's code if needed; codes never
 * change. tsdb_state_name returns NULL for an unknown code. */
int tsdb_state(tsdb *db, tsdb_sid series, const char *name, uint32_t *code);
int tsdb_state_lookup(tsdb *db, tsdb_sid series, const char *name, uint32_t *code); /* TSDB_ERR_NOTFOUND */
const char *tsdb_state_name(tsdb *db, tsdb_sid series, uint32_t code);              /* valid until tsdb_close */

/* A single point: WAL + memtable, visible at once, durable per wal_sync_ms. */
int tsdb_append(tsdb *db, tsdb_sid series, int64_t ts, float value);
/* Makes everything written so far durable without creating parts. */
int tsdb_commit(tsdb *db);
/* Commits, then turns the memtable into parts. */
int tsdb_flush(tsdb *db);

/* ---- reading ---- */

/* Streams points of one float32 series in [start, end) in time order (nulls
 * read as NaN; other types: TSDB_ERR_INVALID, use tsdb_query_values). The
 * arrays are only valid during the call. Return non-zero from fn to stop early. */
typedef int (*tsdb_raw_fn)(void *ctx, const int64_t *ts, const float *values, size_t n);
int tsdb_query_raw(tsdb *db, tsdb_sid series, int64_t start, int64_t end, tsdb_raw_fn fn, void *ctx);

typedef struct tsdb_points {
    int64_t *ts;
    float *values;
    size_t n, cap;
} tsdb_points;
int tsdb_query_points(tsdb *db, tsdb_sid series, int64_t start, int64_t end, tsdb_points *out);
void tsdb_points_free(tsdb_points *p);
/* Frees an array the library returned (buckets, bounds, ...). Callers in other
 * languages (embedded bindings) use it so the engine's allocator frees its own
 * memory; C callers may use free() as before. */
void tsdb_free(void *p);

/* Aggregates skip nulls: count is the number of known values, and a bucket
 * with only nulls is returned with count 0 (buckets without rows are not).
 * Floats: NaN values are ignored by min/max (NaN if there are none; unlike
 * PostgreSQL, where NaN is greater than every number) but propagate into sum.
 * Every NaN result is the one quiet NaN 0x7ff8000000000000, whatever the
 * payloads of the NaNs in the data (a raw query returns those bit for bit);
 * all NaNs are equal. int64 and bool (false 0, true 1): sum, min and max are
 * also exact in isum, imin and imax (isum is the exact sum, clamped to the
 * int64 range when it does not fit, whatever the order of the rows).
 * State: only count is meaningful.
 * Float sums are not bit-reproducible: rows are added in an order that depends
 * on how parts were merged (not on the number of query threads, nor on the
 * order or limit of the query), so the same rows written differently can give
 * sums that differ in the last bits, as in ClickHouse; where
 * the running sum overflows (rows near DBL_MAX), one order gives +inf and
 * another NaN. min, max and count are exact. Where
 * reproducible sums matter, store the values as int64 in fixed point (21.3 degC
 * as 21300 milli-degrees): isum is then exact. */
typedef struct tsdb_bucket {
    int64_t start; /* bucket start; with interval 0 this is the query start */
    uint64_t count;
    double sum;
    double min, max;
    int64_t isum, imin, imax;
} tsdb_bucket;

static inline double tsdb_bucket_avg(const tsdb_bucket *b)
{
    return b->count ? b->sum / (double)b->count : 0.0;
}

/* Aggregates one series over [start, end). interval_ms == 0 gives a single
 * bucket; otherwise buckets are aligned to the epoch like toStartOfInterval.
 * Only non-empty buckets are returned, in time order. Free with free().
 * At most 4M buckets lie between the first and the last reading in range
 * (TSDB_ERR_TOO_MANY_BUCKETS beyond; the same for groups, bounds, the spread
 * and TWA), which bounds a query's memory to some 400 MB. */
int tsdb_query_agg(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                   tsdb_bucket **out, size_t *nout);

/* Order (by timestamp) and limit, for raw rows and for buckets. Descending
 * raw queries read backwards window by window, so "the newest N points"
 * touches about N rows. Bucketed queries (aggregates, groups, bounds, the
 * spread, TWA) with a limit stop early the same way: ascending after the
 * limit-th non-empty bucket, descending walking back from the end, so "the
 * last 10 hours" of a year reads about 10 hours of granules. The result is
 * exactly that of computing every bucket and then cutting (whatever the
 * deletes, retention, memtable rows or merges); only the query statistics
 * and TSDB_ERR_TOO_MANY_BUCKETS, which counts the buckets computed, differ. */
typedef enum { TSDB_ASC = 0, TSDB_DESC = 1 } tsdb_order;

/* A filter on the value: only the rows whose value lies in the range take part, as if the others were not in the
 * query's range. A raw query returns the matching rows; an aggregate (tsdb_bucket, the spread, first and last) is that
 * of the matching rows, and a bucket without one is not returned; LTTB picks its points from them. A limit counts what
 * is returned. Both ends are inclusive.
 *  - TSDB_FILTER_FLOAT: min <= value <= max as doubles; an infinite end is no bound. A NaN end or min > max is
 *    TSDB_ERR_INVALID. On an int64 series the comparison is exact (int64 values are not rounded to double).
 *  - TSDB_FILTER_INT: imin <= value <= imax in int64, for bounds past 2^53; INT64_MIN and INT64_MAX are no bound. On a
 *    float series exact as well.
 *  - bool and state series can only be compared for equality: min == max (or imin == imax), 0 or 1 for a bool, the
 *    code of tsdb_state() for a state; anything else is TSDB_ERR_INVALID.
 * Nulls and NaN values never match. The filter sees the rows a query would return without it: a newer value that does
 * not match hides the older one it replaced, which does not come back. Granules whose stored minimum and maximum lie
 * outside the range are skipped, and those wholly inside are aggregated from their statistics, neither one decoded.
 * Over a summarized interval (tsdb_series_set_summary) only its totals are left: one wholly inside or outside the range
 * is taken or skipped, one that straddles an end makes the aggregate TSDB_ERR_INVALID. Time-weighted averages and
 * tsdb_query_resample take no filter (a value left out would be time given to its neighbours). */
typedef enum { TSDB_FILTER_NONE = 0, TSDB_FILTER_FLOAT = 1, TSDB_FILTER_INT = 2 } tsdb_filter_kind;

typedef struct tsdb_value_filter {
    tsdb_filter_kind kind;
    double min, max;    /* TSDB_FILTER_FLOAT */
    int64_t imin, imax; /* TSDB_FILTER_INT */
} tsdb_value_filter;

typedef struct tsdb_query_opts {
    tsdb_order order;
    size_t limit;             /* 0: no limit */
    uint32_t flags;           /* TSDB_QOPT_* */
    tsdb_value_filter filter; /* zeroed: every value */
} tsdb_query_opts;

/* tsdb_query_agg with order and limit (opts NULL: as tsdb_query_agg). */
int tsdb_query_agg_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                      const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);

int tsdb_query_raw_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                      tsdb_raw_fn fn, void *ctx);
int tsdb_query_points_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                         tsdb_points *out);

/* Raw points of a series of any type, with nulls. */
typedef int (*tsdb_values_fn)(void *ctx, const int64_t *ts, const tsdb_values *values, size_t n);
int tsdb_query_values(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                      tsdb_values_fn fn, void *ctx);

/* Downsampling for charts: Largest-Triangle-Three-Buckets (Steinarsson 2013)
 * picks `threshold` of the points in [start, end) that keep the series' visual
 * shape, and streams them in time order with their stored values, exactly
 * (bools as bytes, valid always NULL: no nulls are returned).
 *  - Points are the known, finite values: nulls, NaN and infinities are
 *    skipped (they have no place on a chart and would poison the means).
 *  - The first and the last point are always kept; points 1 .. n-2 fall into
 *    threshold - 2 buckets, bucket b starting at floor(b * every) + 1 with
 *    every = (n-2)/(threshold-2) in doubles, as in the paper's code (and
 *    ClickHouse's and the TimescaleDB toolkit's). From each bucket the point
 *    with the largest triangle formed with the point kept from the previous
 *    bucket and the mean (time, value) of the next bucket is kept (the bucket
 *    after the last is the rest: the last point, or the last two where
 *    rounding ends the last bucket early); of equal areas the first wins,
 *    and when no area compares (overflow to NaN) the bucket's first point.
 *  - Area coordinates: x is milliseconds since the first point as a double, y
 *    the value as a double (int64 rounded, bool 0 or 1).
 *  - n <= threshold returns every point. threshold < 3 or a state series:
 *    TSDB_ERR_INVALID.
 * Deleted and expired values are not points: the buckets are cut over the
 * live rows only, as if the others had never been written.
 * It reads one snapshot, so concurrent writes and merges do not tear the
 * result. Query statistics describe one read of the range (the counting pass,
 * and for very large buckets a second pass for the means, are not counted). */
int tsdb_query_lttb(tsdb *db, tsdb_sid series, int64_t start, int64_t end, size_t threshold, tsdb_values_fn fn,
                    void *ctx);
/* The same points newest first (TSDB_DESC), or only the first `limit` of them in that order: the choice
 * does not change, since it needs every point of the range anyway (opts NULL: as tsdb_query_lttb). Newest first
 * holds at most min(limit, threshold) chosen points in memory, and none where the threshold keeps every point
 * (a backwards read that stops at the limit): 8 bytes and the value's width each, so a threshold near the rows of
 * a very large range holds about as much as reading the range raw. tsdbd caps the threshold of its clients
 * (--lttb-max-threshold, default 16,777,216). */
int tsdb_query_lttb_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, size_t threshold,
                       const tsdb_query_opts *opts, tsdb_values_fn fn, void *ctx);

/* Calendar grouping, in UTC: `count` units per bucket.
 *  - TSDB_SECOND, _MINUTE, _HOUR: fixed lengths, aligned to multiples of their
 *    length since the epoch.
 *  - TSDB_DAY, _WEEK (ISO, from Monday), _MONTH, _QUARTER, _YEAR: UTC calendar
 *    periods, multiples counted from 1970, like toStartOfInterval.
 * The database knows UTC only: timezone must be NULL or "UTC" (anything else is
 * TSDB_ERR_INVALID). Local days, weeks and months are bounds a client computes
 * (tsdb_calendar.h: tsdb_calendar_bounds, tsdb_query_group_local) and passes to
 * tsdb_query_bounds. */
typedef enum {
    TSDB_SECOND = 1,
    TSDB_MINUTE,
    TSDB_HOUR,
    TSDB_DAY,
    TSDB_WEEK,
    TSDB_MONTH,
    TSDB_QUARTER,
    TSDB_YEAR,
} tsdb_unit;

typedef struct tsdb_group {
    tsdb_unit unit;
    uint32_t count;       /* 0 means 1 */
    const char *timezone; /* NULL or "UTC"; clients turn other zones into bounds */
} tsdb_group;

int tsdb_query_group(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                     tsdb_bucket **out, size_t *nout);
/* Buckets that begin at given UTC instants: bucket i covers [bounds[i],
 * bounds[i + 1]), the last one everything from bounds[n - 1] on; only rows in
 * [start, end) count. bounds must strictly increase. Reported starts are the
 * bounds; order and limit as in tsdb_query_group_ex. */
int tsdb_query_bounds(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                      const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);
/* group NULL: one bucket for the whole range. */
int tsdb_query_group_ex(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                        const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);

/* ---- the spread: range, variance, standard deviation ----
 * A bucket as above followed by the spread of its known values: range is
 * max - min; var_pop and stddev_pop are the population variance and standard
 * deviation (divided by count), var_samp and stddev_samp the sample ones
 * (divided by count - 1, NaN for a single value). All are NaN for a bucket
 * without known values and for state series. A NaN or an infinity among the
 * values makes the variances NaN (the deviation of an infinity from the mean
 * is undefined), not the range, which comes from min and max; so do finite
 * floats whose sum overflows (values near DBL_MAX), as it does the sum.
 *  - Floats are combined in the numerically stable form (the sum of squared
 *    deviations from the mean, granule by granule with the parallel formula of
 *    Chan et al.), so a large offset (pressure in Pa around 101325) costs no
 *    precision. Like sums, they may differ in the last bits with the order in
 *    which rows were combined (parts, merges). Constant data gives
 *    exactly 0.
 *  - int64 and bool keep exact integer sums of x and x^2: the variance is
 *    computed from exact moments, with a few roundings at the end (in long
 *    double), and does not depend on the order of the rows.
 * Like every aggregate, the spread covers only the rows that are left: a
 * deleted, replaced-away or expired (retention) value is never part of it,
 * whether merges have removed it from disk yet or not.
 * The spread costs a second pass over decoded floats and the squares of
 * integers, so only these functions compute it; tsdb_query_agg and the rest
 * do not. Arguments, order and limit as in tsdb_query_agg, tsdb_query_group_ex
 * and tsdb_query_bounds; opts may be NULL. Free with free(). */
typedef struct tsdb_spread_bucket {
    tsdb_bucket b;
    double range;
    double var_pop, var_samp;
    double stddev_pop, stddev_samp;
} tsdb_spread_bucket;

int tsdb_query_spread(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                      const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);
int tsdb_query_spread_group(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                            const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);
int tsdb_query_spread_bounds(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                             size_t n, const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);

/* ---- the first and the last value of a bucket ----
 * A bucket as above followed by its first and its last known value in time order, with their timestamps: open, high,
 * low and close of a candle are first, b.max, b.min and last, and the change of a meter over the bucket is last - first
 * (exact in ilast - ifirst). Nulls are skipped, NaN values are not (a NaN is reported as the canonical one). Among rows
 * of one timestamp (tsdb_series_create without TSDB_SERIES_UNIQUE_TS keeps them all) the first is the one written
 * first and the last the one written last. A bucket without known values has first and last NaN and the rest 0.
 * int64, counter and bool series: ifirst and ilast are exact, first and last the same as doubles. State series: ifirst
 * and ilast are the codes, first and last NaN.
 * Whole granules are answered from their index entry, which stores both ends; only where it does not hold a value
 * exactly (int64 from 2^53 on, states, NaN, a null at the granule's end) the bucket's first or last granule is decoded.
 * Over a summarized interval the first value is unknown when the interval began with a null: first is then NaN, ifirst
 * 0 and first_ts TSDB_TS_MIN.
 * Arguments, order, limit and filter as in tsdb_query_agg_ex, tsdb_query_group_ex and tsdb_query_bounds; opts may be
 * NULL. Free with free(). */
typedef struct tsdb_first_last_bucket {
    tsdb_bucket b;
    int64_t first_ts, last_ts;
    double first, last;
    int64_t ifirst, ilast;
} tsdb_first_last_bucket;

int tsdb_query_first_last(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                          const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);
int tsdb_query_first_last_group(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                                const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);
int tsdb_query_first_last_bounds(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                                 size_t n, const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);

/* ---- time-weighted averages ----
 * For sensors that report irregularly or only on change, a plain average
 * weights every reading the same; a time-weighted average weights each value
 * by how long it held. Readings are joined by segments: reading i (at t_i)
 * and the next reading of the series (at t_{i+1}) bound the segment
 * [t_i, t_{i+1}).
 *  - TSDB_TWA_STEP (last observation carried forward): v_i holds over the
 *    segment. A null reading holds nothing: a null ends the previous value.
 *  - TSDB_TWA_LINEAR: the value runs on a straight line from v_i to v_{i+1}
 *    (trapezoids); a segment with a null at either end covers nothing.
 *  - max_gap_ms > 0: a segment longer than max_gap_ms covers nothing (the value
 *    is stale; LINEAR does not interpolate across it). 0: no limit.
 *  - The last reading of a series has no segment: it holds until a later
 *    reading arrives, never up to "now".
 *  - Deleted readings do not exist: the segment before a deleted range runs
 *    from the last live reading to the next live one. Expired readings
 *    (retention) do not either, and nothing is carried in from before the
 *    retention cutoff: the first segment starts at the first unexpired reading.
 * A bucket [b0, b1) integrates every segment over its intersection with the
 * bucket and with [start, end): segments are cut exactly at bucket edges and at
 * start and end (LINEAR interpolates the value at the cut), and the value in
 * force at b0 comes from the last reading before it, however long ago (within
 * max_gap_ms), even before start. Readings after end only end segments.
 *    area       = integral of value dt, in value x ms
 *    covered_ms = time covered by segments
 *    twa        = area / covered_ms (NaN when covered_ms is 0)
 *    count      = non-null readings in the bucket and in [start, end)
 * area and covered_ms add up across buckets: the average over several buckets is
 * the sum of their areas over the sum of their covered_ms. A bucket is returned
 * when covered_ms or count is not 0. Since a segment alone fills a bucket, a
 * query may span at most 4M buckets between its first and last reading in range
 * (TSDB_ERR_TOO_MANY_BUCKETS beyond).
 * NaN propagates: a NaN value held for any time makes the area and twa NaN;
 * infinities follow IEEE arithmetic, and a LINEAR segment with an infinite end
 * is that infinity throughout (+inf to -inf: NaN), wherever buckets cut it. A NaN result is the canonical quiet NaN.
 * Types: float32, float64, int64 (as double: exact up to 2^53), bool (0 or 1:
 * twa is the fraction of covered time that it was true); state series are
 * TSDB_ERR_INVALID. Whole granules inside one bucket are answered from stored
 * statistics without decoding, except where a delete overlaps them and until a
 * merge has removed the deleted rows (see docs/design.md). */
typedef enum { TSDB_TWA_STEP = 0, TSDB_TWA_LINEAR = 1 } tsdb_twa_method;

typedef struct tsdb_twa_opts {
    tsdb_twa_method method;
    int64_t max_gap_ms; /* 0: no staleness limit */
    tsdb_order order;   /* of the buckets */
    size_t limit;       /* 0: no limit */
    int no_stats;       /* nonzero: decode every granule, never its statistics (benchmarks, checks) */
    uint32_t flags;     /* TSDB_QOPT_* */
} tsdb_twa_opts;

typedef struct tsdb_twa_bucket {
    int64_t start; /* bucket start; with interval 0 this is the query start */
    double twa;
    double area;
    int64_t covered_ms;
    uint64_t count;
} tsdb_twa_bucket;

/* interval_ms as in tsdb_query_agg (0: one bucket); opts NULL: STEP, no limit. Free with free(). */
int tsdb_query_twa(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                   const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);
/* UTC calendar groups as in tsdb_query_group (group NULL: one bucket). */
int tsdb_query_twa_group(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                         const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);
/* Client bounds as in tsdb_query_bounds: segments before bounds[0] do not count. */
int tsdb_query_twa_bounds(tsdb *db, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                          const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);

/* ---- resampling onto a regular grid ----
 * One value for each time start, start + step_ms, ... below end (step_ms 0: for start alone), made from the readings
 * around it. It rebuilds a regular series from one that is stored on change (TSDB_LOSSY_DEADBAND and
 * TSDB_LOSSY_SWINGDOOR, or a sensor that reports by itself), and puts series of different rates on one time axis.
 *  - TSDB_RESAMPLE_PREVIOUS: the last reading at or before the time (it holds until the next one).
 *  - TSDB_RESAMPLE_NEAREST: the reading nearest in time, the earlier of two equally near.
 *  - TSDB_RESAMPLE_LINEAR: on the line between the readings on either side (what a swinging-door series promises).
 *  - TSDB_RESAMPLE_PCHIP: a smooth curve through the readings that never leaves the range of the two around it
 *    (Fritsch-Butland slopes, as scipy's PchipInterpolator).
 *  - TSDB_RESAMPLE_AKIMA: a smooth curve that follows bends more closely and may overshoot (Akima 1970, as scipy's
 *    Akima1DInterpolator).
 * PREVIOUS and NEAREST return values of the series' own type; the others return float64, and are TSDB_ERR_INVALID for
 * bool and state series. A time that has a reading gets that reading.
 * Every time of the grid is returned, with a null where there is no value: before the first reading, after the last one
 * (except PREVIOUS and NEAREST), next to a reading that is null, and where the readings are more than max_gap_ms apart
 * (0: any distance; for PREVIOUS and NEAREST the distance from the time to its reading). A curve begins and ends at
 * such a place. Readings outside [start, end) are used as well, so the values do not depend on where the range is
 * cut; expired and deleted rows are no readings. Of several rows with one timestamp the one written last is the reading.
 * Over a summarized interval only its first and last rows are left to be readings.
 * int64 and counter values are rounded to double by the last three methods. order and limit choose the times (limit
 * counts nulls too), before anything is read for the others. More than 4 Mi times are TSDB_ERR_TOO_MANY_BUCKETS.
 * All readings of a call are of one instant. fn, its columns and its return value are as in tsdb_query_values. */
typedef enum {
    TSDB_RESAMPLE_PREVIOUS = 0,
    TSDB_RESAMPLE_NEAREST = 1,
    TSDB_RESAMPLE_LINEAR = 2,
    TSDB_RESAMPLE_PCHIP = 3,
    TSDB_RESAMPLE_AKIMA = 4
} tsdb_resample_method;

typedef struct tsdb_resample_opts {
    tsdb_resample_method method;
    int64_t max_gap_ms;
    tsdb_order order;
    size_t limit;   /* 0: no limit */
    uint32_t flags; /* TSDB_QOPT_* */
} tsdb_resample_opts;

int tsdb_query_resample(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t step_ms,
                        const tsdb_resample_opts *opts, tsdb_values_fn fn, void *ctx);

/* ---- many series in one call ----
 * tsdb_query_multi answers series[0 .. n-1] with one query each, as the single-series function of q->kind would
 * (the same arguments, results, statuses and statistics), on up to `threads` threads of the database's query
 * scheduler, and hands the results to fn in index order: every call for series i before the first for i + 1.
 *  - TSDB_MULTI_VALUES: tsdb_query_values with q->opts. LTTB: tsdb_query_lttb_ex with q->threshold, q->opts.
 *  - BUCKETS, SPREAD, TWA: with bounds (nbounds > 0) tsdb_query_bounds, _spread_bounds, _twa_bounds; else with a
 *    group tsdb_query_group_local, _spread_group_local, _twa_group_local (any zone); else tsdb_query_agg_ex,
 *    _spread, _twa with interval_ms (0: one bucket). TWA takes q->twa (its order and limit), the others q->opts.
 *    FIRST_LAST likewise with tsdb_query_first_last_bounds, _group_local and tsdb_query_first_last.
 *  - RESAMPLE: tsdb_query_resample with interval_ms as the step and q->resample; it sends rows as VALUES does.
 *  - starts, ends, intervals: per-series values instead of start, end and interval_ms where not NULL.
 *  - trim (with bounds): TSDB_MULTI_TRIM_LO starts series i's bounds at the last one at or before its first row
 *    in range, TSDB_MULTI_TRIM_HI ends them at the last one at or before its last row (a series without rows then
 *    has no buckets). That is what a client does for local periods, so one union of bounds serves every series.
 *    The whole bounds must strictly increase, trimmed or not; if they do not, every series answers TSDB_ERR_INVALID.
 * Calls to fn: VALUES, LTTB and RESAMPLE send rows (ts, values in the API widths, valid as in tsdb_values) in one or more
 * calls with last = 0 and then one with n = 0 and last = 1, or all of them in one call with last = 1; the other
 * kinds send one call with `buckets` pointing at n tsdb_bucket, tsdb_spread_bucket, tsdb_twa_bucket or
 * tsdb_first_last_bucket. status is
 * the series' error (n = 0, last = 1): one series failing does not end the call. Rows sent for a series before
 * its error status are not an answer: drop them (whether any come first depends on timing). An unknown id has
 * status 0 and no rows; a malformed one (bits 48-63 set, a zero volume field) TSDB_ERR_INVALID. The pointers are
 * valid during the call only. fn returning nonzero ends the call (TSDB_ERR_STOPPED).
 * Every series of one call reads the same instant of each volume: an insert is seen by all of them or by none
 * (volumes are written independently, so this holds per volume).
 * Returns 0, TSDB_ERR_STOPPED (fn or mo->cancelled), TSDB_ERR_TOO_MANY_BUCKETS (more than max_rows rows or buckets
 * in total; the series that would pass it is not sent), TSDB_ERR_INVALID or TSDB_ERR_NOMEM. Statistics
 * (tsdb_last_query_stats) are the sums over the series. mo may be NULL:
 *  - threads: 0 means tsdb_options.request_threads; more is clamped to it.
 *  - max_rows: 0 means no limit. max_held_bytes: results finished ahead of their turn, held at most (0: 64 MiB).
 *  - cancelled: polled between series. on_wait(+1 / -1): around the caller's waits for another thread's series.
 *    budget_take (nonzero: refused) and budget_give: memory held ahead, for a server's request budget; when it is
 *    refused, the call goes on one series at a time. on_deferred: a series that ran ahead was too large to hold
 *    (or its memory was refused) and runs again at its turn. Hooks may be NULL. */
typedef enum {
    TSDB_MULTI_VALUES = 1,
    TSDB_MULTI_BUCKETS,
    TSDB_MULTI_SPREAD,
    TSDB_MULTI_TWA,
    TSDB_MULTI_LTTB,
    TSDB_MULTI_FIRST_LAST,
    TSDB_MULTI_RESAMPLE,
} tsdb_multi_kind;

#define TSDB_MULTI_TRIM_LO 1u
#define TSDB_MULTI_TRIM_HI 2u

typedef struct tsdb_multi_query {
    tsdb_multi_kind kind;
    int64_t start, end;
    const int64_t *starts, *ends; /* per series, or NULL */
    tsdb_query_opts opts;
    int64_t interval_ms;
    const int64_t *intervals; /* per series, or NULL */
    const tsdb_group *group;  /* any zone */
    const int64_t *bounds;
    size_t nbounds;
    unsigned trim;
    size_t threshold; /* LTTB */
    tsdb_twa_opts twa;
    tsdb_resample_opts resample; /* RESAMPLE */
} tsdb_multi_query;

typedef struct tsdb_series_result {
    size_t index; /* into series[] */
    tsdb_sid series;
    int status;
    int last; /* the series' last call */
    size_t n;
    const int64_t *ts;  /* VALUES, LTTB, RESAMPLE */
    tsdb_values values; /* VALUES, LTTB, RESAMPLE */
    const void *buckets; /* BUCKETS, SPREAD, TWA, FIRST_LAST */
} tsdb_series_result;

typedef int (*tsdb_multi_fn)(void *ctx, const tsdb_series_result *r);

typedef struct tsdb_multi_opts {
    int threads;
    uint64_t max_rows;
    size_t max_held_bytes;
    int (*cancelled)(void *ctx);
    void (*on_wait)(void *ctx, int delta);
    int (*budget_take)(void *ctx, size_t bytes);
    void (*budget_give)(void *ctx, size_t bytes);
    void (*on_deferred)(void *ctx); /* a series is rerun at its turn (for a server's metrics) */
    void *hook_ctx;
} tsdb_multi_opts;

int tsdb_query_multi(tsdb *db, const tsdb_multi_query *q, const tsdb_sid *series, size_t n,
                     const tsdb_multi_opts *mo, tsdb_multi_fn fn, void *ctx);
/* The same into out[n] (index order, one result per series, rows of VALUES joined); free with
 * tsdb_series_results_free. A per-series status is in out[i].status; the return value is the call's. */
int tsdb_query_multi_collect(tsdb *db, const tsdb_multi_query *q, const tsdb_sid *series, size_t n,
                             const tsdb_multi_opts *mo, tsdb_series_result **out);
void tsdb_series_results_free(tsdb_series_result *r, size_t n);

/* ---- the latest row of a series ----
 * tsdb_latest answers, for each id, the newest value of the series: the row with the greatest timestamp (below
 * opts->end) whose last-write-wins value is not null. It is exactly the last non-null row of
 * tsdb_query_values(series, TSDB_TS_MIN, end, ascending): rows a tombstone hides and expired rows do not count,
 * memtable rows count once queries see them, and a null written at a timestamp over an older value hides it (then
 * the answer is the next non-null row below). A null at a newer timestamp than the answer does not matter. With
 * with_nulls the answer is the last row of that query, a null included (kind NULL). A series with no such row
 * answers kind NONE; an id that names no series has status TSDB_ERR_NOTFOUND (and kind NONE).
 * Each series is read at one instant during the call; two series of one call may be read at different instants
 * (a concurrent insert may be seen in some of them and not in others). */
typedef enum { TSDB_LATEST_VALUE = 0, TSDB_LATEST_NULL = 1, TSDB_LATEST_NONE = 2 } tsdb_latest_kind;

/* The series' value slot: the member of its type, the rest of the eight bytes zero. */
typedef union tsdb_latest_value {
    float f32;
    double f64;
    int64_t i64;
    uint8_t b;
    uint32_t state;
} tsdb_latest_value;

typedef struct tsdb_latest_result {
    int32_t status;   /* 0, TSDB_ERR_NOTFOUND (no such series) or TSDB_ERR_DENIED (tsdbd) */
    uint8_t kind;     /* tsdb_latest_kind (NULL only with with_nulls); NONE whenever status != 0 */
    uint8_t type;     /* the series' tsdb_type; 0 whenever status != 0 */
    int64_t ts;       /* with VALUE and NULL; 0 otherwise */
    tsdb_latest_value v; /* with VALUE; 0 otherwise */
} tsdb_latest_result;

typedef struct tsdb_latest_opts {
    int64_t end;          /* only rows before it; TSDB_TS_MAX: no bound */
    const int64_t *ends;  /* per series instead of end, or NULL */
    int with_nulls;       /* nonzero: the newest row, which may be a null */
    int threads;          /* 0: tsdb_options.request_threads; more is clamped to it */
} tsdb_latest_opts;

/* out[i] for ids[i], in index order; n up to 1 << 20. opts NULL: no bound, the newest non-null value. Returns 0,
 * TSDB_ERR_INVALID (n out of range) or TSDB_ERR_NOMEM; per-series problems are in out[i].status. */
int tsdb_latest(tsdb *db, const tsdb_sid *ids, size_t n, const tsdb_latest_opts *opts, tsdb_latest_result *out);

/* One volume's latest table, for monitoring (tsdbd --metrics-port); all 0 and enabled 0 for a volume without one
 * (latest_cache 0, a follower or a read-only open). TSDB_ERR_INVALID for a volume >= tsdb_volume_count. */
typedef struct tsdb_latest_stats {
    uint64_t table;         /* series answered from the table since open */
    uint64_t searched;      /* series answered by a search of the parts (unknown entries, series beyond the budget) */
    uint64_t floor_reads;   /* of those, known entries read as unknown below a tsdb_drop_before floor */
    uint64_t fills_stored;  /* the warmer's batches stored and refused (a write section ran after its cut) */
    uint64_t fills_refused;
    uint64_t unknown;       /* entries left to fill now (gauge) */
    uint64_t table_bytes;   /* budget the volume's pages take (gauge) */
    int32_t capped;         /* the budget refused a page: ids from there on are searched */
    int32_t enabled;        /* the volume has a table */
} tsdb_latest_stats;
int tsdb_get_latest_stats(tsdb *db, uint32_t volume, tsdb_latest_stats *st);

/* ---- query statistics ----
 * What the calling thread's last query did, like ClickHouse's "Processed N
 * rows, M MB": rows it covered (decoded, answered from granule statistics, or
 * in memory), what it decompressed, and how long it took. */
typedef struct tsdb_query_stats {
    double elapsed_s;
    uint64_t rows;                /* rows covered: rows_decoded + rows_from_stats + memtable_rows */
    uint64_t rows_decoded;        /* rows decompressed (whole granules) */
    uint64_t rows_from_stats;     /* rows answered from granule statistics, without decoding */
    uint64_t memtable_rows;       /* rows read from memtables (not yet in parts) */
    uint64_t bytes;               /* uncompressed size of the rows covered (timestamp + value) */
    uint64_t bytes_read;          /* compressed bytes of the granules decoded */
    uint64_t parts;               /* parts with rows of the series in the range */
    uint64_t granules;            /* their granules in the range */
    uint64_t granules_from_stats; /* granules answered from their index entry */
    uint64_t result_rows;         /* rows, or buckets, returned */
    double max_abs_error;         /* conservative upper bound on absolute error (step/2 or band; 0 if exact) */
    double max_rel_error;         /* conservative upper bound on relative error (2^-(m+1); 0 if exact) */
    uint32_t lossy_flags;           /* TSDB_LOSSY_F_* bits covering any lossy mode read (0 = exact) */
    uint32_t lossy_pad_;
    uint64_t rows_from_summary;     /* rows represented by summary granules (canonical or GT_SUMMARY) */
    uint64_t granules_from_summary; /* summary granules read (canonical or GT_SUMMARY) */
} tsdb_query_stats;
void tsdb_last_query_stats(tsdb_query_stats *out);

/* What every thread's queries on this handle did since it was opened (the sums of tsdb_query_stats over the outermost
 * queries, QUERY_MULTI counted once per call). Counted in per-thread blocks without atomic read-modify-writes, so
 * a total read while queries run may lag by the queries in flight. All 0 with tsdb_options.stats = -1. */
typedef struct tsdb_query_totals {
    uint64_t queries;
    uint64_t rows_decoded, rows_from_stats, rows_from_memtable; /* rows covered, by source */
    uint64_t bytes_read;            /* compressed bytes of the granules decoded */
    uint64_t parts, granules, granules_from_stats;
    uint64_t result_rows;           /* rows, or buckets, returned */
    uint64_t query_ns;              /* wall time inside the queries */
} tsdb_query_totals;
int tsdb_query_totals_get(tsdb *db, tsdb_query_totals *out);

/* ---- maintenance ---- */
int tsdb_optimize(tsdb *db);                /* merge every partition down to one part */
/* Drops whole partitions that end at or before ts. A slow series' partitions are 7, 28 or 364 base partitions
 * long (tsdb_options.partition_classes): its rows go in those steps. Use retention or tsdb_delete_range to cut
 * at an exact time. Atomic: a drop interrupted by a crash or power loss is whole or not at all after the next
 * open (a drop intent, rolled forward by the open); a call that failed may have dropped everything or nothing.
 * A drop of two parts or more writes that small file first: on a full disk it fails and drops nothing. */
int tsdb_drop_before(tsdb *db, int64_t ts);

typedef struct tsdb_stats {
    uint64_t parts, partitions, rows, bytes;
    uint64_t merges, merged_rows, passthrough_granules;
    uint64_t memtable_rows; /* rows in the WAL-backed memtable, not yet in parts */
    /* Not sent by tsdbd's STATS. A part that fails its checks (checksums, layout)
     * makes a writer's or reader's open fail with TSDB_ERR_CORRUPT and a log line
     * naming it, rather than leave its rows out (older values of the same keys
     * would come back); renaming it to <name>.broken accepts the loss. A follower
     * keeps its previous view instead, logs the part, and counts it here. A
     * running writer counts a part whose index no longer matches the checksum
     * its open checked (damaged since; found by a merge, a retention drop or a
     * rate measurement): the part is logged once and left out of merges and
     * drops, and the next open refuses it. */
    uint64_t broken_parts;
    uint64_t follow_errors; /* follower refreshes that failed (MANIFEST, a part or the WAL damaged, or EIO) */
} tsdb_stats;
int tsdb_get_stats(tsdb *db, tsdb_stats *st);

/* One volume's numbers, for monitoring (tsdbd --metrics-port). Cheap: counters are atomics, the
 * part list is walked once under its lock. TSDB_ERR_INVALID for a volume >= tsdb_volume_count. */
typedef struct tsdb_volume_stats {
    uint64_t parts, partitions, rows, bytes, granules;
    uint64_t memtable_rows;
    uint64_t merges, merged_rows;
    uint64_t merging_parts;  /* parts a running merge is reading now (gauge) */
    uint64_t wal_bytes;      /* written to the WAL since open, record headers included */
    uint64_t wal_syncs;      /* WAL fdatasyncs since open (0 with fsync off) */
    uint64_t broken_parts, follow_errors;
    int64_t follow_refresh_age_ms;   /* follower: time since its last successful refresh; 0 for a writer */
    uint64_t pinned_bytes;   /* heap the listed parts' index copies take (pin_index; 0 without it); a part a
                                merge replaced keeps its copy, uncounted, until the last query reading it ends */
    int failed;              /* fail-stop state of this volume (see tsdb_failed) */
    /* What the listed parts hold, from the granule index (docs/design-stats.md section 2.3), kept by the stats
     * sweeper (tsdb_options.stats): exact for the parts it has counted, which is every part once
     * stats_parts_counted == stats_parts_listed. The first call of a lazy sweeper (stats = 0) starts it and sees
     * 0 until it has walked the parts; tsdb_stats_settle waits for it. All 0 with stats = -1. */
    uint64_t logical_bytes;  /* rows x (8 + width of the series' type): what the rows would take uncompressed */
    uint64_t ts_bytes, value_bytes, index_bytes; /* compressed timestamps and values; granule index entries */
    uint64_t other_bytes;    /* part headers, footers, tombstones, the fixed part of each index */
    uint64_t stats_parts_counted, stats_parts_listed;
    uint64_t stats_ring_overflows; /* events the ring dropped (the sweeper then compared its records with the list) */
    uint64_t stats_cpu_ns;   /* CPU time of the sweeper thread */
    uint64_t stats_tmap_bytes; /* the tenant map: 2 bytes a series, nothing for a run of series of one tenant */
} tsdb_volume_stats;
int tsdb_get_volume_stats(tsdb *db, uint32_t volume, tsdb_volume_stats *st);

/* Starts the sweepers (when stats = 0) and waits until each has handled the parts listed or unlisted before the call
 * (and any it put off, a follower's parts ahead of its SERIES, do not hold it), for at most timeout_ms. 0, or
 * TSDB_ERR_UNAVAILABLE when time ran out. For tools that print the totals once (tsdb DIR stats) and for tests;
 * a server reads tsdb_volume_stats as it is. Negative stats = -1 volumes return 0 at once. */
int tsdb_stats_settle(tsdb *db, int timeout_ms);

/* Storage numbers of series, computed when asked from the granule index and the memtables, kept nowhere: 176 bytes
 * a record (the wire record of design-stats.md section 5.1). "Physical": rows and bytes as stored, including rows a
 * newer write, a tombstone or retention hides until a merge removes them. Every field after `flags` is 0 when
 * `status` is not 0 (TSDB_ERR_NOTFOUND for an id the database does not have). */
typedef struct tsdb_series_stat {
    int32_t status;
    uint8_t cls, type;
    uint16_t flags;            /* TSDB_SSTAT_* */
    uint64_t rows;             /* in parts and memtables */
    uint64_t nulls;            /* in parts (memtable rows are not scanned for nulls) */
    uint64_t memtable_rows;    /* active, flushing and (a follower) WAL tails */
    uint64_t logical_bytes;    /* part rows x (8 + width of the type) */
    uint64_t ts_bytes, value_bytes;
    uint64_t index_bytes;      /* the series' share of the granule indexes: its entries and run records */
    uint64_t tomb_bytes;       /* 24 x its tombstones */
    uint64_t parts, partitions, granules, full_granules; /* full: a granule of granule_rows rows */
    int64_t first_ts, last_ts; /* stored rows (first raised to the retention cutoff); 0 with TSDB_SSTAT_NO_RANGE */
    int64_t last_write_ms;     /* the newest part holding it (its written_ms, one flush old) or memtable creation */
    uint64_t resident_bytes;   /* with TSDB_SSTAT_REQ_RESIDENT: bytes of its granules in the page cache now, else 0 */
    uint64_t reads_est, reads_err; /* queries in the last 60-120 s, from the hot-reads list: 0 when it is not in it */
    uint64_t writes_est, writes_err; /* rows written in the last 60-120 s, from the hot-writes list */
    uint64_t live_rows;        /* reserved: 0 */
} tsdb_series_stat;
enum {
    TSDB_SSTAT_WRITE_FROM_MTIME = 4, /* last_write_ms comes from the file time of a part written before format 9 */
    TSDB_SSTAT_NO_RANGE = 2,   /* no stored row at or after the retention cutoff: first_ts and last_ts are 0 */
};
/* tsdb_series_stats `flags` */
enum {
    TSDB_SSTAT_REQ_RESIDENT = 1, /* fill resident_bytes: one mincore per (part, series); at most 1,024 ids */
};
/* ids[0..n): n up to 65,536 (TSDB_ERR_INVALID above); flags is 0 or TSDB_SSTAT_REQ_RESIDENT (EXACT_ROWS is not built).
 * out has n records. The call spends at most 100 million index probes (about a second of one core): it may stop with
 * *done < n, and the caller asks again for ids[done..]. *done records are filled, in request order. */
int tsdb_series_stats(tsdb *db, const tsdb_sid *ids, size_t n, int flags, tsdb_series_stat *out, size_t *done);

/* ---- tenants (docs/design-stats.md steps 3 and 4) ----
 * A tenant is a prefix of series names (tsdb_options.tenants, or tsdb_set_tenants later): a series belongs to the
 * tenant with the longest prefix its name starts with, else to "(none)" (prefix NULL below). Storage numbers are
 * kept by the stats sweeper (tsdb_options.stats 0 or 1: the first call of a lazy sweeper starts it), each partition's
 * share per tenant, so a tenant's totals are always the sum of what is stored and cannot drift. tsdb_stats_settle
 * waits until nothing is stale. Per-tenant numbers go to whoever is allowed to read them: never onto a metrics port. */
int tsdb_set_tenants(tsdb *db, const char *const *prefixes, size_t n);
/* The prefix at index i of the current list (sorted bytewise) into out (cap bytes, NUL-terminated); its length, or
 * TSDB_ERR_NOTFOUND past the end. */
int tsdb_tenant_prefix(tsdb *db, size_t i, char *out, size_t cap);
enum {
    TSDB_TENANT_PARTIAL = 1, /* a sweep or a move of series between tenants is not finished: the numbers are stale */
    TSDB_TENANT_VOLUME_SUM = 0xffffffffu, /* tsdb_tenant_stats `volume`: the sum over the volumes */
};
typedef struct tsdb_tenant_stats {
    uint32_t flags, generation; /* generation: of the tenant list (one more at every tsdb_set_tenants) */
    uint64_t list_hash;         /* of the list's prefixes: two servers with the same list have the same hash */
    uint64_t series, series_created, active_series_cur, active_series_prev; /* active: about 3%, by hour */
    uint64_t rows, nulls, logical_bytes, ts_bytes, value_bytes, index_bytes, granules; /* physical (ST1) */
    uint64_t ingested_rows, ingested_bytes; /* the writer's flushes since start, the WAL replay left out */
    uint64_t merged_rows, merge_removed_rows, retention_dropped_rows;
    uint64_t resident_bytes;    /* page cache, sampled: up to 64 granules of a part every stats_resident_s */
    uint64_t stale_s;           /* the age of the oldest partition waiting for its recount */
} tsdb_tenant_stats;
/* The numbers of the tenant with this prefix (NULL: tenant "(none)") in one volume or, with
 * TSDB_TENANT_VOLUME_SUM, the sum; TSDB_ERR_NOTFOUND for a prefix that is not in the list, TSDB_ERR_INVALID
 * with stats = -1 or a volume that does not exist. */
int tsdb_tenant_stats_get(tsdb *db, const char *prefix, uint32_t volume, tsdb_tenant_stats *out);

/* The hottest series: kind 1 queries (sampled, so the estimates are within the sampling error and `error`), 2 rows
 * written (exact for what flushed, up to `error` from the list's size), 3 bytes per row x 1000 (the worst series, over
 * granules of a full 8192 rows in merged parts). The two windows of 60 s. Up to k entries (k at most 256), the
 * hottest first. *threshold: an id that is not listed weighs at most that (0 for kind 3). */
typedef struct tsdb_hot {
    tsdb_sid id;
    uint64_t estimate, error;
} tsdb_hot;
enum { TSDB_HOT_READS = 1, TSDB_HOT_WRITES = 2, TSDB_HOT_BYTES_PER_ROW = 3 };
int tsdb_hot_series(tsdb *db, int kind, tsdb_hot *out, size_t k, size_t *n, uint64_t *threshold);

/* A small write (one that goes through the WAL) into the keys of a large insert, replace or delete that has not
 * published its parts yet waits for that publish, so it does not win over a write that came before it. For as long
 * as that can take (seconds for a very large insert), the calling thread is blocked, and the large write's thread
 * holds it up. The hook counts such threads, so a server with a fixed set of request threads can start another
 * meanwhile (tsdbd does): on_wait(ctx, +1) before a write blocks and on_wait(ctx, -1) once it goes on, both in its
 * thread; and once per large write that holds up another, +1 (from the first waiting thread) and -1 (from the large
 * write's thread, after its publish, while it holds the volume's class history for reading: a class switch waits
 * for the hook to return). The two calls for one large write may come in either order, so the count can be briefly
 * low by the number of large writes in flight. The hook must not block or call the database. Every -1 goes to the
 * hook (and ctx) that got its +1, so it may be changed or cleared (NULL: none) at any time; waits already counted
 * end on the old one. Volumes added later get it too. */
/* The calling thread runs a request that may be abandoned (ha.md 15.3): once *flag is nonzero the next write step of
 * this thread that is not yet acknowledged or published returns TSDB_ERR_ABANDONED and discards its work (a small
 * write before its WAL append, a large write, delete or replace before its commit). A step past its check completes.
 * NULL clears it. The flag must outlive the call; only this thread's own request steps look at it. */
void tsdb_set_abandon_flag(const volatile int *flag);

/* Recovery of one volume in the running process (ha.md 15.5; tsdbd, not embedded use). `vol` is the volume number
 * (0 is the root, which is not recovered here). tsdb_volume_quiesce: new calls on the volume's series that read or
 * write return TSDB_ERR_UNAVAILABLE (names and types still answer). tsdb_volume_idle: waits until no call is inside
 * the volume's engine any more (timeout_ms < 0: no deadline; a call stuck in a hung system call keeps this waiting):
 * 0 idle, 1 not within the time. tsdb_volume_reopen: on a quiesced, idle volume stops the engine's threads, checks
 * the storage against its memory (below), opens the directory again (the WAL is replayed, the lock is kept) and swaps
 * the new engine in, with the volume no longer quiesced unless it is diverged; on an error the old engine stays quiesced
 * and the call can be repeated. tsdb_volume_resume ends a quiesce without a reopen; after a reopen that failed once it had
 * stopped the engine's threads it returns TSDB_ERR_INVALID: only a reopen that works, or tsdb_close and tsdb_open, bring the
 * volume back. tsdb_close then writes what the memory still holds into the log, and returns an error when it cannot. */
int tsdb_volume_quiesce(tsdb *db, size_t vol);
int tsdb_volume_idle(tsdb *db, size_t vol, int timeout_ms);
/* What tsdb_volume_reopen found when it compared the memory of the stopped engine with the storage (ha.md 15.5 step 3,
 * 4): wal_mismatch: the last durable WAL record was not on the storage as written (a rolled-back server), so the
 * rows memory held (relogged_rows) were written into the log again first; series_repaired, states_repaired: entries of SERIES
 * and STATES the storage had lost, appended again from memory; lost_parts, lost_part_rows: parts that were listed and
 * are gone, and not merged into others (their rows are lost; a merge the storage took back counts as lost: its
 * sources are there, but an overwrite or delete merged into its output is not); lost_log_bytes: bytes of RETENTION and
 * CLASSES records the storage lost; diverged: lost_parts != 0 or lost_log_bytes != 0, and the new engine stays
 * quiesced until the caller accepts it with tsdb_volume_resume. With wal_sync_ms > 0 every row the memory holds is
 * written again (relogged_rows) on every reopen, since acknowledged rows past the last sync exist only there. */
typedef struct tsdb_volume_report {
    int wal_mismatch, diverged;
    uint64_t relogged_rows, series_repaired, states_repaired, lost_parts, lost_part_rows, lost_log_bytes;
} tsdb_volume_report;
int tsdb_volume_reopen(tsdb *db, size_t vol, tsdb_volume_report *report /* may be NULL */);
int tsdb_volume_resume(tsdb *db, size_t vol);
void tsdb_set_write_wait_hook(tsdb *db, void (*on_wait)(void *ctx, int delta), void *ctx);

/* Fail-stop. A storage error after which it is unknown what reached the disk
 * (a failed WAL write or fsync, a failed fsync of the directory after new
 * parts were named, a failed MANIFEST, series or state dictionary or a volume's META
 * write; ENOSPC there counts too)
 * puts the database, or the volume it happened in, in a failed state for good:
 * after a failed fsync Linux may drop the unwritten pages and report success
 * the next time, so retrying could acknowledge data that is not on disk.
 * From then on every insert, append, series creation, commit, flush, optimize
 * and drop of that volume returns TSDB_ERR_IO, including the writes that were
 * waiting for the failed sync; creating a series or state that already exists
 * still returns its id. Queries keep working. Close and reopen to
 * recover: every write that returned 0 is there.
 * Returns 0 while healthy; TSDB_ERR_IO once failed, with what failed (the
 * directory, the operation, the errno text) in msg. */
int tsdb_failed(tsdb *db, char *msg, size_t len);
/* The same for one volume (0 is the root): its own failure, not the first one tsdb_failed finds. TSDB_ERR_INVALID for a
 * volume >= tsdb_volume_count. */
int tsdb_volume_failed(tsdb *db, uint32_t volume, char *msg, size_t len);

typedef struct tsdb_part_info {
    const char *name;
    int64_t partition, min_ts, max_ts; /* partition: the number of the base partition (partition_ms) its
                                        * partition starts in, start_ms / partition_ms; with partition_classes
                                        * a partition is (partition, cls) */
    uint64_t rows, bytes, granules;
    uint32_t level;
    int64_t created_s; /* when the file was written (Unix seconds) */
    int64_t written_s; /* when its newest rows were inserted; idle merges go by this */
    int cls;           /* partition class: 0, 1, 2 or 3 for 1, 7, 28 or 364 base partitions */
    int64_t start_ms, end_ms; /* the partition's time range [start_ms, end_ms) */
} tsdb_part_info;
/* The partition class of a series' newest rows (0..3, see tsdb_part_info.cls). */
int tsdb_series_class(tsdb *db, tsdb_sid series, int *cls);
int tsdb_foreach_part(tsdb *db, void (*fn)(void *ctx, const tsdb_part_info *info), void *ctx);

/* Read-only databases: pick up what the writer published since the last
 * refresh (a follower does this every refresh_ms on its own). */
int tsdb_refresh(tsdb *db);

/* Name of the SIMD kernel set picked at runtime: "avx512", "avx2" or "scalar"; in a
 * portable build (`make dist`) followed by the CPU level of the codecs: "avx2, codecs x86-64-v3". */
const char *tsdb_simd_level(void);

/* sizeof each public struct as this library was compiled, 0 for an unknown kind. For bindings that lay out the
 * structs themselves (client/java-embedded): they compare these with their own layouts when they load the library
 * and refuse a library built from other headers, instead of reading or writing past the end of a struct. */
typedef enum tsdb_struct_kind {
    TSDB_STRUCT_OPTIONS = 0,
    TSDB_STRUCT_VALUES = 1,
    TSDB_STRUCT_BUCKET = 2,
    TSDB_STRUCT_POINTS = 3,
    TSDB_STRUCT_GROUP = 4,
    TSDB_STRUCT_QUERY_OPTS = 5,
    TSDB_STRUCT_QUERY_STATS = 6,
    TSDB_STRUCT_STATS = 7,
    TSDB_STRUCT_PART_INFO = 8,
    TSDB_STRUCT_SPREAD_BUCKET = 9,
    TSDB_STRUCT_TWA_OPTS = 10,
    TSDB_STRUCT_TWA_BUCKET = 11,
    TSDB_STRUCT_MULTI_QUERY = 12,
    TSDB_STRUCT_SERIES_RESULT = 13,
    TSDB_STRUCT_MULTI_OPTS = 14,
    TSDB_STRUCT_LATEST = 15,
    TSDB_STRUCT_LATEST_OPTS = 16,
    TSDB_STRUCT_VALUE_FILTER = 17,
    TSDB_STRUCT_FIRST_LAST_BUCKET = 18,
    TSDB_STRUCT_RESAMPLE_OPTS = 19,
    TSDB_STRUCT_FEED_CURSOR = 20,
    TSDB_STRUCT_FEED_OPTS = 21,
    TSDB_STRUCT_FEED_EVENT = 22,
    TSDB_STRUCT_FEED_OPTIONS = 23,
    TSDB_STRUCT_FEED_INFO = 24,
    TSDB_STRUCT_FEED_SLOT_SPEC = 25,
    TSDB_STRUCT_FEED_SLOT_VOL_INFO = 26,
    TSDB_STRUCT_FEED_SLOT_INFO = 27,
} tsdb_struct_kind;
size_t tsdb_struct_size(int kind);

/* Raised with every incompatible change of a public struct's layout or of a function's signature, which a size
 * check misses (tsdb_series_result kept its size when its series became 64 bits). Bindings compare it with the
 * number they were written for when they load the library and refuse another.
 *
 * History:
 *  10: tsdb_query_opts.filter (the struct grows, and tsdb_multi_query with it, which also gains resample),
 *      tsdb_query_first_last, _group, _bounds, tsdb_query_resample, two more kinds of tsdb_query_multi
 *   9: opt-in lossy compression query error bounds (tsdb_query_stats grows to 128 bytes:
 *      max_abs_error, max_rel_error, lossy_flags + pad, rows_from_summary, granules_from_summary),
 *      tsdb_query_opts.flags, tsdb_twa_opts.flags, tsdb_series_create_lossy_history,
 *      tsdb_series_set_lossy_multi, tsdb_series_set_summary / summary rules
 *   8: v0.12.0: duplicate-by-default timestamps, TSDB_SERIES_UNIQUE_TS, TSDB_COUNTER,
 *      tsdb_series_create_ex, tsdb_series_flags, tsdb_counter_add/_batch/_total
 *   7: tsdb_latest, tsdb_latest_stats and tsdb_get_latest_stats (design-latest.md; the bindings call them)
 *   6: tenants (tsdb_options.stats_recompute_s, stats_resident_s, tenants, ntenants;
 *      tsdb_volume_stats.stats_tmap_bytes; design-stats.md steps 3-4)
 *   5: the latest table (tsdb_options.latest_cache; design-latest.md)
 *   4: statistics (tsdb_options.stats and stats_sweep_mb_s; design-stats.md steps 1-2)
 *   3: tsdb_options.insert_zstd_level (the struct grows by 8)
 *   2: tsdb_options.pin_index (in what was padding) */
#define TSDB_ABI_VERSION 10
int tsdb_abi_version(void);

/* ---- storage domains and their health (docs/ha.md 15.2) ----
 * A domain is what fails together (an NFS superblock, in the expected topology one export of one pool).
 * tsdb_health_open starts a monitor thread; every domain added gets a probe thread that reads 4 KiB with O_DIRECT
 * from <dir>/PROBE every second and writes and fdatasyncs 4 KiB to <dir>/PROBE.<node> every 5 s. Probes may hang
 * for as long as the server is away; nothing else of the process waits for them. States: UP, DEGRADED (slow, nothing
 * refused), DOWN (a probe outstanding for down_ms, or three failures in a row), RECOVERING (write probes good for
 * recover_ms). ENOSPC or EDQUOT sets `full` and does not take the domain down. Zero fields of the options take the
 * defaults named below. */
enum { TSDB_DOM_UP = 0, TSDB_DOM_DEGRADED = 1, TSDB_DOM_DOWN = 2, TSDB_DOM_RECOVERING = 3 };
typedef struct tsdb_health tsdb_health;
typedef struct tsdb_health_options {
    int down_ms;          /* 10000: a probe outstanding this long takes the domain DOWN */
    int read_every_ms;    /* 1000 */
    int write_every_ms;   /* 5000 */
    int recover_ms;       /* 10000: write probes good for this long leave DOWN (flap_recover_ms when it flaps) */
    int fast_ms;          /* 1000: a good write probe takes at most this */
    int spawn_ms;         /* 60000: a stuck probe thread gets a second one beside it after this */
    int degraded_min_ms;  /* 500: the floor of the DEGRADED threshold (10 x the baseline above it) */
    int degraded_window_ms; /* 60000: the window of write probes whose slowest decides */
    int degraded_exit_ms; /* 120000: under the threshold this long leaves DEGRADED */
    int read_only;        /* nonzero: no write probe (a follower), and nothing is created */
    int auto_up;          /* nonzero: RECOVERING goes to UP at once; else the owner calls tsdb_health_set_up */
    const char *node;     /* names PROBE.<node>; default host-pid */
    /* Called from the monitor or a probe thread after every state change, with no lock held; it must not block. */
    void (*on_change)(void *ctx, int domain, int old_state, int new_state);
    void *ctx;
    /* appended after 0.10.0: the fields above keep their offsets */
    int flap_recover_ms;  /* 60000: the same after a third DOWN within ten minutes (never below recover_ms) */
} tsdb_health_options;
typedef struct tsdb_domain_info {
    const char *name, *dir; /* valid until tsdb_health_close */
    int state;
    int64_t since_ms; /* Unix ms of the last state change */
    int64_t age_ms;   /* time in this state */
    uint64_t outage_id; /* counts the outages (times the domain went DOWN from UP or DEGRADED) */
    int full;         /* the last write probe met ENOSPC or EDQUOT */
    int read_ms, write_ms; /* the last probes' latencies */
    uint64_t probes_ok, probes_err;
    int threads;      /* probe threads alive (2 while one is stuck for long) */
    int64_t stuck_ms; /* age of the oldest probe in flight, 0 if none */
} tsdb_domain_info;
tsdb_health *tsdb_health_open(const tsdb_health_options *opts);
int tsdb_health_add_domain(tsdb_health *h, const char *name, const char *dir); /* its index, or an error */
int tsdb_health_domains(tsdb_health *h);
int tsdb_health_info(tsdb_health *h, int domain, tsdb_domain_info *out);
int tsdb_health_state(tsdb_health *h, int domain); /* TSDB_DOM_*, -1 for an unknown domain */
void tsdb_health_probe_now(tsdb_health *h, int domain); /* after an EIO or ETIMEDOUT from the engine */
void tsdb_health_set_up(tsdb_health *h, int domain);    /* RECOVERING -> UP: every volume of it is recovered */
void tsdb_health_close(tsdb_health *h);

#ifdef __cplusplus
}
#endif

#endif
