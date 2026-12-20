/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Opt-in store-and-forward offline write spool for the C client.
 *
 * Writes append without blocking on the network to a bounded in-memory ring and
 * spill in FIFO order to a CRC32C-framed local disk spool directory (`spool_dir`).
 * A background drainer thread connects to `nodes`, resolves series names on each
 * new connection (never relying on stale session state), and drains queued
 * writes in order (safe under tsdb's last-write-wins semantics).
 *
 * Thread safe: multiple threads may call tsdbc_spool_write*(), tsdbc_spool_set_filter(),
 * tsdbc_spool_flush() and tsdbc_spool_stats_get() concurrently on one tsdbc_spool.
 */
#ifndef TSDB_SPOOL_H
#define TSDB_SPOOL_H

#include "tsdb_client.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tsdbc_spool tsdbc_spool;

/* Policy when total queued bytes (in-memory ring + disk spool) would exceed max_bytes. */
enum {
    TSDBC_SPOOL_DROP_OLDEST = 0, /* drop oldest queued records so writes never block */
    TSDBC_SPOOL_BLOCK = 1,       /* block writers until the drainer frees space or close() is called */
};

/* Default limits used when the corresponding option field is 0. */
#define TSDBC_SPOOL_DEFAULT_MAX_BYTES ((uint64_t)64 << 20)
#define TSDBC_SPOOL_DEFAULT_MEM_BYTES ((uint64_t)4 << 20)
#define TSDBC_SPOOL_DEFAULT_INITIAL_BACKOFF_MS 100
#define TSDBC_SPOOL_DEFAULT_MAX_BACKOFF_MS 10000
#define TSDBC_SPOOL_DEFAULT_RETRY_BUDGET_MS 2000

typedef struct tsdbc_spool_options {
    const char *spool_dir;  /* required: local directory for CRC32C-framed spool segments (created if missing) */
    uint64_t max_bytes;     /* max total queued bytes (memory + disk); 0 -> 64 MiB */
    uint64_t mem_bytes;     /* max in-memory ring bytes before spilling to disk; 0 -> min(4 MiB, max_bytes) */
    uint64_t segment_bytes; /* target on-disk segment file size; 0 -> auto */
    int no_mem;             /* nonzero: 0-byte memory ring (spill every write directly to disk) */
    int full_policy;        /* TSDBC_SPOOL_DROP_OLDEST (default) or TSDBC_SPOOL_BLOCK */
    int fsync;              /* nonzero: fsync every disk append (combine with no_mem=1 for per-write crash
                             * durability; otherwise writes stay in the memory ring until spilled or close()).
                             * Segment rotation, cursor checkpoints, and close() always fsync; a failed fsync
                             * stops the spool (stats.failed) until it is reopened. */
    int initial_backoff_ms; /* reconnect/retry initial backoff in ms; 0 -> 100 ms */
    int max_backoff_ms;     /* reconnect/retry maximum backoff in ms; 0 -> 10000 ms */
    int retry_budget_ms;    /* per-request retry budget on drainer conn; 0 -> 2000 ms, <0 -> 0 (off) */
    int compression;        /* zstd compression level for on-disk spool frames/batches and drained inserts
                             * (-1 by default; 0 disables compression on disk and on the wire) */
    int compression_set;    /* nonzero: use `compression` as given (including 0); 0: default level -1 */
    tsdbc_options connect;  /* auth, connect_ms, require_auth, rdma, etc. */
} tsdbc_spool_options;

typedef struct tsdbc_spool_stats {
    uint64_t queued_records;   /* records currently buffered (memory + disk) awaiting server acknowledgement */
    uint64_t queued_bytes;     /* framed bytes currently buffered (memory + disk) */
    uint64_t mem_bytes;        /* framed bytes currently in the in-memory ring */
    uint64_t disk_bytes;       /* unread framed bytes currently on disk */
    uint64_t disk_segments;    /* on-disk segment files currently present */
    uint64_t drained_records;  /* records acknowledged by the server since open */
    uint64_t drained_bytes;    /* framed bytes acknowledged by the server since open */
    uint64_t dropped_records;  /* records dropped by TSDBC_SPOOL_DROP_OLDEST */
    uint64_t dropped_bytes;    /* framed bytes dropped by TSDBC_SPOOL_DROP_OLDEST */
    uint64_t rejected_records; /* records permanently rejected by server (TSDB_ERR_DROPPED, TSDB_ERR_SUMMARIZED, or TSDB_ERR_INVALID);
                                * other server/network errors retry with backoff and appear in last_error */
    uint64_t corrupt_frames;   /* corrupt or truncated tail frames recovered on open */
    uint64_t reconnects;       /* successful connections established by the drainer */
    int connected;             /* nonzero if the drainer currently holds a live connection */
    int last_error;            /* last error code observed by the drainer (0 when healthy) */
    int failed;                /* nonzero: an fsync (or a segment write) failed; every write and flush answers
                                * TSDB_ERR_IO and nothing is sent until the spool is closed and opened again,
                                * which recovers from what is on disk (a retried fsync proves nothing) */
} tsdbc_spool_stats;

/* Initializes `o` with default values (caller still sets o->spool_dir). */
void tsdbc_spool_options_init(tsdbc_spool_options *o);

/* Opens (or recovers) a spool in o->spool_dir targeting `nodes` ("host:port" or comma-separated list).
 * Does not require any node to be reachable at open time. Acquires an exclusive lock on spool_dir/spool.lock
 * (fails with TSDB_ERR_LOCKED if another live spool holds the directory). */
int tsdbc_spool_open(const char *nodes, const tsdbc_spool_options *o, tsdbc_spool **out);

/* Enqueues `n` float32 samples for `series` (default volume). Returns immediately unless full_policy is
 * TSDBC_SPOOL_BLOCK and the spool is full. Validates arguments (n == 0 is a no-op; ts == TSDB_TS_MAX or
 * frame size > max_bytes returns TSDB_ERR_INVALID). */
int tsdbc_spool_write(tsdbc_spool *s, const char *series, const int64_t *ts, const float *values, size_t n);

/* Enqueues `n` typed samples (any tsdb_type, optional validity bitmap for nulls, optional volume `path`)
 * for `series`. */
int tsdbc_spool_write_values(tsdbc_spool *s, const char *series, const char *path, const int64_t *ts,
                             const tsdb_values *values, size_t n);

/* Registers (or updates) a per-series client-side deadband / swinging-door filter on the spool.
 * - Filters live on the open spool handle (re-register before the server becomes reachable after
 *   reopening if offline records remain, and call tsdbc_spool_flush() before changing or clearing a
 *   filter with queued records so older rows drain under the filter that produced them).
 * - Float32 and float64 writes to `series` are filtered BEFORE enqueueing; pending swinging-door
 *   points remain in memory until emitted, tsdbc_spool_flush(), or tsdbc_spool_close() (even with
 *   fsync=1 and no_mem=1).
 * - On connect (protocol 17+), the drainer automatically declares the filter on the server via
 *   tsdbc_series_create_lossy() (TSDB_LOSSY_TS_ALL for new series) or tsdbc_series_set_lossy()
 *   (from the first filtered timestamp for an existing lossless/coarser series; finer/different mode
 *   changes take effect from server now or later). Against a protocol < 17 server, rows are still
 *   inserted without declaring the filter (warning logged to stderr). Auth users need
 *   TSDB_RIGHT_RETENTION (plus create/write, and read for existing series); missing rights fail with
 *   TSDB_ERR_DENIED and are retried as transient errors.
 * - Passing cfg == NULL clears and flushes any existing filter for `series`. */
int tsdbc_spool_set_filter(tsdbc_spool *s, const char *series, const tsdb_filter_cfg *cfg);

/* Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).
 * timeout_ms < 0 waits without a time limit; timeout_ms >= 0 bounds the wait and returns TSDB_ERR_IO on timeout.
 * A 0 also means the spool's cursor is durable past those records: no later open sends them again, even after a
 * power loss. A flush that meets a close that began meanwhile answers TSDB_ERR_STOPPED (the close writes the
 * cursor). Records acknowledged without a flush may be sent again after a crash (at least once). */
int tsdbc_spool_flush(tsdbc_spool *s, int timeout_ms);

/* Reads a consistent snapshot of the spool's counters and connection state. */
int tsdbc_spool_stats_get(tsdbc_spool *s, tsdbc_spool_stats *out);

/* Stops accepting writes, spills any remaining in-memory ring records to disk with fsync, joins the
 * background drainer thread, writes the cursor checkpoint, releases spool.lock, and frees `s`. Returns 0 once
 * every record it accepted is durable on disk or delivered; TSDB_ERR_IO (or the spill's error) when a write or an
 * fsync failed before or during the close: records may be lost, and `s` is freed all the same. */
int tsdbc_spool_close(tsdbc_spool *s);

#ifdef __cplusplus
}
#endif

#endif
