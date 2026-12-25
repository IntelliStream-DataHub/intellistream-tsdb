/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Server-side background backup copy worker (v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * One worker per tsdbd (`backup_max` = 1 volume at a time, paced by a `backup_mb_s` token bucket,
 * default 100 MiB/s; never blocks driver, peerlink, or cluster threads).
 *
 * For each queued volume cut (produced by `bk_cut()`):
 *   1. Copies all non-.ec cut files via `bks_put_file_at` (incremental dedup by content key `<xxh64>-<size>`,
 *      never by filename).
 *   2. For each `.ec` part in the cut: skips if `objects/<oid_hex>.part` already exists with matching verified
 *      size and checksum; otherwise decodes the object through R6/R8's `chunk_source` / `chunk_read_range`
 *      (allowing degraded reads when <= m stripe positions are down), verifying every cell sum against the
 *      object record's encode-time sums, verifying `object_xxh64`, and running full `.part` checksum
 *      verification before publishing `objects/<oid_hex>.part`.
 *   3. Atomically writes `backups/<id>/v<N>.<xxh64>.man`.
 *   4. Calls `bk_release()` on the live volume's cut directory (on both success and failure/cancel so cuts
 *      never leak).
 *   5. Reports completion or exact error via the job's callback (with no bkcopy lock held).
 *
 * Damage is never silent: any read error, missing shard beyond m, or checksum mismatch fails the volume's
 * backup immediately with a clear error message.
 */
#ifndef TSDB_BKCOPY_H
#define TSDB_BKCOPY_H

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "../src/bkstore.h"
#include "../src/chunk.h"

#define BKCOPY_DEFAULT_MB_S 100u
#define BKCOPY_DEFAULT_MAX 1u

struct bkcopy;
struct ec_record;

/* Provider that opens a `chunk_source` for one `.ec` object (works with both R6 `chunk_backend`
 * and R8 cluster `chunkpeer` stripe groups). */
struct bkcopy_chunk_ops {
    int (*open_source)(void *ctx, uint32_t volume, const uint8_t vuuid[16], const struct ec_record *rec,
                       const chunk_geom *g, chunk_source *src_out, void **handle_out);
    void (*close_source)(void *ctx, void *handle);
    void *ctx;
};

/* Built-in adapter over a local R6 `chunk_backend` (`chunk_obj_open_pos` + `chunk_obj_source`). */
void bkcopy_chunk_ops_backend(chunk_backend *be, struct bkcopy_chunk_ops *out);

struct bkcopy_cfg {
    uint32_t backup_mb_s; /* token bucket rate in MiB/s (0: default BKCOPY_DEFAULT_MB_S = 100) */
    uint32_t backup_max;  /* concurrent volume copies (0 or >1: clamped to 1 volume at a time) */
    bool unpaced;         /* true: disable token bucket pacing (tests/benchmarks) */
};

struct bkcopy_result {
    uint64_t job_id;
    int status; /* 0 on success, negative TSDB_ERR_* on failure/cancel */
    uint64_t backup_id;
    int64_t volume;
    struct bks_man_vol vol_man;  /* populated on success (for bks_write_manifest) */
    struct bks_copy_stats stats; /* copied/skipped files, objects, bytes */
    char err[256];               /* clear diagnostic when status != 0 */
};

typedef void (*bkcopy_done_fn)(void *ctx, const struct bkcopy_result *res);

struct bkcopy_job {
    bks_store *store;            /* target store (caller keeps open until job completes) */
    uint64_t backup_id;
    char vol_dir[PATH_MAX];      /* live volume dir for bk_release(); empty skips auto-release */
    char cut_dir[PATH_MAX];      /* cut dir from bk_cut() */
    bool cluster_ec;             /* true on cluster EC volumes (allows non-zero ppos/stripe_version/positions) */
    bool has_chunk_ops;          /* true if chunk_ops is configured for EC object decode */
    struct bkcopy_chunk_ops chunk_ops;
    bkcopy_done_fn done;         /* optional callback invoked on worker thread with no bkcopy lock held */
    void *done_ctx;
};

struct bkcopy_stats {
    uint64_t jobs_done;
    uint64_t jobs_failed;
    uint64_t files_copied;
    uint64_t files_skipped;
    uint64_t objects_copied;
    uint64_t objects_skipped;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
    uint64_t pace_wait_ns;
    uint64_t pace_waits; /* waits for the rate that were begun; a job told to stop begins none */
    uint32_t active;
    uint32_t queued;
    uint32_t backup_mb_s;
};

int bkcopy_create(const struct bkcopy_cfg *cfg, struct bkcopy **out);
void bkcopy_destroy(struct bkcopy *bc);

/* Thread-safe dynamic rate update (0 restores default BKCOPY_DEFAULT_MB_S). */
void bkcopy_set_rate_mb_s(struct bkcopy *bc, uint32_t mb_s);

/* Non-blocking job submission: enqueues the volume copy and returns immediately (0 or negative TSDB_ERR_*). */
int bkcopy_submit(struct bkcopy *bc, const struct bkcopy_job *job, uint64_t *job_id_out);

/* Cancels a queued or active job (wakes any token-bucket wait immediately). */
int bkcopy_cancel(struct bkcopy *bc, uint64_t job_id);

/* Blocks until `job_id` (or all submitted jobs) finishes. */
int bkcopy_wait(struct bkcopy *bc, uint64_t job_id);
void bkcopy_wait_all(struct bkcopy *bc);

void bkcopy_stats(struct bkcopy *bc, struct bkcopy_stats *out);

/* Live progress of the ACTIVE job `job_id`: bytes through the pacer so far and the number of pacer calls (a file that
 * moves no bytes counts too, so a long run of skips is progress). 0 when it is the active job; -1 (zeros) when it is
 * queued, finished or unknown. Takes the bkcopy lock only (a leaf below cvol's BK.mu). */
#ifdef TSDB_TEST_HOOKS
/* Tests: every pacer call sleeps 2 s while the file `path` exists (empty path: off). */
void bkcopy_test_slow_file(const char *path);
#endif
int bkcopy_progress(struct bkcopy *bc, uint64_t job_id, uint64_t *bytes, uint64_t *ticks);

/* Synchronous EC object decode helper using `chunk_ops` + `chunk_read_range` (verifies cell sums and
 * `rec->object_xxh64`, writes `rec->object_len` bytes to `out_fd`). Suitable as `bks_obj_decode_fn`. */
struct bkcopy_decode_ctx {
    const struct bkcopy_chunk_ops *chunk_ops;
    uint32_t volume;
    uint8_t vuuid[16];
    bks_pace_fn pace;
    void *pace_ctx;
    char *err_buf;
    size_t err_cap;
};

int bkcopy_decode_ec_cb(void *ctx, const char *cut_dir, const struct bk_cut_file *ec_file, const struct ec_record *rec,
                        int out_fd);

#endif
