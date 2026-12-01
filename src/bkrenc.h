/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Settled EC object re-encoder for disaster-recovery restore and salvage
 * (v0.11.0 P3 `p3-renc`; docs/design-cluster-data.md §14.3, D20).
 *
 * Pure engine/library layer (zero server/ dependencies; builds with and without TSDB_EC).
 *
 * For each settled object in a backup volume manifest (`vm->objs[i]`):
 *   1. Opens `<backup_root>/objects/<oid_hex>.part` step-by-step with `O_NOFOLLOW` + `S_ISREG`.
 *   2. Verifies exact file size, whole-file `xxh64`, and full `.part` internal checksums
 *      (`bks_verify_part_fd`) before encoding a single byte.
 *   3. Normalizes `part_header.wal_seq = 0` (recomputing `part_footer.index_hash` in memory)
 *      when non-zero so Cluster A's epoch bits never block Cluster B's epoch-1 open.
 *   4. Encodes in one streaming pass via `ops->put_stream` (`chunk_encode_stream`) at the target
 *      volume's EC geometry (`k`, `m`) and puts ALL `k' + m` stripe positions at the target
 *      volume's epoch with fences (NO degraded puts).
 *   5. Verifies no TOCTOU change to source bytes and verifies target stripe group remained intact
 *      (`ops->verify_after`). Retries transient put/stripe errors with bounded backoff and a fresh
 *      random OID; if retries exhaust, fails cleanly so no partial image is ever installed.
 *   6. Atomically writes `<stage_dir>/<oe->name>` (`p<K>_<A>_<B>_<L>.ec`) with the exact source
 *      name, block range, encode-time chunk `sums`, `ppos`, `stripe_version`, and `positions = 0`,
 *      then self-verifies the written `.ec` file with `part_open_ec_at`.
 *
 * Uses a bounded window of objects in flight (default 4 workers) respecting cancellation.
 * Orphans left in chunk stores from a failed/retried attempt remain untouched while `gc_suspended == 1`
 * and are collected only after `volume gc resume`.
 */
#ifndef TSDB_BKRENC_H
#define TSDB_BKRENC_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "bkstore.h"
#include "chunk.h"
#include "ecpart.h"

/* Callback table decoupling src/bkrenc.c from server/chunkpeer (reusable by restore and salvage). */
struct bkrenc_ops {
    /* Ensures ALL k+m stripe positions are UP and hold the target volume's epoch fence.
     * Populates *k_out, *m_out, *epoch_out, *stripe_ver_out.
     * Returns 0 if every stripe position is UP/fenced, TSDB_ERR_UNAVAILABLE if any is down/unfenced
     * (degraded puts are never allowed), or a fatal negative TSDB_ERR_*. */
    int (*prepare)(void *ctx, unsigned *k_out, unsigned *m_out, uint64_t *epoch_out, uint64_t *stripe_ver_out);

    /* Encodes the object stream via chunk_encode_stream(g, src, ...) and puts ALL k'+m positions
     * at `epoch` with fences (no degraded puts). Writes `chunk_sums_total(g)` cell sums into `sums_out`. */
    int (*put_stream)(void *ctx, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch,
                      const chunk_put_src *src, uint64_t *sums_out);

    /* Verifies after put that ALL k+m stripe positions remain UP/fenced and `epoch` & `stripe_ver`
     * have not changed since `prepare`. Optional (NULL skips). */
    int (*verify_after)(void *ctx, uint64_t epoch, uint64_t stripe_ver);

    /* Optional cancellation predicate: returns non-zero when shutting down or cancelled. */
    int (*cancelled)(void *ctx);

    void *ctx;
};

struct bkrenc_cfg {
    unsigned max_inflight;  /* bounded worker concurrency (0 -> default 4; clamped to [1, 8]) */
    unsigned max_retries;   /* retries per object on transient failure (0 -> default 5) */
    unsigned retry_base_ms; /* initial backoff in ms (0 -> default 200; doubles, capped at 3200 ms) */
    bool cluster_ec;        /* true for cluster EC volumes (ppos & stripe_version admitted) */
#ifdef TSDB_TEST_HOOKS
    bool mut_nosum;         /* TSDB_RESTORE_MUTANT=rencnosum: corrupts encoded chunk sums in .ec record */
    const char *stall_file; /* optional TSDB_RESTORE_TEST=renc_stall_file=PATH: stalls before put */
#endif
};

struct bkrenc_stats {
    uint64_t objects_encoded;
    uint64_t bytes_encoded;
    uint64_t retries;
};

/* Re-encodes all settled objects in `vm->objs[0..vm->nobjs)` from `<backup_root>/objects/<oid>.part`
 * into the target volume's stripe group via `ops`, writing verified `.ec` files into `stage_dir`.
 * Returns 0 on success or negative TSDB_ERR_* with diagnostic in `err`. */
int bkrenc_restore_vol(const char *backup_root, const struct bks_vol_man *vm, const char *stage_dir,
                       const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                       struct bkrenc_stats *stats_out, char *err, size_t err_cap);

/* Re-encodes a single backup object `<backup_root>/objects/<oe->oid>.part` via `ops` at the target volume's
 * live EC geometry and epoch (NO degraded puts; ALL k'+m positions UP & fenced).
 * Verifies exact file size, whole-file xxh64, full `.part` checksums (`bks_verify_part_fd`), and TOCTOU.
 * When `keep_wal_seq` is true (live volume salvage), preserves `part_header.wal_seq` verbatim; when false,
 * normalizes `wal_seq = 0`.
 * On success, populates `*rec_out` (caller frees `rec_out->sums` via `ec_record_free`), `*nh_out`, `*nf_out`,
 * `*ib_out` (`*ilen_out + *tlen_out` bytes, caller frees `*ib_out`). */
int bkrenc_reencode_one(const char *backup_root, const struct bks_obj_entry *oe, bool keep_wal_seq,
                        const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                        ec_record *rec_out, part_header *nh_out, uint8_t **ib_out, size_t *ilen_out,
                        size_t *tlen_out, part_footer *nf_out, char *err, size_t err_cap);

#endif
