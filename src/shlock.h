/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Shared NFS mode storage fencing, LOCK slots/ledger, CLAIM file, epoch-named MANIFEST.<E>,
 * and local volumes.cache (docs/design-ha-modes.md §5.4–§6, docs/ha.md §2–§4).
 *
 * Safety rests on the storage lock and epochs (G1, G2), never on the metadata group or a clock:
 *  - Whole-file OFD write lock (F_OFD_SETLK) on <vol>/LOCK (never F_GETLK, never dup of a locked fd).
 *  - Chained OFD write locks on SERIES, STATES, CLASSES, RETENTION, and active WAL segment.
 *  - Strict alternation between 4 KiB owner slots at offsets 0 and 4096.
 *  - Dual 256 MiB sparse ledger regions at 1 MiB and 257 MiB with checksummed checkpoints and records.
 *  - Abandon poisons every grant fd via dup2() from a read-only pipe end (D7, F5), never close() until drained.
 *  - CLAIM file (<vol>/CLAIM, 4 KiB) carries higher-epoch news with an advancing poll counter for isolated owners.
 *  - Local volumes.cache (<state-dir>/volumes.cache) records highest epoch seen per volume (M4).
 */
#ifndef TSDB_SHLOCK_H
#define TSDB_SHLOCK_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdatomic.h>
#include <pthread.h>

#define SHLOCK_SLOT_BYTES   4096u
#define SHLOCK_REGION_A_OFF (1ULL << 20)
#define SHLOCK_REGION_B_OFF ((1ULL << 20) + (256ULL << 20))
#define SHLOCK_REGION_SIZE  (256ULL << 20)
#define SHLOCK_CLAIM_BYTES  4096u
#define SHLOCK_EPOCH_LIMIT  ((1ULL << 24) - 1ULL)
#define SHLOCK_ERR_STALE_EPOCH (-200) /* G2 refused: storage or volumes.cache holds an epoch >= grant_epoch */

enum shlock_slot_state {
    SHLOCK_STATE_NONE       = 0,
    SHLOCK_STATE_RECOVERING = 1,
    SHLOCK_STATE_OWNED      = 2,
    SHLOCK_STATE_HANDOFF    = 3,
    SHLOCK_STATE_RELEASED   = 4,
};

enum shlock_ledger_kind {
    SHLED_EPOCH     = 1,
    SHLED_SEG       = 2,
    SHLED_COMMIT    = 3,
    SHLED_FLUSHED   = 4,
    SHLED_MERGE     = 5,
    SHLED_DROP      = 6,
    SHLED_PURGE     = 7,
    SHLED_RETENTION = 8,
};

enum shlock_chain_kind {
    SHFD_SERIES    = 0,
    SHFD_STATES    = 1,
    SHFD_CLASSES   = 2,
    SHFD_RETENTION = 3,
    SHFD_WAL       = 4,
    SHFD_COUNT     = 5,
};

/* Durable storage positions for rollback detection (matches struct meta_positions). */
struct shlock_pos {
    uint64_t wal_seg;
    uint64_t wal_off;
    uint64_t ledger_gen;
    uint64_t ledger_off;
    uint64_t series_len;
    uint64_t states_len;
    uint64_t classes_len;
    uint64_t retention_len;
};

/* Owner slot record stored at offset 0 or 4096 of <vol>/LOCK. */
struct shlock_slot {
    uint8_t uuid[16];
    uint64_t epoch;
    uint32_t node_id;
    uint32_t state;
    uint32_t handoff_to;
    uint64_t pid;
    uint64_t heartbeat_ctr;
    char advertise[128];
};

/* <vol>/CLAIM 4 KiB record written by a refused claimant (M5, §5.5). */
struct shlock_claim_rec {
    uint8_t uuid[16];
    uint64_t granted_epoch;
    uint32_t node_id;
    uint64_t meta_index;
    uint64_t poll_ctr;
    uint8_t withdrawn;
};

struct shlock_grant {
    int lockfd;
    int dirfd;
    int chain_fd[SHFD_COUNT];
    int poison_fd;
    char dir[4096];
    pthread_mutex_t mu; /* leaf ledger_lock */
    uint8_t uuid[16];
    uint64_t epoch;
    uint32_t node_id;
    char advertise[128];
    int active_slot;
    int active_region;
    uint64_t ledger_gen;
    uint64_t ledger_off;
    uint64_t heartbeat_ctr;
    uint64_t wm_gen;
    int64_t dropped_before;
    uint32_t series_reserved;
    uint32_t states_reserved;
    struct shlock_pos pos;
    atomic_uint_fast64_t fence_gen;
    union {
        atomic_bool fenced;
        uint64_t fenced_word_;
    };
    union {
        atomic_int ref;
        uint64_t ref_word_;
    };
    uint32_t lease_ms;
    bool owned_live; /* true once shlock_claim finishes: enforces F4 ack-gate continuity on subsequent LOCK writes */
    atomic_uint_fast64_t last_fenced_done_ns;
    atomic_uint_fast64_t last_completed_send_ns; /* send_ns of a write whose fdatasync + ack-gate SUCCEEDED (M16) */
    atomic_uint_fast64_t lock_inflight_ns;       /* active LOCK pwrite/fdatasync start time, or 0 */
    atomic_uint_fast64_t wal_inflight_ns;        /* active WAL write/fdatasync start time, or 0 */
    /* Advancing CLAIM tracking across two read-backs (M5). */
    uint64_t last_claim_epoch;
    uint64_t last_claim_ctr;
    uint32_t last_claim_node;
    int claim_advances;
};

/* Initialize <dir>/LOCK with a valid slot 0 and checkpoint (gen 1, epoch 0) for `uuid`.
 * Idempotent if LOCK already carries the same uuid; returns TSDB_ERR_CORRUPT if it belongs to another uuid. */
int shlock_create(const char *dir, const uint8_t uuid[16]);

/* Open <dir>/LOCK without O_CREAT, take a non-blocking whole-file OFD write lock (F_OFD_SETLK), and verify `uuid`.
 * Returns 0 on success, TSDB_ERR_LOCKED if held by another open description, TSDB_ERR_NOTFOUND if LOCK is absent,
 * TSDB_ERR_CORRUPT if LOCK header/uuid is invalid, or TSDB_ERR_IO. */
int shlock_try_acquire(const char *dir, const uint8_t uuid[16], struct shlock_grant **out);

/* Read current slots, active ledger checkpoint, ledger tail, and file sizes under the held lock. */
int shlock_read_storage_state(struct shlock_grant *g, uint64_t *max_epoch_out, struct shlock_pos *pos_out,
                              uint64_t *wm_gen_out, int64_t *dropped_before_out);

/* Execute G2 check and claim `grant_epoch` under the held OFD lock:
 * - Refuses (SHLOCK_ERR_STALE_EPOCH, sets *highest_seen_out) if grant_epoch <= max(storage_epoch, vcache_epoch) or
 *   grant_epoch >= SHLOCK_EPOCH_LIMIT.
 * - Compares storage positions with `expected_pos` (if non-NULL) and sets *diverged_out = true on rollback.
 * - Writes {grant_epoch, RECOVERING}, appends SHLED_EPOCH, compacts ledger into the alternate region carrying
 *   reservations/watermark, writes MANIFEST.<E>, chains available dictionary/WAL fds, and writes {grant_epoch, OWNED}. */
int shlock_claim(struct shlock_grant *g, uint64_t grant_epoch, uint32_t node_id, const char *advertise,
                 uint64_t vcache_epoch, uint32_t series_res, uint32_t states_res, uint64_t wm_gen,
                 int64_t dropped_before, const struct shlock_pos *expected_pos, uint64_t *highest_seen_out,
                 bool *diverged_out);

/* Append a ledger record under ledger_lock (pwrite + fdatasync on LOCK). Compacts to the alternate region when
 * half full. On I/O error, poisons/abandons the grant and returns TSDB_ERR_IO. */
int shlock_ledger_append(struct shlock_grant *g, uint32_t kind, const void *payload, uint32_t len);

/* Compact ledger into the alternate region (checkpoint + fdatasync + switch). */
int shlock_ledger_compact(struct shlock_grant *g);

/* Chain (open + OFD write lock) one dictionary or WAL file on the grant. */
int shlock_chain_fd(struct shlock_grant *g, enum shlock_chain_kind kind, const char *rel_name);

/* Write alternate owner slot with heartbeat_ctr + 1 and fdatasync. */
int shlock_heartbeat(struct shlock_grant *g);

/* M16/M24 read barrier: ensure a fenced write issued after `arrived_ns` (CLOCK_MONOTONIC ns) completed with 0. */
int shlock_read_barrier(struct shlock_grant *g, uint64_t arrived_ns);

/* M16/F4 ack gate continuity check. */
bool shlock_ack_ok(const struct shlock_grant *g, uint64_t send_ns, uint64_t done_ns, uint64_t fence_gen_before,
                   uint32_t lease_ms);

/* F6 RECHECK: read back both slots, active checkpoint, file lengths, and CLAIM file.
 * Returns 0 if ownership and tails are intact; TSDB_ERR_IO if fenced/rolled back/superseded on storage.
 * Sets *should_release = true if CLAIM shows a higher-epoch claimant actively polling across two read-backs. */
int shlock_recheck(struct shlock_grant *g, bool *should_release, struct shlock_claim_rec *claim_out);

/* Snapshot current durable positions of the volume (under g->mu). */
void shlock_get_pos(struct shlock_grant *g, struct shlock_pos *out);

/* Pure rollback check: true if `actual` is behind `expected` on ledger gen/off, dictionary lengths, or WAL pos. */
bool shlock_pos_rolled_back(const struct shlock_pos *actual, const struct shlock_pos *expected);

/* Clean release: compact ledger, write RELEASED/HANDOFF slot, then poison all grant fds. */
int shlock_release_clean(struct shlock_grant *g, uint32_t handoff_to);

/* Abandon (D7, F5): set fenced, bump fence_gen, dup2() read-only poison pipe over every grant fd. Safe to call twice. */
void shlock_abandon(struct shlock_grant *g);

/* Reference counting so shvol_read_barrier() can run without holding S.mu across NFS I/O. */
void shlock_get(struct shlock_grant *g);
void shlock_put(struct shlock_grant *g);

/* Close all fds (including poison fd) and free grant (prefer shlock_put). Call only after engine threads have drained. */
void shlock_free(struct shlock_grant *g);

/* Take non-blocking whole-file OFD write lock (F_OFD_SETLK) on an engine-owned open file descriptor (F1). */
int shlock_ofd_lock_fd(int fd);

/* F4/M16 WAL fenced I/O hooks: record send time & fence_gen before WAL write/sync, validate ack gate after sync. */
uint64_t shlock_begin_fenced_io(struct shlock_grant *g, uint64_t *fence_gen_out);
bool shlock_end_fenced_io(struct shlock_grant *g, uint64_t send_ns, uint64_t fence_gen_before);
void shlock_abort_fenced_io(struct shlock_grant *g);

/* Oldest active fenced I/O start timestamp (min of non-zero LOCK and WAL in-flight starts), or 0 if idle. */
uint64_t shlock_oldest_inflight_ns(const struct shlock_grant *g);

/* M24 clock gate fallback when --read-barrier off: true iff last fenced write completed within lease - margin. */
bool shlock_clock_gate_ok(const struct shlock_grant *g, uint32_t lease_ms);

/* <vol>/CLAIM helpers (4 KiB checksummed record). */
int shlock_claim_write(const char *dir, const struct shlock_claim_rec *rec);
int shlock_claim_read(const char *dir, struct shlock_claim_rec *rec);

/* Epoch-named MANIFEST.<E> write (D10: no ftruncate, pwrite at 0 + fdatasync + parent dir fsync). */
int shlock_manifest_write(const char *dir, uint64_t epoch, uint64_t gen);

/* Local <state-dir>/volumes.cache (M4, D36): highest epoch seen per volume. */
int shlock_vcache_get(const char *state_dir, uint32_t vol, uint64_t *epoch_out);
int shlock_vcache_raise(const char *state_dir, uint32_t vol, const uint8_t uuid[16], uint64_t epoch);

/* Create/prepare a shared-mode volume directory (<path>/META with volume=N, requires=nfs-ha + <path>/LOCK). */
int shlock_prepare_vol_dir(const char *path, uint32_t number, const uint8_t uuid[16], const uint8_t cluster_uuid[16]);

/* Auto-discover the longest nfs/nfs4 mountpoint holding `path` by scanning `mountinfo_path`
 * (NULL defaults to "/proc/self/mountinfo"). Returns 1 if `path` is on an NFS mount (writing
 * the unescaped mountpoint to `out`), else 0. Pure file read, no NFS I/O. */
int shlock_discover_nfs_mount(const char *path, const char *mountinfo_path, char *out, size_t outcap);

/* Engine integration: attach/detach grant to an engine's jr_commit ledger hook and OFD-lock/poison engine fds. */
struct eng;
int eng_shlock_attach(struct eng *db, struct shlock_grant *g);
void eng_shlock_detach(struct eng *db);
/* F5/D7 abort rule: fail-stop engine (hands_off=true) AND dup2-poison both grant and engine fds before eng_close. */
void eng_shlock_abandon(struct eng *db, struct shlock_grant *g);

#endif
