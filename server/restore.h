/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Disaster-recovery cluster restore-data (v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Two coordinated halves:
 *   1. Raft leader orchestrator (`restore_admin`, `restore_status_admin`, `restore_duty`, `restore_on_vmsg`,
 *      `restore_on_applied`):
 *      - Refuses unless the cluster is newly initialised with 0 volumes and no backup/restore is active.
 *      - Verifies the backup offline via `bks_verify()` on a background thread before proposing anything.
 *      - Decodes `meta.snap` (`meta_snapshot_decode`), verifies fresh cluster identity (source UUID != local UUID).
 *      - Commits `META_OP_RESTORE_BEGIN`, imports users (`META_OP_USER_PUT`, keeping existing init superuser on any
 *        name clash), restores each volume (`META_OP_VOLUME_RESTORE`, preserving number & name, fresh placement,
 *        `gc_suspended = 1`), imports name slots (`META_OP_SLOT_HOME`).
 *      - Dispatches `CL_VOLCMD_RESTORE` to each restored volume's `rep[0]` (resumed across restarts/failovers until
 *        every volume is installed and leading at epoch 1), then commits `META_OP_RESTORE_END`.
 *   2. Volume image builder & install on each restored volume's `rep[0]` (`restore_install_vol`):
 *      - Builds `<root>/v<N>.snap/` from the verified backup (`v<N>.<xxh64>.man`, content-keyed files).
 *      - Replays WAL tail up to P, renews `FEED`/`FEEDSLOTS` if present (`feed_dir_new_id` + `FNO_BELT`), rebases
 *        part `wal_seq` below epoch 1, raises `FNO` strictly past every log/block number present in the image,
 *        writes fresh format-2 `RSTATE`, writes `SNAPMAN`, and installs via R4's `snap_install` (writes `REPL`
 *        with the new `rid`, gen 0, fence 0, led 0, floor P, writes `SNAPDONE` last, swaps `v<N>.snap -> v<N>`).
 *      - Calls extensible `restore_ec_hook` when `.ec` objects are present (returns `TSDB_ERR_INVALID` when NULL
 *        until `p3-renc` lands).
 *
 * Mutants (gated on TSDB_TEST_HOOKS; TSDB_RESTORE_MUTANT=NAME):
 *   - restorekeepuuid:    overwrites cluster UUID with source cluster UUID after restore (caught by old-peer refusal)
 *   - restorenogcsuspend: clears gc_suspended on restored volumes (caught by gc_suspended check)
 *   - restorefnolow:      does not raise FNO past restored numbers (caught by FNO / post-restore write check)
 *   - restoreresumenewest: a restore resumed from the local RESTORE file takes the newest backup, not its own (restore2)
 *   - rencnosum:          corrupts encoded chunk sums in .ec records during restore (caught by first EC read)
 */
#ifndef TSDB_RESTORE_H
#define TSDB_RESTORE_H

#include <stddef.h>
#include <stdint.h>

#include "cluster.h"
#include "meta.h"

struct snap_ident;
struct bks_vol_man;

/* Overall restore state reported by CLUSTER_OP_RESTORE_STATUS (op 34). */
enum restore_state {
    RESTORE_ST_IDLE = 0,
    RESTORE_ST_VERIFYING = 1,
    RESTORE_ST_COMMITTING = 2,
    RESTORE_ST_INSTALLING = 3,
    RESTORE_ST_FINISHING = 4,
    RESTORE_ST_DONE = 5,
    RESTORE_ST_FAILED = 6,
};

/* Per-volume restore state reported by CLUSTER_OP_RESTORE_STATUS (op 34). */
enum restore_vol_state {
    RESTORE_VOL_PENDING = 0,
    RESTORE_VOL_INSTALLING = 1,
    RESTORE_VOL_OPENING = 2,
    RESTORE_VOL_READY = 3,
    RESTORE_VOL_FAILED = 4,
};

/* Redundancy override mode in CLUSTER_OP_RESTORE (op 33). */
enum restore_red_override {
    RESTORE_RED_KEEP = 0,     /* preserve each volume's redundancy from backup meta.snap */
    RESTORE_RED_REPLICAS = 1, /* override all volumes to replicas=N */
    RESTORE_RED_EC = 2,       /* override all volumes to ec=K+M */
};

struct cluster_restore_req {
    char dir[META_BACKUP_DIR_MAX];
    uint8_t has_uuid;
    uint8_t cluster_uuid[16];
    uint64_t backup_id; /* 0: latest complete backup in dir */
    uint8_t red_override;
    uint32_t replicas;
    uint8_t ec_k;
    uint8_t ec_m;
    uint32_t flags;
};

struct cluster_restore_vol_status {
    uint32_t number;
    char name[META_NAME_MAX];
    uint32_t leader;
    uint8_t vstate; /* enum restore_vol_state */
    uint64_t p;
    int32_t err;
};

struct cluster_restore_status {
    uint8_t state; /* enum restore_state */
    uint8_t from_uuid[16];
    uint64_t backup_id;
    int32_t err_code;
    char err[256];
    uint32_t nvols;
    struct cluster_restore_vol_status *vols;
};

/* Wire codecs for CLUSTER_OP_RESTORE (33) and CLUSTER_OP_RESTORE_STATUS (34). */
size_t cluster_restore_encode(const struct cluster_restore_req *req, uint8_t *out, size_t cap);
int cluster_restore_decode(const uint8_t *p, size_t n, struct cluster_restore_req *out);
int cluster_restore_status_decode(const uint8_t *p, size_t n, struct cluster_restore_status *out);
void cluster_restore_status_free(struct cluster_restore_status *st);

const char *restore_state_name(uint8_t st);
const char *restore_vol_state_name(uint8_t vst);

/* Extensible EC object restore hook (registered by p3-renc when present).
 * Called inside restore_install_vol() when `vm->nobjs > 0`, with the backup root path, volume manifest,
 * staging directory (`v<N>.restore.tmp`), target volume identity, and error buffer.
 * When NULL, restore_install_vol() returns TSDB_ERR_INVALID ("EC object restore requires p3-renc"). */
typedef int (*restore_ec_hook_fn)(const char *backup_root, const struct bks_vol_man *vm, const char *stage_dir,
                                  uint32_t volume, const struct snap_ident *id, char *err, size_t err_cap);
void restore_set_ec_hook(restore_ec_hook_fn fn);

/* Builds `<root>/v<N>.snap/` from the verified backup at `backup_dir` (source cluster `from_uuid`, `backup_id`)
 * and installs it through R4's `snap_install(root, volume, staged, id, NULL)`.
 * Called on `rep[0]` from inside `cvol_install`'s callback (no cluster/manager lock held).
 * Returns 0 on success or negative TSDB_ERR_* with a diagnostic in `err`. */
int restore_install_vol(const char *root, uint32_t volume, const char *backup_dir, const uint8_t from_uuid[16],
                        uint64_t backup_id, const struct snap_ident *id, char *err, size_t err_cap);

/* Cluster-thread entry points (server/cluster.c). */
void restore_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void restore_status_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void restore_duty(uint64_t now);
void restore_on_vmsg(uint32_t from, const struct cluster_vmsg *m);
void restore_on_applied(const struct meta_state *sm, uint8_t prev_restore_active);
void restore_stop(void);

/* Mutant parser & query (active only when built with TSDB_TEST_HOOKS). */
enum restore_mutant {
    RESTORE_MUT_NONE = 0,
    RESTORE_MUT_KEEPUUID = 1,    /* restorekeepuuid */
    RESTORE_MUT_NOGCSUSPEND = 2, /* restorenogcsuspend */
    RESTORE_MUT_FNOLOW = 3,      /* restorefnolow */
    RESTORE_MUT_RENCNOSUM = 4,   /* rencnosum */
    RESTORE_MUT_RESUMENEWEST = 5, /* restoreresumenewest */
    RESTORE_MUT_NOCLOCK = 6,      /* restorenoclock */
};
int restore_mutant_get(void);
#ifdef TSDB_TEST_HOOKS
const char *restore_renc_stall_file(void);
int restore_test_copy_verified_fd(int sfd, int dst_dfd, const char *dst_name, uint64_t want_size, uint64_t want_xxh,
                                  bool skip_fstat, char *err, size_t err_cap);
#endif

#endif
