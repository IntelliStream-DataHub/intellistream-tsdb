/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Raft-leader cluster backup orchestrator (v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Drives CLUSTER_OP_BACKUP (31) and CLUSTER_OP_BACKUP_STATUS (32), coordinates per-volume cuts and
 * background copies across volume leaders (CL_VOLCMD_BACKUP / CL_VMSG_BACKUP_PIN / CL_VMSG_BACKUP_RESULT),
 * resumes automatically across Raft leader changes by inspecting committed meta_state and backups/<id>/v<N>.<xxh64>.man,
 * expires stale backup pins, writes meta.snap and MANIFEST LAST before committing META_OP_BACKUP_DONE, and
 * exports cluster backup metrics.
 */
#ifndef TSDB_CBACKUP_H
#define TSDB_CBACKUP_H

#include <stddef.h>
#include <stdint.h>

#include "meta.h"

#define CBACKUP_DEFAULT_WAIT_S 3600u
#define CBACKUP_PIN_MAX_S 86400u /* 1 day (E42) */
#define CBACKUP_MAX_ATTEMPTS 3u

enum cbackup_vol_state {
    CBACKUP_VOL_PENDING = 0,
    CBACKUP_VOL_COPYING = 1,
    CBACKUP_VOL_DONE = 2,
    CBACKUP_VOL_FAILED = 3,
};

struct cbackup_vol_status {
    uint32_t volume;
    uint8_t state; /* enum cbackup_vol_state */
    uint32_t node; /* assigned worker node (0 if pending/none) */
    uint32_t attempts;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
    uint64_t pin_pos;
};

struct cbackup_status {
    uint64_t active_id; /* 0 when no backup is running */
    uint64_t started_ms;
    uint32_t wait_s;
    char dir[META_BACKUP_DIR_MAX];
    uint64_t last_backup_id;
    uint64_t last_backup_ms;
    uint64_t last_abort_id;
    char last_abort_reason[META_BACKUP_REASON_MAX];
    uint64_t total_bytes_copied;
    uint32_t nvols;
    struct cbackup_vol_status *vols;
};

/* Wire encode/decode for CLUSTER_OP_BACKUP (31) and CLUSTER_OP_BACKUP_STATUS (32). */
size_t cbackup_req_encode(const char *dir, uint32_t wait_s, const uint32_t *vols, uint32_t nvols, uint8_t *out,
                          size_t cap);
int cbackup_req_decode(const uint8_t *p, size_t n, char dir[META_BACKUP_DIR_MAX], uint32_t *wait_s, uint32_t **vols_out,
                       uint32_t *nvols_out);
int cbackup_start_reply_decode(const uint8_t *p, size_t n, uint64_t *id_out);
int cbackup_status_decode(const uint8_t *p, size_t n, struct cbackup_status *out);
void cbackup_status_free(struct cbackup_status *st);

/* Lifecycle and Raft-leader cluster thread hooks (called by server/cluster.c). */
struct cluster_vmsg;
void cbackup_start(void);
void cbackup_stop(void);
void cbackup_admin_start(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void cbackup_admin_status(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void cbackup_admin_abort(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void cbackup_duty(uint64_t now);
void cbackup_on_role(void); /* on every change of the Raft role or term */
void cbackup_quit_role(void); /* the cluster thread has ended (before cbackup_stop) */
void cbackup_on_vmsg(uint32_t from, const struct cluster_vmsg *m);

#ifdef TSDB_TEST_HOOKS
/* Called by the finalizer's thread when all is checked, right before it decides whether it still may write MANIFEST
 * (tests/test_cbackup.c holds it there). */
extern void (*cbackup_test_pre_manifest)(void);
#endif

/* Lock-free metrics snapshot for /metrics (server/tsdbd.c). */
struct cbackup_metrics {
    uint64_t last_complete_seconds; /* unix timestamp s of last complete backup, 0 if none */
    uint64_t bytes_total;           /* total bytes copied across backups on this Raft leader */
    uint64_t volumes_failed_total;  /* volume backup failures/timeouts on this Raft leader */
};
void cbackup_metrics_get(struct cbackup_metrics *out);

#endif
