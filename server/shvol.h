/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's shared NFS mode HA volume manager (docs/design-ha-modes.md §5.4–§6, N2–N7).
 *
 * Activated automatically alongside cluster_start() when the cluster deployment runs in
 * META_MODE_SHARED (`tsdb cluster init --mode shared`). Manages OFD lock acquisition on <path>/LOCK,
 * G2 epoch checks against storage and local volumes.cache, CLAIM file back-channel handoff,
 * M17/M18 cold reopen at reserved epoch E+1, M16/M24 read barrier, and clean/abandoned release.
 */
#ifndef TSDBD_SHVOL_H
#define TSDBD_SHVOL_H

#include <stdbool.h>
#include <stdint.h>

#include "tsdb.h"
#include "cluster.h"

/* Optional domain-health lookup hook provided by tsdbd.c (domains.h): returns enum cluster_dom_state
 * (CL_DOM_OK / CL_DOM_SLOW / CL_DOM_FAULT) for `path`, and fills `dom_name` if non-NULL. */
typedef int (*shvol_dom_health_fn)(const char *path, char *dom_name, size_t cap);

/* Start the shared-mode HA volume manager for `t` with local `state_dir` (for volumes.cache).
 * Registers cluster_set_shared_watch; stays dormant in META_MODE_REPLICATED. Returns 0 or -1. */
int shvol_start(tsdb *t, const char *state_dir, int read_barrier_off, shvol_dom_health_fn dom_fn);
void shvol_stop(void);

/* 1 once this cluster is operating in META_MODE_SHARED and shvol has received a metadata push. */
int shvol_active(void);

/* Reason (TSDB_WHY_*) a request for shared volume `v` must be refused, or -1 if open & owned here. */
int shvol_why(uint32_t v);
int shvol_why_write(uint32_t v);
/* 1 while shared volume `v` is running on an M18 reserved self-claim awaiting VOLUME_SELF commit
 * (series creation and drops are refused UNAVAILABLE until VOLUME_SELF commits). */
int shvol_self_claimed(uint32_t v);
/* 1 if ANY shared volume on this node is currently running on an M18 reserved self-claim. */
int shvol_any_self_claimed(void);
/* 1 if shvol_stop() timed out and detached shvol_main on a hung NFS syscall (so dom_shutdown avoids UAF). */
int shvol_was_detached(void);

/* 1 when shared volume `v` is currently open and owned by this node. */
int shvol_led(uint32_t v);
int shvol_lead(uint32_t v, uint64_t *epoch);

/* 1 when shared volume `v` is marked DIVERGED (rollback detected or domain rolled-back). */
int shvol_diverged(uint32_t v);

/* Clear DIVERGED flag on shared volume `v` (operator `volume ack-divergence`). */
void shvol_ack_divergence(uint32_t v);

/* M16/M24 owner read barrier: ensure a fenced write issued after the read arrived succeeded.
 * Returns 0 on success (or when read barrier is disabled), TSDB_ERR_UNAVAILABLE if not owned/fenced. */
int shvol_read_barrier(uint32_t v);

/* Fill shared-volume entries into `out` for cluster heartbeats (called from cvol/cluster reporter). */
void shvol_fill_report(struct cluster_report *out);

/* Create/verify a shared volume directory on disk (<path>/META with requires=nfs-ha + <path>/LOCK).
 * Used by admin_volume_add_shared and `tsdb cluster adopt`. */
int shvol_prepare_dir(const char *path, uint32_t number, const uint8_t uuid[16], const uint8_t cluster_uuid[16]);

#endif
