/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's cluster volume manager (docs/design-cluster.md §3.1, §8.5; r3c-volumes): makes and opens the v<N>
 * directories of the replicated volumes the metadata group names this server for. See server/cvol.c.
 */
#ifndef TSDBD_CVOL_H
#define TSDBD_CVOL_H

#include <stdint.h>

#include "tsdb.h"
#include "cluster.h"

/* Starts the manager thread for the handle `t` (already in cluster mode, tsdb_cvol_mode) whose root is `dir`, and
 * hooks it into the cluster thread (cluster_set_volume_watch, cluster_set_reporter): call before cluster_start.
 * 0, or -1 with a line on stderr. */
/* Mark this process as storage-only (--role storage): refuse to open or lead any log replica at runtime (guards
 * against stale persisted metadata at startup). Call before cvol_start. */
void cvol_set_storage_only(int on);
int cvol_start(tsdb *t, const char *dir);
/* Signal that disks_start() has finished (authoritative disk classes, states and store_ids are ready); the volume
 * manager waits for this before scanning or opening any volume. */
void cvol_disks_ready(void);
void cvol_stop(void);
/* Copies the disk root path (parent of v<N>) and/or 16-byte disk store_id of held volume `v`. Returns 0 if known,
 * -1 otherwise. Thread-safe. */
int cvol_vol_disk(uint32_t v, char *root_out, size_t cap, uint8_t store_id_out[16]);
/* Lists volume numbers currently held on the disk with `store_id` into `vols_out[0..cap)`. Returns count written.
 * Thread-safe (for r13-fill and r13-fault to map disk -> volumes). */
uint32_t cvol_vols_on_disk(const uint8_t store_id[16], uint32_t *vols_out, uint32_t cap);
/* R13 (r13-fault, E57, D16): close a stopped/failed replica on a RECOVERING fast disk (via tsdb_cvol_replace with
 * retiring=true, skipping eng_flush / never retrying an old fsync) and hand it back to the manager to prepare and
 * reopen from disk as a replica (MV_REPREP -> REPLICA_OPEN -> repld_open). Returns 0 on success or if volume is
 * absent/already reopening, -1 if stopping or writes paused. */
int cvol_disk_reopen(uint32_t v);
/* Re-prepare any MV_REFUSED volumes on `store_id` (or unassigned when prepared while the disk was DOWN). */
int cvol_disk_reopen_refused(const uint8_t store_id[16]);
/* 1 while volume v is in MV_INSTALL, MV_REPREP or MV_WAIT (still reopening after cvol_disk_reopen), else 0. */
int cvol_vol_reopening(uint32_t v);
/* 1 while volume v is installing a snapshot or waiting for its post-install reopen (CL_HEALTH_RECOVERING), else 0. */
int cvol_vol_installing(uint32_t v);
/* The reason (TSDB_WHY_*) a request for cluster volume `v` is refused, for UNAVAILABLE's body: FENCED on a replica
 * (and on a leader whose writes are not switched on), RECOVERING while the volume is not open yet, UNREACHABLE on the
 * leader while it holds no read lease for the volume. -1: v is no cluster volume of this server or nothing is wrong with
 * it.
 *
 * A server has one read lease (cluster_lease_valid), and the Raft leader that gives it judges by the server's heartbeat:
 * none for a server that says it leads a volume which another one leads by the record. A lease that was given before the
 * server began to lead v says nothing about v: a server that was slow to open v as its writer, or slow to hear that it
 * was made the leader, could by then have been replaced without the new leader waiting for it. So a lease counts for v
 * only when the heartbeat that earned it, or an earlier one of the same leadership, said that this server leads v
 * (repld_led, cluster_lease_covers). A new leader sends that heartbeat at once (cluster_beat_now): the first read
 * waits for one round trip to the Raft leader. */
int cvol_why(uint32_t v);
/* The same for a write, which any lease of this server lets through: the volume's replicas acknowledge it, and they do
 * not answer a leader that another one replaced. So a new leader takes writes from its first moment. A write that logs
 * nothing (nothing to delete, a setting that is there already) is acknowledged by nobody: the engine asks for that one
 * whether a read may be answered (leader_unlogged). */
int cvol_why_write(uint32_t v);
/* 1 under TSDB_REPLICA_READS=1 (a test hook standing in for design-cluster.md 7.2's REPLICA_OK, not built): a replica
 * that holds a read lease answers reads from what it applied. Otherwise every read of a replicated volume goes to its
 * leader (D5): a replica, a deposed leader above all, may not have applied a write the new leader acknowledged. */
int cvol_replica_reads(void);
/* 1 when volume v is a cluster volume open and led here (whatever the lease says) */
int cvol_led(uint32_t v);
/* cvol_led, and the epoch it leads (the replication driver's; 0 for a writer the manager opened, which no driver
 * deposes): a leader deposed and promoted again leads a later epoch, so (1, epoch) names one leadership */
int cvol_lead(uint32_t v, uint64_t *epoch);
/* cvol_led and cvol_lead with a read lease that counts for v (cvol_why) */
int cvol_led_leased(uint32_t v);
int cvol_lead_leased(uint32_t v, uint64_t *epoch);
/* 1: volume v's record names another server as leader and no ISR member is up in the group's view (design-cluster.md
 * 6.2): UNAVAILABLE(NO_OWNER) until a member returns or an operator forces a leader, not MOVED to a dead server */
int cvol_no_owner(uint32_t v);
/* 1 once cvol_start ran: an engine's READONLY on a cluster volume becomes UNAVAILABLE (FENCED). */
int cvol_active(void);
/* 1 once the manager went through the volume records of a metadata copy: before that a volume name it does not know
 * may be one the copy has not shown it yet (UNAVAILABLE, RECOVERING, rather than NOTFOUND). */
int cvol_synced(void);
/* R14 (E15, §5.8, D26): 1 when EC volume `v` currently holds at least one live .ec part with fewer than k positions
 * not on META_DESTROYED members (pre-salvage: writes fail UNAVAILABLE WHY_LOST; post-salvage: 0 -> writes resume). */
int cvol_vol_has_lost_ec(uint32_t v);
struct snap_ident;
/* The install of a received snapshot of replicated volume v (server/snapinst.c; the snapshot worker, no lock held; R4
 * D5, D6): takes the volume from the manager (requests UNAVAILABLE RECOVERING), stops its driver and closes its engine
 * when one is open, then calls fn(ctx, id, had_engine, end) with the identity REPL carries (the record's) and the
 * end of the stopped driver's log (repld_close_end; its pos is REPLD_END_UNKNOWN with no engine or no core), and hands the
 * volume back to be prepared and opened again as a new record would be (a new open generation, REPLICA_OPEN waited
 * for) whatever fn returned. CVOL_NOT_TAKEN without calling fn: not this manager's volume, being installed, or
 * stopping. */
#define CVOL_NOT_TAKEN (-1000)
struct repld_end; /* repld.h */
int cvol_install(uint32_t v,
                 int (*fn)(void *ctx, const struct snap_ident *id, int had_engine, const struct repld_end *end),
                 void *ctx);

/* P3 (E42, §14.3): non-blocking volume backup execution on the volume leader (bk_cut + BACKUP_PIN + bkcopy).
 * `hist` (optional, malloc'd) ownership transfers to cvol_backup_start. */
struct snap_epoch;
void cvol_backup_start(uint32_t vol, uint64_t backup_id, const char *target_dir, const char *vol_dir,
                       const uint8_t cluster_uuid[16], uint64_t epoch, struct snap_epoch *hist, size_t nhist);
/* Re-sends cached completion or active pin when a duplicate CL_VOLCMD_BACKUP arrives on a non-writer; returns 1 if
 * this server owns (active or recently completed) `(vol, backup_id)`, else 0. */
int cvol_backup_check_replay(uint32_t vol, uint64_t backup_id);
/* Forgets the cached completion of `(vol, backup_id)` (not an active worker): the Raft leader found its files gone from
 * the target, so the next start copies again instead of repeating "copied". */
void cvol_backup_forget_recent(uint32_t vol, uint64_t backup_id);
/* Returns true while a local backup worker is between pre-cut and committed META_OP_BACKUP_PIN (pure leaf lock;
 * safe to call from EC GC / merge threads). */
bool cvol_backup_local_pinned(uint32_t vol);
/* Cancels active backup copy workers and destroys the bkcopy worker (safe to call before chunksrv_cluster_stop). */
void cvol_backup_stop(void);

#endif
