/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Live volume salvage from backup (v0.11.0 P3 `p3-salvage`; docs/design-cluster-data.md §14.3, D21).
 *
 * Runs on the volume leader (from cvol_salvage_worker) when `tsdb cluster volume salvage PEER V --from-backup DIR`
 * is invoked:
 *   1. Validates `DIR`, resolves `<DIR>/<cluster_uuid>/` step-by-step with `O_NOFOLLOW`, verifies `TARGET`, and
 *      holds `LOCK_SH` on `<root>/LOCK` across the entire scan and re-encode.
 *   2. Scans complete verified backups in `DIR` (newest first), verifying `MANIFEST`, `format_version`, and each
 *      volume manifest (`v<N>.<xxh64>.man`) size and `xxh64` against `MANIFEST`.
 *   3. Calls `ec_salvage_from_backup_leader` (probing `k'` good chunks first so healthy objects are never touched,
 *      re-encoding confirmed-lost objects from the newest complete backup at `V`'s live EC geometry and epoch via
 *      `bkrenc_reencode_one`, replacing them atomically across all ISR replicas via `MK_COLD`, and dropping only
 *      lost objects no backup holds via `MK_DROP_OBJ`).
 *   4. Formats a clear operator report naming restored, dropped, and untouched counts plus each restored
 *      partition's backup commit position `P` after which rows written to it are gone.
 */
#ifndef TSDBD_CSALVAGE_H
#define TSDBD_CSALVAGE_H

#include <stddef.h>
#include <stdint.h>

#include "cluster.h"
#include "../src/ecsalvage.h"

struct eng;

/* Executes `volume salvage --from-backup` on the volume leader.
 * Populates `*out_rc` (0 or META_ERR_*) and `msg[0..msg_cap)`. */
void csalvage_from_backup(struct eng *db, const struct cluster_copy *cp, const struct cluster_copy_vol *cv,
                          uint64_t lead_epoch, ec_salvage_pos_fn pos_fn, void *pos_ctx,
                          const struct cluster_salvage_req *req, int32_t *out_rc, char *msg, size_t msg_cap);

#endif
