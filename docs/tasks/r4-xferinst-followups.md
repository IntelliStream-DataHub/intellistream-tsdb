# A received snapshot's install (server/snapinst_run.c, rsnap.c, cvol.c): what r4-xferinst left open

**Code items done (2026-12-17); large-copy install time benchmark remains operational measurement only.**

## A volume with no driver never asks for a snapshot -- DONE (2026-12-17)

Fixed: `cvol`'s manager (`server/cvol.c`) periodically calls `repld_snap_request_refused()` (`server/rsnap.c`) for a
volume in `MV_REFUSED` due to `CL_FAULT_CORRUPT_OPEN` (intact `REPL` on an UP disk, not restoring, record naming
another leader, and already removed from `r->isr`) after a 2 s reporting window so `LOCAL_FAULT` is observed first;
`cvol_install()` re-checks the out-of-ISR guard. `rsnap_collect_peers()` protects active no-driver transfer peers from
`repld_prune_links()`. Covered by `test_cluster snaprefused` (including the out-of-ISR guard) and mutant `noenginepath`
in `tests/repld_mutants.sh`.

## A copy whose log end is unknown after the close is refused -- DONE (2026-12-17)

Fixed: `demote()` (`server/repld.c`) marks `rv->demote_failed = 1` when reopening as a replica fails after freeing the
old core. Once the failed replica is removed from the ISR, `vol_main()` calls `rsnap_rebuild()` (using `rv->rec.epoch`
when `!rv->core`), and `w_install()` / `repld_close_end()` treat the out-of-ISR failed-demote log as replaceable
(`log_end = 0`, as DIVERGED rebuilds did until 2026-12-23, see design-cluster.md 8.1 step 3; `snap_install` still enforces `P >= keep.floor` from `REPL` on disk) so
the replica recovers cleanly without a restart. Covered by `test_cluster snaprefused` Part 2.

## A swap that is done but whose cleanup failed counts as failed — Done

Fixed in `inst_swap()` (`src/snapshot.c`): once `v<N>.snap -> v<N>` and the parent directory `fsync` succeed, a
subsequent failure removing `v<N>.old` (or syncing that removal) logs a warning and still returns `0`, so
`snap.installed` and `"snapshot installed"` reflect the durable swap while `snap_leftovers` cleans up `v<N>.old` on
prepare. Regression test added in `tests/test_snapshot.c` (`install_verify`).

## The heartbeat says OK during an install -- DONE (2026-12-17)

Fixed: added `CL_HEALTH_RECOVERING = 4` (`server/cluster.h`, `"recovering"` in `tools/cluster-cli.c`,
`tsdb_cluster_volume_health` in `server/tsdbd.c`, excluded from `TsdbVolumeLocalFault` in
`dist/alerts/tsdb-cluster.rules.yml` and documented in `docs/metrics.md` / `docs/cluster-operations.md`).
`server/cvol.c:on_report()` reports `CL_HEALTH_RECOVERING` while a volume is in `MV_INSTALL`, `MV_REPREP`, or
post-install `MV_WAIT` (`m->installed`), and `server/cluster.c` preserves any running `fault_ns` timer across
`CL_HEALTH_RECOVERING`. Covered by `test_cluster snapcatch`, mutant `installhbok`, and
`tests/alerts/volume_health.test.yml`.

## The install time of a large copy is not measured

`snap.install_last_s` and `tsdb_snapshot_install_last_seconds` hold the last install's time; test_cluster measures only
small volumes (snapcatch: well under a second). An install reads every byte of the copy on the one snapshot worker
(D18) and blocks every other transfer of the node for that time; a number for a volume of tens of GB is still to be
taken (`snaplarge` builds such a copy, and could install it).

## Item 6 cannot be told apart yet — Done

`replica_replay_start` is implemented in `src/replica.c` and tested in `tests/test_replica.c`.
