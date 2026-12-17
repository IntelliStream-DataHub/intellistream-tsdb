# Retention clock: what CLOCK does not cover yet

**F4 and F5 done (2026-12-17); RO-after-crash step-back closed (between-ticks crash window remains bounded by tick cadence); F6 (NFS steady-cost measurement) remains operational measurement only.**

`CLOCK` (src/retention.c, docs/design.md "Retention") keeps a volume's retention "now" from going back across
restarts and power loss: a writer never hands out a "now" past what CLOCK holds durably. Left open (review of the
cov-retnow track, findings F4, F5, F6):

## Cluster failover (F4) -- DONE (2026-12-17)
Fixed: a leader with `eng_leader_clock` emits `MK_NOW` carrying the bound `max(floor, raw + RET_CLOCK_FAILOVER_MARGIN_MS)`
(2000 ms on the wall clock, never on the floor so rapid failovers do not drift ahead of wall time), tracks appended
`MK_NOW` markers until `eng_leader_commit` commits them, and clamps `eng_now_ms()` to its last committed `MK_NOW` bound.
When a promoted replica opens its `CLK_F_LOG` `CLOCK` as a writer, `ret_clock_init` takes that committed bound directly
as its floor and initial `lead_now_committed`. Covered by `test_retclock` (`test_failover`) and mutants `nofailoverclamp`
and `failoverdrift`.

## Backup and restore (F5) -- DONE (2026-12-17)
Fixed: added `BK_FILE_CLOCK` (`CLOCK`) to `src/bkcut.h`, `src/bkcut.c`, `src/bkstore.c`, `server/restore.c` (via
`snap_install_ex`, merging `max(backup CLOCK, existing target CLOCK)` atomically before `SNAPDONE` with `CLK_F_LOG`),
and `tools/bkexport.c` (materializing `CLOCK` for read-only export). Covered by `test_retclock` (`test_backup_clock`,
including crashfs power-loss sweep of `snap_install_ex`), `test_bkexport` (`case_clock_preserved`), and `test_cluster
restore` (`restore_test_clock_checks` + mutant `restorenoclock` in `restore-mutants`).

## Steady cost (F6)
Every writer engine stores CLOCK (one 4 KiB pwrite + fdatasync) about every 5 s while it is open, idle or not:
17,280 a day per volume, on NFS each a server round trip and a ZIL commit. Measure an idle tsdbd with hundreds of
volumes on NFS. Skipping the ticks while a volume has no retention limit is not free: settles and keep deadlines read
the same now, which the clamp holds at CLOCK, so the clamp would have to be off too until the first
`tsdb_set_retention` stores CLOCK.

## Read-only opens after a crash (agy review round 5) -- PARTIALLY CLOSED (2026-12-17)
Extended `clk_slot` in a backward-compatible way (`CLK_F_EXACT` + `exact` + `exact_hash`) so every `CLOCK` write records
the exact newest `now` handed out at the time of that store alongside the lead value. Read-only opens and followers take
`max(exact, floor - RET_CLOCK_LEAD_MS)` when `CLK_F_LEAD` is set, closing the clock-step-back case (`raw < floor < raw +
lead`) without letting a live follower run ahead of the writer (covered by `test_retclock` `test_ro_exact` + mutant
`noexact`). A writer that crashes between ticks without closing can still have handed out up to `~lead / 2` (5 s) past
the last persisted `exact` before the next tick fired; a subsequent writer open still takes the full lead (`floor`),
while a read-only open remains bounded by the last tick's `exact`.
