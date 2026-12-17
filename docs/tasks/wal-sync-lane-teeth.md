# The `--wal-sync-ms 10` lane of `make jepsen` has no teeth, and `kill` is not run with it

**Done (2026-12-17).** `jepsen` now runs `--wal-sync-ms` under both `power` and `kill`, holds back deletes/replaces/large
inserts for the tail of each nemesis nap (`wal_small_only`) so `mt_flush` does not mask the periodic sync timer before
cuts, records `<pid> <start_ns> <end_ns>` in `crashfs.c` so `rollback()` duration does not inflate write age before a
cut, counts in-window losses across both `final[]` and post-cut reads (failing `INCONCLUSIVE` `walsync-coverage` when
zero in-window writes were lost), and adds the 100x-late `late-walsync-tsdbd.sh` selftest under both `power` and `kill`
in `jepsen-selftest-5` (plus `--wal-sync-ms 10 --nemesis kill` in `make jepsen-run`).

Found by the review of cov-gates (2026-12-16). `make jepsen-run` runs the kv workload with `--wal-sync-ms 10` under the power
nemesis (3 seeds per event loop). It passes, but it cannot fail on the property it was added for:

- With tsdbd given `--wal-sync-ms 1000` while the checker is told 10 (a 100x too long sync), epoll, 3 seeds: all `valid`,
  "55 cuts, 9021 durable writes before cuts, 1346 in window (0 lost)" and two more runs with 0 lost. 179 power cuts and about
  4,270 acknowledged writes inside the window lost nothing. So a tsdbd that keeps acknowledged rows in memory far longer than
  documented is not caught.
- Likely cause (not proven): the power nemesis is SIGUSR2 to the crashfs shim, and the periodic-sync WAL buffer is written and
  fdatasynced as one step under the writer role (`src/memtable.c`, the sync step), so a cut lands where the rows are either
  still in the buffer (and the process is not cut there) or already synced. The `walsync-coverage` check of jepsen.c asks for
  cuts and durable writes only, never for one cut inside an unsynced interval.
- `jepsen --nemesis kill` with `--wal-sync-ms` is refused by jepsen.c's usage (`tests/jepsen/jepsen.c`, the check of the
  flag), so kill -9 with the periodic sync (a loss window of its own: the buffer dies with the process) is not tested at all.

To do (jepsen.c, outside the cov-gates track): let the kill nemesis run with `--wal-sync-ms` and judge its loss window too; make
the power cut land inside an unsynced interval (and fail INCONCLUSIVE when no cut did); add a `jepsen-selftest` case that
plants a server syncing 100x too late (a `TSDBD` wrapper that rewrites `--wal-sync-ms N` to `N*100`) and requires a VIOLATION.
Until then the lane is a smoke test: it shows that the flag works and that nothing acknowledged is lost outside the window.
