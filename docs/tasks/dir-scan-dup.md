# Directory scans through a dup of a shared fd

**Done (2026-12-17), including the local `src/raft/raft_log.c` site.**

A `dup` (or `fcntl(..., F_DUPFD*)`) shares its open file description, and so its directory offset, with the fd it copies
and with every other dup of it. Two such scans of one cached directory fd at once (two threads, or a scan inside the
callback of another) rewind and advance one offset between them: each misses or repeats entries, and neither sees an
error. The chunk store's listing (`store_list` in `src/chunkstore.c`) hit this: the EC orphan sweep at open and a heal
listing from the tier worker listed one store volume at the same time, and tier-bench's sweep of 100000 orphans found
97-98% of them. Commit `748154de` switched `src/chunkstore.c` to `dir_open_own`
(`openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC)`), held by `test_chunk` `test_list_nested`.

## Audit and fixes

`dir_open_own(int dirfd)` is now a shared `static inline` helper in `src/compat.h` (reused by `src/chunkstore.c` and
all sites below). It rejects invalid fds (`< 0 && != AT_FDCWD` with `EBADF`), opens a fresh open file description via
`openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC)`, wraps it with `fdopendir()`, and preserves `errno` if
`fdopendir()` fails.

Every `fdopendir(dup(...))` and `fdopendir(fcntl(..., F_DUPFD*))` site across `src/`, `server/`, and `tools/` was
audited:

| File & function | Shared fd | Runtime concurrency risk | Impact of missed/repeated entry | Status |
|---|---|---|---|---|
| `src/db.c` `load_parts` | `db->dirfd` | Low (open-time, single-threaded) | Skipped `.part`/`.ec` (silent data loss) or missed cleanup | Fixed (`dir_open_own`) |
| `src/part.c` `intents_recover` | `db->dirfd` | Low (open-time, two-pass scan) | Skipped commit/swap/drop intent (half-committed state) | Fixed (`dir_open_own`; `rewinddir` kept for pass 2) |
| `src/memtable.c` `wal_open` | `db->dirfd` | Low (open-time) | Missed `wal_` replay (data loss) or `fwal_` seq collision | Fixed (`dir_open_own`) |
| `src/manifest.c` `follow_scan_wal` *(found via `F_DUPFD_CLOEXEC` grep)* | `db->dirfd` | **High** (live RO follower refresh) | Missed WAL segment during follower catch-up | Fixed (`dir_open_own`) |
| `src/snapshot.c` `list_segs` | `db->dirfd` | **High** (live leader snapshot vs `seg_below`, `scan_wal_oids`, `feed_scan_retained`, `dir_has_ec_for_keys`) | WAL segment omitted from snapshot -> replica missing data / divergence | Fixed (`dir_open_own`) |
| `src/snapshot.c` `link_parts` (called by `snap_make`, `SNAP_MUT_CARRYSETTLED`) | `c->db->dirfd` | Medium (live snapshot mutant branch) | Mutant misses `settled_*` entries | Fixed (`dir_open_own`) |
| `src/snapshot.c` `rm_dir_depth` | local `dfd` | Low (multi-pass recursive delete) | Leftover file in deleted snapshot dir; leaked dup fd on `fdopendir` fail | Fixed (`dir_open_own`) |
| `src/snapshot.c` `snap_sweep` | `db->dirfd` | Low-Medium (open-time / callable on open db) | Leaked `snap_*` directory left on disk | Fixed (`dir_open_own`) |
| `src/snapshot.c` `inst_verify_files` | local `sdfd` | Low (snapshot install) | Stray unlisted file in snapshot staging dir not rejected | Fixed (`dir_open_own`) |
| `src/replica.c` `replica_open_log` | `db->dirfd` | Low (open-time) | Missed replica WAL segment at startup | Fixed (`dir_open_own`) |
| `src/replica.c` `open_scan` | `db->dirfd` | Low (open-time) | Missed `stage_*`/`keep_*` file at replica startup | Fixed (`dir_open_own`) |
| `src/replica.c` `seg_below` | `db->dirfd` | **High** (live leader serving multiple replicas concurrently with snapshots/GC/feed) | Missed older WAL segment -> false `NOTFOUND` / forced snapshot | Fixed (`dir_open_own`) |
| `src/replica.c` `leader_links_sweep` | `db->dirfd` | **High** (leader attach while background workers may scan `db->dirfd`) | Leaked `stage_*`/`keep_*` links; disturbs concurrent `db->dirfd` scans | Fixed (`dir_open_own`) |
| `src/feedclean.c` `index_scan` | `db->dirfd` | **Medium-High** (cleaner startup on live volume) | Retained `fwal_` never indexed/cleaned; disturbs concurrent scans | Fixed (`dir_open_own`) |
| `src/feedfile.c` `scrub` | `d->dirfd` | Medium (feed enable/disable on open volume) | Leftover `fwal_`/`FEEDSLOTS` files remain | Fixed (`dir_open_own`) |
| `src/feedfile.c` `feed_dir_state` | `dirfd` (`db->dirfd`) | Medium (feed status/enable/disable on live volume) | False `any_fwal = false` or missed `.tmp` junk | Fixed (`dir_open_own`) |
| `src/feedfile.c` `feed_scan_retained` | `dirfd` (`db->dirfd`) | **High** (live metrics/info polling alongside snapshots/GC/replication) | Wrong retained counts; corrupts concurrent `db->dirfd` scans | Fixed (`dir_open_own`) |
| `src/ecgcmk.c` `scan_wal_oids` | `db->dirfd` | **Critical** (EC GC worker scanning WAL segments on live volume) | Missed `MK_COLD`/`MK_DIGEST` oid -> live EC object treated as orphan and deleted | Fixed (`dir_open_own`) |
| `src/ecdigest.c` `ecdigest_load_jobs` | `db->dirfd` | Low (open-time) | Pending digest job skipped; retired files not held | Fixed (`dir_open_own`) |
| `src/ecunsettle.c` `dir_has_ec_for_keys` | `dirfd` (`db->dirfd`) | **High** (live R10 EC unsettle/conversion alongside snapshots/GC/replication) | Missed `.ec` part -> premature conversion phase advance | Fixed (`dir_open_own`) |
| `src/volumes.c` `engine_file_find` | local `fd` | Low (volume dir prepare) | Missed pre-existing engine file in candidate directory | Fixed (`dir_open_own`) |
| `src/volumes.c` `up_scan` | `d->dirfd` | Low (offline `tsdb upgrade`) | Missed unrecovered WAL/intent/tmp file before upgrade | Fixed (`dir_open_own`) |
| `src/disk.c` `prepare_empty_dir` | local `dirfd` | Low (`tsdb disk init`) | Missed non-leftover file in target disk directory | Fixed (`dir_open_own`) |
| `tools/dump.c` `vol_drop` *(found via grep)* | local `fd` | Low (failed import rollback) | Missed file during import rollback cleanup | Fixed (`dir_open_own`) |
| `src/raft/raft_log.c` `open_existing` | `l->dirfd` | Upstream (`UPSTREAM`, `tools/sync-raft.sh`) | Patched locally to `openat(l->dirfd, ".", O_RDONLY \| O_DIRECTORY \| O_CLOEXEC)` (hygiene fix; recorded in `src/raft/UPSTREAM` to carry upstream on next sync) | Fixed locally |

Regression coverage: `tests/test_dirscan.c` (wired into `TEST_BINS` and `test-units-c`) verifies `dir_open_own` edge
cases, nested scans over 4000 files with a negative control proving `fdopendir(dup(dirfd))` loses entries on the exact
same scan, multi-threaded concurrent scans over one shared `dirfd`, and concurrent `feed_scan_retained`,
`feed_dir_state`, `snap_make`/`snap_release`, and live writes/flushes/merges on a leader engine's `db->dirfd`.
