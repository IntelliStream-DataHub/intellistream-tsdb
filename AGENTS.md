# AGENTS.md

Coding-agent reference for **tsdb** (`1.0.0`): a C11 MergeTree-style time series engine (`libtsdb`), `tsdbd` server, `tsdb` CLI, and multi-language clients.

## Commands

```sh
make                           # build library, CLI, server, client, benchmarks into build/
make test                      # all unit, crash-recovery, server, SPDX, version, header-deps, atomic-words tests
make test IO=epoll             # server tests on epoll only
make asan                      # AddressSanitizer + UBSan (starts with make clean; use a separate copy if build/ is busy)
make tsan                      # ThreadSanitizer in build-tsan/ (use TEST_TARGET=test-meta etc. for one group)
make tsan-par                  # parallel TSan across TEST_GROUPS (tools/tsan-par.sh; TSAN_PAR_JOBS=6)
make jepsen                    # single-node fault injection (kill -9, crashfs power loss, pauses, EIO, rot, tier/reencode/R15, auth)
make jepsen-cluster            # multi-node cluster fault injection (meta, kv, classes, users, R4, R12 rotyoung, EC, R9, R10 convert, R13 disks)
make fuzz FUZZ_SECONDS=600 [FUZZ="codec part ..."]   # libFuzzer on-disk harnesses (build-fuzz/); make fuzz-frames for wire frames
make meta-soak                 # Raft/meta simulator (tests/test_meta.c, META_SOAK_SEEDS=5000)
make place-soak                # placement/timer/balancer simulator (tests/sim_place.c, PLACE_SEEDS=10000)
make check-version             # VERSION, tsdb.h, binaries, and client manifests agree
make check-header-deps         # every object including src/internal.h declares it in Makefile
make check-atomic-words        # no sub-8-byte atomic shares an 8-byte word with a plain field
make test-spdx                 # SPDX license headers and Apache-2.0 -> AGPL isolation
make test-clients              # C, Rust, Python, Java clients (network + embedded) + package licenses
make integration-tests         # tsdbd + CLI + all four clients end to end (uring + epoll); INTEG_ARGS="--only ..."
make test-rdma                 # real IB/Soft-RoCE verbs tests (skips unless TSDB_RDMA_REQUIRED=1)
make test-pulsar-faults        # Pulsar 5 sink fault suite (Podman + mvn + java)
make dist                      # portable x86-64-v2 + v3/v4 tarball in build-dist/ (checks glibc & ISA)
make dist-test                 # run tarball test suite across TSDB_CPU=v2|v3|v4
make dist-check-almalinux10    # run dist-test in AlmaLinux 10 Podman container
make crash-tools               # build tests/crash/* tools as user before sudo crash suites
make test-crash-block          # kernel dm-log-writes / dm-flakey crash suite (root)
make test-crash-vm             # QEMU/KVM single-VM + 3-VM power-cut suite (/dev/kvm)
make hooks                     # install commit-msg hook (DCO Signed-off-by last, no agent session links)
tools/weekly-gate.sh           # full weekly gate (--list, --dry-run, --detach, --local, --summary PREFIX)
tools/cluster-gate.sh          # cluster subset of weekly gate; tools/release-gates.sh requires active IB/RoCE
tools/gate-report.py NAME      # one-page gate verdict (0=GREEN, 1=RED, 10=running; --wait, --explain LOG)
```

Build flags: `PORTABLE=1` (no `-march=native`), `NO_URING=1` (epoll only), `NO_EC=1` (no erasure codec; every test/stub must build and pass both ways), `NO_RDMA=1` (auto-detected if rdma-core headers are missing; `make dist` requires RDMA unless `NO_RDMA=1` is explicit). Planted-bug suites (`make *-mutants`, `tests/*_mutants.sh`) run via `tools/mutants.sh` (`MUTANT_JOBS`, `MUTANT_URING_JOBS=2`, `MUTANT_TIMEOUT`). New mutant targets, selftests, soaks, or nemeses must be registered in `tools/weekly-gate.sh` and `tests/data/gate-manifest.txt` (`tests/test_gate_lists.sh` enforces this).

**Requirements & platforms:** C11 (`gnu11`), pthreads, `libzstd`, OpenSSL (TLS), optional `liburing` and `rdma-core` headers (`libibverbs` is loaded via `dlopen`, checked by `tools/check-rdma-syms.sh`). **Linux** is the only production platform. **macOS** is developer-only (`docs/macos.md`): must build and pass `make test IO=epoll` behind `#ifdef __APPLE__` or portability headers (`src/compat.h`, `server/epoll_compat.h`, `tests/portable.h`) with zero machine-code cost on Linux; arm64 uses `src/ext80.h` for `int_variance`.

**Process safety:** Tests take a scratch directory as `argv[1]` (default `/tmp`). Stop only `tsdbd` pids you started — never `pkill -f` or `killall`. In test code, signal children only through a helper that refuses `pid <= 0` (`kill(0)` and `kill(-1)` kill all of the user's processes).

**Ports:** No harness picks a hardcoded or guessed port. Start `tsdbd` with `--port 0 --port-file FILE` (atomic `PORT PID [METRICS_PORT]`), verify the PID matches your child and that the child owns a `LISTEN` socket on that port (`th_owns_port` via netlink `sock_diag`, not `/proc/net/tcp`). Always pass `--exit-with-parent=PID` (`th_follow_me` in C; `me=$BASHPID` in bash — never `$$` in a subshell) so timed-out tests never leak `tsdbd` / `io_uring` rings.

**Login:** `tsdbd` requires login and a superuser by default. Non-auth tests pass `--no-auth`. Auth tests create a superuser with `tsdb DIR user add NAME --superuser --password-file FILE` (never a password in argv) or `tests/auth_harness.h`.

## Layout

| Path | Responsibility |
|---|---|
| `include/` | Public C API (`tsdb.h`, `tsdb_calendar.h`) and wire protocol (`tsdb_protocol.h`, `tsdb_wire.h`). Apache-2.0. |
| `src/volumes.c` | Public `tsdb` handle routing series across volumes (each directory is an `eng` declared in `src/internal.h`). |
| `src/part.c`, `gindex.c`, `insert.c`, `memtable.c`, `query.c`, `merge.c` | MergeTree core: 48-byte part headers, bit-packed granule index (`gx_*`), atomic intent commits, WAL + memtables, queries/bucketing/TWA/LTTB/resampling, merges. |
| `src/codec*.c`, `simd.c`, `cpu.c`, `levels.h`, `values.c`, `quant.c`, `lossy.c` | Value/timestamp codecs (ALP, XOR, dict, ZSTD), multi-ISA dispatch (v2/v3/v4), opt-in error-bounded lossy compression & summaries. |
| `src/classes.c`, `fno.c`, `ltab.c`, `stats.c`, `busguard.c` | Partition classes (1/7/28/364d), monotonic `fno` & filenames, latest-value table, per-series/tenant stats, SIGBUS mapping guard. |
| `src/feedlog.c`, `feedslot.c`, `health.c`, `revalidate.c`, `shlock.c` | Change feed log & durable slots, NFS health/outage revalidation, shared-NFS OFD locks & `CLAIM` fencing (`--mode shared`). |
| `src/replica.c`, `snapshot.c`, `ec*.c`, `tier*.c`, `chunk*.c`, `scrub.c` | Replicated volume log/apply, snapshot build/install, Reed-Solomon EC (`ecpart.c`, `ecswap.c`), local tiers, chunk stores, young/chunk scrub. |
| `src/compat_triple.h` | Authoritative `FORMAT_VERSION` / `META_SNAP_VERSION` / `PL_CL_VERSION` compat triple (`13 15 16`). |
| `server/tsdbd.c`, `auth.c`, `tls.c`, `metrics.c`, `tenants.c`, `cfg.c` | Server event loop (`io_uring` / `epoll`), SCRAM-SHA-256(+PLUS) & grants, TLS/mTLS, Prometheus `/metrics` & UI, config `.properties`. |
| `server/cluster.c`, `meta.c`, `raft/`, `peerlink.c`, `plrdma*.c`, `fwd*.c` | Cluster coordinator, Raft metadata state machine, TCP/RDMA peer links, request forwarding, crash points (`crashpt.h`). |
| `server/cvol*.c`, `shvol.c`, `repld.c`, `rsnap.c`, `rset.c`, `rtransfer.c` | Cluster volume lifecycle, shared-NFS volume daemon, replication, snapshot transfer, replica set moves & leadership transfers. |
| `server/place.c`, `pout.c`, `balance.c`, `sfill.c`, `chunkrepair.c`, `credund.c`, `cupgrade.c`, `cbackup.c`, `disks.c` | Failure timers, placement/rebalance, EC stripe fill & chunk repair, redundancy conversion, rolling upgrades, cluster backups, disk fault domains. |
| `client/` | Network clients (`libtsdbclient`, `rust/`, `python/`, `java/` — Apache-2.0) and embedded bindings (`*-embedded/` — AGPL-3.0-only). |
| `sql/`, `mcp/`, `connectors/pulsar/` | `tsdb-sql` (DataFusion/pgwire), `tsdb-mcp` (MCP stdio/HTTP), Apache Pulsar 5 `TsdbSink` & `TsdbSource`. |
| `tools/`, `tests/`, `site/`, `docs/` | `tsdb` CLI & benchmarks, unit/integration/Jepsen/fuzz/crash/Specular suites, GitHub Pages (`tests/check_site.py`), design & ops docs. |

## Invariants that are easy to break

- **Versions & 1.0 compatibility (`docs/compatibility.md`):** `VERSION` is `1.0.0`. Disk format `FORMAT_VERSION = 13` (48-byte part headers, frozen for 1.x), `META_SNAP_VERSION = 15`, `PL_CL_VERSION = 16`, compat triple `13 15 16` (`tools/check-compat.sh` + `tests/data/compat.txt`), wire protocol `TSDB_PROTOCOL_VERSION = 19` (`TSDB_PROTOCOL_MIN = 19`), embedded C ABI `TSDB_ABI_VERSION = 10`. `make check-version` verifies all manifests/binaries match.
- **Protocol:** Frozen at version 19 (floor 19). Any new op or wire field must update C, Rust, Python, and Java clients (and embedded bindings where applicable) in the **same commit** with `make test-clients` green. Ops live in the `TSDB_OPS` X-macro (`include/tsdb_protocol.h`).
- **Timestamps, duplicates & ordering:** Timestamps are int64 ms (`INT64_MAX` refused with `TSDB_ERR_INVALID`). Duplicate timestamps are preserved by default; `UNIQUE_TS` opts into last-write-wins (higher block number wins; memtables beat parts). **Merges** only combine adjacent block ranges within a partition.
- **Range tombstones, retention & snapshot windows:** Tombstones live only in parts (never WAL) and are owned on the heap (`t_owned`, never left in `p->map`). `RETENTION` is append-only. Readers pin per-part entry windows so concurrent merges/replaces stay atomic.
- **Inserts, Durability & Fail-stop ("fsyncgate"):** Multi-part inserts commit atomically via pending parts + intent files. A new file is durable only after `fsync` of both the file and its parent directory. Any failed write or sync whose data an acknowledgement relies on **stops the engine/server** (`eng_fail` / exit 1) — never retry `fsync`, never swallow `EIO`, never acknowledge further writes.
- **Volumes & Series ids:** Volumes are added only explicitly (`tsdb <dir> volume add`, `tsdb_volume_add[_dir]`). `tsdb_sid` is 64-bit `(volume + 1) << 32 | local`, valid for the life of the DB and never reused.
- **Log numbers (`fno`) & file names (`src/fno.c`):** Every WAL record takes a strictly increasing 64-bit `fno` persisted in `FNO`; neither `fno` nor block/segment numbers in filenames ever go backwards or get reused across restarts or drops.
- **Crash recovery & Damage is never silent:** Recovery relies on each part's `wal_seq`. A torn tail of an append-only file is truncated; a bad record before a valid one, an I/O error, or a broken part fails open (`TSDB_ERR_CORRUPT`/`TSDB_ERR_IO`). Decoders must be memory-safe on arbitrary bytes even when `verify_checksums` is off, and `block_decode_ts_sorted` always rejects out-of-order/out-of-window timestamps.
- **SIGBUS guard (`src/busguard.[ch]`):** Reads of mmap'd part files (`p->map`) go through `bg_run`/`bg_copy` so `BUS_ADRERR` converts to `TSDB_ERR_IO`, marks the part faulted, and wakes `scrubd` (`scrubd_fault_wake`). A guarded leaf takes no lock and makes no unowned allocation. Installed by `tsdbd` only, never under TSan.
- **Partition classes (`src/classes.c`) & Granules:** Series route to 1/7/28/364-day partitions. Granules never span series, and in class 1–3 partitions never span a base-partition (day) edge.
- **Value types, Rounding mode & Lossy compression:** A series' type is fixed at creation in `SERIES`. Float codecs keep an integer representation only when it reconstructs bit-for-bit. Lossy compression (`src/quant.c`, `src/lossy.c`, `docs/design-lossy.md`) is strictly opt-in; no lossy op takes `flush_lock` under the `LOSSY` lock.
- **The latest table (`src/ltab.c`) & Statistics (`src/stats.c`):** `ltab` holds per series the newest non-null row in parts (or tombstone sentinel), updated atomically at publish. Statistics are never on the append path.
- **Change feed & Retained segments (`src/feedlog.c`, `src/feedslot.c`):** Enabling a feed writes `FEED` and `requires=feedlog` in `META`; durable slots pin WAL/feed segment retention safely across restarts, read-only NFS followers, and replicated/EC clusters.
- **Login and rights (`server/auth.c`) & TLS (`server/tls.c`):** Every op has a row in `auth_ops`. A series a user lacks rights on responds identically to `NOTFOUND`. `USERS` writes are fail-stop and refuse symlinks/hardlinks. TLS 1.2/1.3 + mTLS + `SCRAM-SHA-256-PLUS` cover client, metrics/UI, and peer ports; peer mTLS uses a dedicated CA and never interoperates with plaintext peers.
- **Storage outages, NFS followers & Shared NFS HA (`src/health.c`, `src/shlock.c`, `server/shvol.c`):** NFS followers read atomic in-place checksummed `MANIFEST`. `--mode shared` volumes set `requires=nfs-ha`, hold OFD locks + `CLAIM` fencing, and require explicit domain/volume `ack-divergence` after rollback episodes (clearing cached `LOCAL_FAULT` + `C.div_acked` on leader/term/domain transitions).
- **Cluster replication, Snapshots, R9/R12–R14 & Settled parts (EC):**
  - After a leader writes a marker (`leader_marked`), it never returns a plain error; below `min_isr` it holds answers rather than dropping durability.
  - Replica set changes bump `set_version`; followers past retention rebuild via snapshots (`src/snapshot.c`, `server/rsnap.c`).
  - Settled `.ec` parts (`src/ecpart.c`, `src/ecswap.c`), chunk stores (`chunksrv.c`), scrubbers (`scrub.c`, `chunkscrub.c`), placement/failover (`place.c`, `pout.c`, `balance.c`, `sfill.c`), disk fault domains (`disks.c`), and redundancy conversion (`credund.c`) keep young/cold cuts strictly ordered; backup pins protect objects from `MK_GC`.
- **Lock order:**
  - Replicated leader/replica: `jr_serial` (ticket lock, released by `lw_fence.serial`) > `flush_lock`; replica `apply_mu` > `stage_mu` > `mu` (re-check `cut_gen` after dropping `mu`).
  - Engine: `feed_rw` > `flush_lock` > `cls_rw` > `class_lock` > `publish_lock` > WAL writer role (WAL writer never takes `publish_lock`). Never do I/O under `buf_lock`. `scrubd`'s `S.mu` is a leaf under any engine lock.
  - Never `dup()` a shared directory fd for concurrent `readdir` scans — open an independent fd.
- **CPU levels (`src/levels.h`):** `make dist` compiles `codec.c`, `codec_alp.c`, `codec_typed.c`, `codec_xor.c`, `quant.c`, and `values.c` for x86-64-v2, v3, and v4 (`cpu.c` dispatches at startup). Exported symbols need entries in `src/levels.h`. Every level and SIMD kernel must produce byte-identical blocks and identical aggregates (`-ffp-contract=off`, no glibc CPU-dispatched libm like `log2`/`exp`/`pow`, fixed 32-lane f32 sum order, `canon_nan`, no `__attribute__((constructor))` in multi-level files). Verified by `tests/test_levels.c` and `tools/check-isa.sh`.

## Conventions

- **Atomic words (`make check-atomic-words`):** An atomic member smaller than 8 bytes (`atomic_bool`, `_Atomic int`, …) must never share an 8-byte word with a plain member — wrap it in `union { atomic_bool x; uint64_t x_word_; };` (GCC 13/14 coalesce adjacent plain loads across the word, triggering TSan races).
- **Header dependencies (`make check-header-deps`):** Every object that includes `src/internal.h` must list it as a real prerequisite in `Makefile`.
- **Code style:** 4-space indent, ~120-char lines, `snake_case`, negative `TSDB_ERR_*` return codes, comments explain *why* not *what*.
- **Testing & no load excuses:** A test never retries correctness failures and never excuses failures by machine load (`tests/busy.h` is gone). Use condition waits with generous bounds for eventual states; in `test_cluster`, use `await_led` for initial volume leader setup. Jepsen exit codes: `0` valid, `1` VIOLATION (never retried), `2` harness error, `3` INCONCLUSIVE (rerun up to 2× with next seed by `tests/jepsen/rerun.sh`). Every bug fix needs a regression test that fails without the fix.
- **Licences (`LICENSING.md`):** Engine, server, CLI, tools, tests, benchmarks, `sql/`, `mcp/`, and embedded bindings are **`AGPL-3.0-only`**. Network clients (`client/tsdb_{client,crypto,calendar,pack}.{c,h}`, `include/tsdb*.h`, `examples/client.c`, `client/{rust,python,python-common,java}`, `connectors/pulsar`) are **`Apache-2.0`**. Every source file starts with `SPDX-License-Identifier:` (`tools/check-spdx.sh`, `tools/check-package-licenses.sh`). Apache-2.0 code must never include/depend on AGPL-3.0-only code; never move code from AGPL into Apache directories.
- **Git & containers:** Never commit `build/` or benchmark data. Always sign commits (`git commit -s`, DCO trailer last) with no links to agent sessions. Run ClickHouse comparisons in **Podman** (never Docker), bound to `127.0.0.1`, on the same filesystem as tsdb.

## Benchmarks

Publish numbers in [BENCHMARKS.md](BENCHMARKS.md), [bench/dbcmp/results/](bench/dbcmp/results/), and [docs/benchmarks-cluster.md](docs/benchmarks-cluster.md) **only from a quiet machine** (take `flock -o -x` on `BENCH.lock`; no parallel builds or tests).

Generated benchmark sensor profiles (`tools/datasets.h`; timestamps stay strictly increasing, checked by `tests/test_types.c`):

| Kind | Interval | Clock jitter |
|---|---:|---:|
| `hdd_temp` | 60 s | none (constant-interval DoubleDelta reference) |
| `cpu_temp` | 1 s | ±20 ms |
| `tank_bar`, `tank_psi` | 10 s | ±50 ms |
| `vibration` | 1 ms | none |
| `flow_rate`, `flow_total`, `random` | 1 s | ±5 ms |

Key harnesses:
- `tools/bench-tsdb.sh` (`--quick` / `--standard` / `--full`, `--reps 5`): fresh optimized `build-bench/` run of `codec-bench`, `type-bench`, `decode-bench`, `fold-bench.sh`, `tsdb-bench`, `tsdbc-bench`, `insert-bench`, and `scale-bench` -> `bench-results/HOST-DATE/summary.{md,json}`.
- `tools/bench-cluster.sh`: cluster modes (`replicas=3`, `ec=4+2`/`8+2`/`8+4`/`16+4`), warm/cold/degraded queries, rebuild under load, durable sync inserts (`build/dropcache` drops page cache without root).
- `tools/auth-bench.sh`, `build/lossy-bench`, `bench/hydraulic/`, and `bench/dbcmp/` (12-database comparison).
