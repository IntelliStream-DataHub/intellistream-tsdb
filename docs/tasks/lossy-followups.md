<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# Opt-in Lossy Compression: Follow-Up Plan (Tracks L4a, L4b, L5)

Status: **COMPLETED** (Tracks L0–L5 implemented and verified, 2026-12-20).

## Completed & Committed

- **`282c68a4` — Track L0 (Measurement Tools):** `tools/quant_ref.h`, `tools/lossy-bench.c`, `bench/lossy/run.sh`, benchmark hooks.
- **`6d3b8612` — Design Spec:** Updated `docs/design-lossy.md` with Track L0 measurements and Option B (`TSDB_LOSSY_BOUND` + `BLK_QUANT_STEP`).
- **`d68dd1ce` — Track L1 (Codec & Quantizer, Format 12):** Per-CPU-level error-bounded quantizers (`QUANT_STEP10`, `QUANT_STEP2`, `QUANT_MANTISSA`, Option B `QUANT_BOUND` adaptive `arb-q` + integer-slope PLA) in `src/quant.[ch]`, zero-allocation lossless `BLK_QUANT_STEP` (block kind 21), `FORMAT_VERSION` 12 (compat triple `12 14 13`), `tests/test_quant.c`, `make quant-mutants`, `tests/fuzz/fuzz_quant.c`.
- **`c93195cb` — Track L2 + L3 (Local Engine, CLI, Bench):**
  - Strictly lossless default (`TSDB_LOSSY_NONE`) for all existing series creation APIs and CLI `create`.
  - Additive C API in `include/tsdb.h`: `tsdb_series_create_lossy`, `tsdb_series_set_lossy`, `tsdb_series_lossy`, `tsdb_series_lossy_history`, `tsdb_series_lossy_bound`, `tsdb_insert_values_ex`, `tsdb_insert_series_values_ex`, `tsdb_replace_range_ex`, `TSDB_WRITE_EXACT`.
  - Per-volume `LOSSY` catalog (`src/lossy.[ch]`), `requires=lossy` in `META`, `MK_LOSSY` WAL marker (`src/marker.[ch]`), write-path rounding, `BLK_QUANT_STEP` hint in `pw_emit` (`src/part.c`), follower reload, snapshot/backup/restore preservation, local CLI `create --lossy` and `lossy` subcommands (`tools/tsdb-cli.c`), `tsdb-bench` flags (`tools/tsdb-bench.c`), and `tests/test_lossy.c`.
- **`1bae2a61` — Track L4a (Protocol 17, ABI 9, `tsdbd`, Cluster Replication):**
  - S5 single-marker `MK_LOSSY_CREATE`, W11 open-stuck WAL `wtail`, W12 non-blocking leader replay-floor guard, W13/W14 `SERIES_LOSSY_SET_MULTI`, W15 query/follower/snapshot/backup finer-entry gating.
  - `TSDB_ABI_VERSION` 9 (`tsdb_query_stats` `max_abs_error`, `max_rel_error`, `lossy_flags`), Protocol 17 ops 55–60, `TSDB_WRITE_EXACT` auth (`TSDB_RIGHT_RETENTION`), 112B `LAST_STATS`, `PL_CL_VERSION` 14 (120B `FWDR_TAIL`), compat triple `12 14 14`, `tsdb_lossy_series` Prometheus gauge, CLI approximate-answer notices.
- **`75c5852b` — Track L4b (Client Bindings & CLI `--server`):**
  - C client (`client/tsdb_client.[ch]`), CLI `--server` (`tools/tsdb-cli.c`), Rust (`rust-sys`/`rust`/`rust-embedded`), Python (`python-common`/`python`/`python-embedded` + `.pyi` stubs), Java (`java`/`java-embedded`/`java-native`).
- **Track L5 (Export/Import `LOSSY` Record, `crashfs` Sweep, `make lossy-mutants`, Docs):**
  - Optional `REC_LOSSY` (kind 6, stream version 1) in `tools/dump.c`, post-export history re-check (`exporthistonce`), import invariants **X2–X6** and `--exact`, `docs/export-format.md`, `tests/test_export.c`, `tests/test_bkexport.c`.
  - `crashfs` power-loss sweep (`META -> LOSSY -> SERIES`) and W11 `wtail` test in `tests/test_lossy.c`, 11 planted mutants in `make lossy-mutants` wired into `tools/weekly-gate.sh` and `tests/data/gate-manifest.txt`.
  - Documentation in `AGENTS.md`, `docs/design.md`, and `docs/lossy-compression.md`.

---

## Track L4a: Network Protocol 17, `tsdbd` Server & Cluster Replication

Design reference: `docs/design-lossy.md` §5.5–§5.8, §6.

### 1. S5 Single-Marker Replication & Cluster Safety
- Replace the temporary `eng_jr || leader_open` refusal in `src/lossy.c` with a single atomic create marker (S5: one WAL marker carrying both series metadata and initial lossy config, with zero `MK_SERIES` emitted ahead of it) so failover or admission refusal can never split series creation from its lossy setting.
- Enforce **W12**: on a replicated leader, a finer lossy change immediately returns `TSDB_ERR_UNAVAILABLE` (without blocking) while the members' replay floor is unknown or below `wtail_from`.
- Enforce **W11** for open-stuck WAL segments (`src/memtable.c`): build `wtail` entries from every row in any segment replay cannot remove, not just the memtable.
- Enforce **W15** across queries, followers, snapshots, and backup cuts: never pair a view's rows with a finer entry installed after the view was taken (query snapshot cap, follower `MANIFEST` gating, snapshot/backup retry if a finer change ran between hold and barrier).
- Add `SERIES_LOSSY_SET_MULTI` batching (W13/W14) with `TSDB_ERR_PARTIAL` and `TSDB_ERR_INDETERMINATE` semantics.
- Add leader-to-replica replication tests in `tests/test_replica.c` / `tests/test_lossy.c` (emission, apply, idempotent replay, restart, failover, and planted mutants `createtwomarkers`, `finernofloor`, `lossyfinerearly`).

### 2. Query Approximate-Answer Metadata (`TSDB_ABI_VERSION` 8 → 9)
- Append `max_abs_error` (`double`), `max_rel_error` (`double`), and `lossy_flags` (`uint32_t` + 4-byte pad) to `tsdb_query_stats` in `include/tsdb.h` and bump `TSDB_ABI_VERSION` to 9.
- Propagate bounds via atomic max / bitwise OR (invariant **A1**, never sum) through `qstats_fold`, `latest`, multi-series queries, and cluster forwarding tails.
- Print approximate-answer notices in `tsdb` CLI after `query` and `latest` (e.g., `values within ±0.005 (lossy)`).

### 3. Wire Protocol 17 & `tsdbd` Server
- Bump `TSDB_PROTOCOL_VERSION` to 17 (`include/tsdb_protocol.h`, `src/compat_triple.h`, `docs/compatibility.md`).
- Add wire ops: `SERIES_CREATE_LOSSY`, `SERIES_LOSSY_GET`, `SERIES_LOSSY_HISTORY`, `SERIES_LOSSY_SET`, `SERIES_LOSSY_SET_MULTI`, `SERIES_LOSSY_BOUND`, plus `TSDB_WRITE_EXACT` write flag and 112-byte `LAST_STATS` on protocol-17 connections.
- Wire request routing, forwarding (`server/fwd.c`, `server/fwdreq.c`), and authorization grants (`server/auth.c`: `TSDB_WRITE_EXACT` requires both write and lossy-admin permission per P8/D8).
- Add Prometheus metrics (`tsdb_lossy_series` per volume, estimated value bytes saved) in `server/metrics.c`.
- Add protocol/server/cluster tests in `tests/test_wire.c`, `tests/test_server.c`, `tests/test_auth_ops.c`, and `tests/test_cluster.c`.

---

## Track L4b: Client Bindings (C, Rust, Python, Java) & CLI `--server`

- **C client (`client/tsdb_client.[ch]`, `client/tsdb_pack.c`):** Add protocol-17 calls, `TSDB_WRITE_EXACT` write helpers, `LAST_STATS` error-bound parsing, and client-side `SERIES_LOSSY_SET_MULTI` framing (W14).
- **CLI `--server` (`tools/tsdb-cli.c`):** Extend `create --lossy` and `lossy <series> [SPEC [--from TS]]` to work over `--server`, and print approximate-answer bounds on remote `query`/`latest`.
- **Rust (`client/rust-sys/`, `client/rust-embedded/`, `client/rust/`):** Update `TSDB_ABI_VERSION == 9` and `tsdb_query_stats` layout in `client/rust-sys/tests/layout.rs`, bind the lossy APIs in embedded and network/cluster clients (`exec` per-frame unit for multi-set, W14).
- **Python (`client/python-embedded/`, `client/python/`):** Expose opt-in lossy creation, setting, inspection, and query error bounds; verify `make test-python`.
- **Java (`client/java-embedded/`, `client/java/`):** Update `LayoutTest.java` for ABI 9, expose opt-in lossy APIs and query error bounds in embedded (FFM) and network clients; verify `make test-java` and `make test-java-embedded`.
- Run full `make test-clients` and `make integration-tests`.

---

## Track L5: Export / Import `LOSSY` Record & Hardening

### 1. Export / Import (`tools/dump.c`, `docs/export-format.md`)
- Emit an optional `LOSSY` record right after each lossy series' `SERIES` record (before `STATES` and `CHUNK`), keeping stream version 1 so older binaries skip it cleanly.
- Re-read `tsdb_series_lossy_history` after exporting a series' rows and fail if it grew mid-export (prevents undocumented coarse rows; mutant `exporthistonce`).
- Implement import invariants **X2–X6**:
  - **X2:** New series with a `LOSSY` record is created with its full history in one step and written via `TSDB_WRITE_EXACT` (byte-faithful round-trip).
  - **X3:** Defer series creation / retention / volume-add from `SERIES` record to the next known record (`LOSSY` / `STATES` / `CHUNK` / end).
  - **X4:** Series without a `LOSSY` record uses target settings (or `--exact` for repair import).
  - **X5:** Existing series with a `LOSSY` record (`--merge` / `--replace` / rerun) is accepted only when the target's history covers every row's bound, checked before writing any row.
  - **X6:** Never mix exact and rounded rows in the same batch; carry write flags into `tsdb_replace_range_ex`.
- Update `docs/export-format.md` and `tests/test_export.c` (plus `bkexport` lossy round-trip test in `tests/test_bkexport.c`).

### 2. Durability, Fault Injection & Documentation Hardening
- Add a `crashfs` power-loss sweep in `tests/test_lossy.c` covering `META` → `LOSSY` → `SERIES` at every syscall boundary, with planted mutants (`createseriesfirst`, `createorphankeep`, `lossyfinerearly`, `finernoguard`, `wtailnoclass`, `exporthistonce`, `createtwomarkers`, `finernofloor`, `importmergeany`, `importbatchmix`, `importreplaceround`) and a `make lossy-mutants` target wired into `tools/weekly-gate.sh` and `tests/data/gate-manifest.txt`. (The six additional import-specific mutant names listed in `docs/design-lossy.md` §5.7 — `importhistlate`, `importretentionearly`, `importserverearly`, `importcheckrows`, `importcheckheader`, `importflagearly` — are covered directly by `tests/test_export.c` assertions rather than separate mutant hooks.)
- Document `src/lossy.[ch]`, the `LOSSY` file, `MK_LOSSY`, and the lock hierarchy (`create_lock` > `VOLUMES` OFD WRLCK > `flush_lock` > `cls_rw` > `series.append_lock` > `lossy_lock` > `meta_lock` > `lossy_rw`) in `AGENTS.md` and `docs/design.md`.
- Add user-facing documentation (`docs/lossy-compression.md`) covering opt-in modes, error bounds (`STEP10`, `STEP2`, `MANTISSA`, Option B `BOUND`), `±e` aggregation caveats, client APIs, and export/import behavior. (`tsdb series requantize` remains deferred per D11.)
