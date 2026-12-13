<!-- SPDX-License-Identifier: Apache-2.0 -->
# tsdb v0.12.0 Core Design

This document specifies the storage, query, wire protocol, and HA idempotency design for tsdb v0.12.0.
Because tsdb is pre-1.0, v0.12.0 makes clean breaking bumps to the on-disk format (`FORMAT_VERSION = 11`)
and wire protocol (`TSDB_PROTOCOL_VERSION = 16`, `TSDB_PROTOCOL_MIN = 16`, `TSDB_ABI_VERSION = 8`)
without legacy data migration shims.

---

## 1. Duplicate-by-Default Timestamps & Opt-in `UNIQUE_TS`

### 1.1 Data Model & C API (`include/tsdb.h`)

- **Default (flags = `0`)**: A series allows multiple rows at the exact same millisecond timestamp.
  Rows at equal timestamps are preserved in **insertion order**:
  - Within a single batch: earlier array index precedes later array index (stable sort).
  - Across batches / memtables / parts: older parts (lower block number) precede newer parts
    (higher block number), and parts precede memtables.
  - Queries in `TSDB_ASC` order emit all rows at timestamp `T` in insertion order; `TSDB_DESC`
    emits the exact reverse of `TSDB_ASC`.
- **Opt-in unique timestamps (`TSDB_SERIES_UNIQUE_TS = 1u << 0`)**:
  - Preserves the v0.11.0 ReplacingMergeTree last-write-wins behavior: `(series, ts)` is unique,
    the later write replaces the earlier one, and queries never return duplicate timestamps.
- **Immutability**: Series flags are stored in per-volume `SERIES` metadata (byte 7 of each record,
  previously reserved `0`) and replicated in `MK_SERIES`. Flags are immutable after creation.
- **API additions**:
  ```c
  enum {
      TSDB_SERIES_UNIQUE_TS = 1u << 0,
  };

  int tsdb_series_create_ex(tsdb *db, const char *name, tsdb_type type, const char *path,
                            uint32_t flags, tsdb_sid *id);
  int tsdb_series_flags(tsdb *db, tsdb_sid id, uint32_t *flags);
  ```
  - `tsdb_series`, `tsdb_series_at`, and `tsdb_series_create` keep their signatures and create
    series with `flags = 0` (duplicate-by-default).
  - Passing unknown flag bits, passing `TSDB_SERIES_UNIQUE_TS` with `TSDB_COUNTER`, or calling
    `tsdb_series_create[_ex]` on an existing series with a different `type` or `flags` returns
    `TSDB_ERR_INVALID`. `tsdb_series_lookup` returns any existing series regardless of type/flags.

### 1.2 Engine & Query Invariants

- **Timestamp codecs (`src/codec.c`, `src/part.c`)**:
  - `UNIQUE_TS` and `TSDB_COUNTER` series have strictly increasing timestamps per granule (`delta > 0`),
    decoded with `block_decode_ts_sorted`.
  - Duplicate-allowing series have non-decreasing timestamps per granule (`delta >= 0`), decoded with
    `block_decode_ts_nondec` (which permits `delta == 0` while still rejecting negative deltas and
    int64 wrap-around).
  - Granule index (`src/gindex.c`) allows `g[i].ts_min == g[i - 1].ts_max` for non-decreasing series.
- **Memtable, Insert, and Merge (`src/memtable.c`, `src/insert.c`, `src/merge.c`)**:
  - `mt_finish`, `add_run_*`, and `merge.c` dispatch on the series mode:
    - `UNIQUE_TS`: collapse equal timestamps keeping the newest write (highest priority / last index).
    - Dup-allowing: retain every row in `(ts, priority, insertion_order)`.
    - `TSDB_COUNTER`: coalesce equal timestamps by summing deltas (see §2).
- **Aggregates over overlapping parts (`src/query.c`)**:
  - `snapshot_prepare` filters out any tombstoned granules into clean `mem_run`s first.
  - For dup-allowing series, remaining granules and memruns never overwrite each other; counts,
    sums, min, max, and spread moments are strictly additive across overlapping parts, so `bq_dense`
    can use granule statistics and parallel granule workers even when parts overlap without tombstones.
  - For `UNIQUE_TS` and `TSDB_COUNTER`, overlapping clusters merge through `merge_stream` so
    replaced rows are excluded (`UNIQUE_TS`) and same-ms deltas are coalesced (`TSDB_COUNTER`)
    before computing `count`, `min`, `max`, and `spread`.
- **Latest (`src/latest.c`, `src/ltab.c`)**:
  - `tsdb_latest` always matches the last non-null row (or last row when `with_nulls != 0`) of
    ascending `tsdb_query_values(series, cutoff, end)`.
  - For `UNIQUE_TS`, a null at timestamp `T` hides older values at `T` so `with_nulls == 0` searches `< T`.
  - For dup-allowing series, a null row at `T` does not hide earlier non-null rows at `T`; `latest`
    returns the newest non-null row at `T` (only searching `< T` if all rows at `T` are null).
  - For `TSDB_COUNTER`, `latest` returns the coalesced sum of all live non-null deltas at the
    greatest timestamp `T` (or null/lower timestamp if all rows at `T` are null).
- **TWA (`src/twa.c`)**:
  - Zero-duration segments (`dt == 0` between duplicate timestamps) contribute `0` area and `0`
    `covered_ms` (explicitly guarded so infinite/NaN values over `dt == 0` do not manufacture NaN
    via `inf * 0.0`). Overlapping parts of dup-allowing series merge without deduplicating.
- **Delete & Replace (`src/delete.c`)**:
  - `tsdb_delete_range` deletes all rows of the series in `[start, end)` regardless of duplicates.
  - `tsdb_replace_range` atomically deletes `[start, end)` and inserts the replacement rows under
    the series' mode (dup-allowing, `UNIQUE_TS`, or `TSDB_COUNTER`).

---

## 2. Fast Persistent Counter (`TSDB_COUNTER`)

### 2.1 Type & Semantics

- Added to `enum tsdb_type`:
  ```c
  TSDB_COUNTER = 5, /* persistent int64 delta counter; same-ms writes coalesce by summing */
  ```
- Storage width: 8 bytes (`int64_t`), wire width 8 bytes, null sentinel `INT64_MIN` (`NULL_I64`).
- `type_is_int(TSDB_COUNTER)` is true; uses `BLK_INT_FOR`/`BLK_INT` codecs and exact 128-bit
  integer granule statistics (`isum`, `imin`, `imax`, `isq`).
- **Coalescing rule for same-millisecond writes**:
  - Non-null deltas at identical `(series, ts)` are summed with signed 64-bit saturating arithmetic
    clamped to `[INT64_MIN + 1, INT64_MAX]` (never saturating onto `INT64_MIN`, which is `NULL_I64`).
  - Null handling: `null + x = x`, `x + null = x`, `null + null = null`.
  - Coalescing occurs on memtable read (`mt_finish`), memtable flush (`mt_write`), direct insert
    (`insert.c`), part merge (`merge.c`), and query merge (`query.c`, `latest.c`, `twa.c`), so
    queries see identical coalesced values before and after flush/compaction.
- **Convenience helpers** (`include/tsdb.h` and `client/tsdb_client.h`):
  ```c
  int tsdb_counter_add(tsdb *db, tsdb_sid series, int64_t ts, int64_t delta);
  int tsdb_counter_add_batch(tsdb *db, tsdb_sid series, const int64_t *ts, const int64_t *deltas, size_t n);
  int tsdb_counter_total(tsdb *db, tsdb_sid series, int64_t start, int64_t end, int64_t *total);
  ```
  `tsdb_counter_total` returns the exact clamped `int64_t` sum of deltas over `[start, end)` (`0`
  if empty; `TSDB_ERR_INVALID` if the series is not `TSDB_COUNTER`). `tsdb_counter_add` and
  `tsdb_counter_add_batch` return `TSDB_ERR_INVALID` if the series is not `TSDB_COUNTER` or if any
  delta is `INT64_MIN` (the reserved `NULL_I64` sentinel; explicit null writes still go through
  `tsdb_insert_values` with a validity bitmap). Standard `tsdb_insert_values`,
  `tsdb_query_values`, `tsdb_query_agg*`, `tsdb_query_spread*`, `tsdb_query_twa*`, `tsdb_query_lttb*`,
  and `tsdb_latest` all support `TSDB_COUNTER`.

---

## 3. HA Session-Seq Retry Idempotency

Because duplicate-allowing series and `TSDB_COUNTER` are **not** naturally idempotent under client
retries after disconnects, timeouts, or leader failovers, v0.12.0 introduces per-volume session
deduplication.

### 3.1 Per-Volume Session Table (`src/session.c`)

- Each volume (`eng`) maintains a bounded LRU hash table of at most `TSDB_SESSION_TAB_MAX = 4096`
  client sessions.
- Each entry stores:
  - `uint8_t session[16]` (client-generated random non-zero 128-bit session id)
  - `uint64_t high_seq` (highest committed sequence number for this session on this volume)
  - `uint64_t mask` (64-bit sliding bitmap where bit `k` is set iff `high_seq - k` was committed;
    handles out-of-order/pipelined retries up to 64 seqs without false deduplication)
- **Check `(session, seq)`**:
  - If `session` not in table or `seq > high_seq`: not yet committed.
  - Else if `high_seq - seq < 64`: committed iff `(mask >> (high_seq - seq)) & 1`.
  - Else (`high_seq - seq >= 64`): committed (older than window).
- **Concurrency safety**: Per-volume striped session locks serialize concurrent writes/retries
  from the same `session` so two racing retries of `(session, seq)` never both pass the check.

### 3.2 Crash Atomicity, Snapshots, and Cluster Replication

- **Small writes (WAL)**: When a write carries `(session, seq)`, it is encoded as `WAL_KIND_COL`
  with flag `WAL_COL_SESSION = 16u`, embedding `u8 session[16], u64 seq` (24 bytes) immediately
  after the 16-byte `WAL_COL_HDR` inside the **same checksummed WAL record** as the rows.
- **Large writes / Delete / Replace (`MK_COMMIT`)**: Carries flag `MKC_SESSION = 1u` with a counted
  list `u16 nsessions, u16 0, nsessions x { u8 session[16], u64 seq }` inside the `MK_COMMIT` marker
  payload (supporting `p2_run_batch` group commits of up to 32 concurrent leader inserts).
- **Standalone large writes (`txn_*.intent`)**: When a standalone `parts_commit` carries `(session, seq)`,
  it always writes a `txn_*.intent` file (even for `n == 1`) carrying a `session <32-hex> <seq>` line.
  Renames complete, `MK_SESSION` (or `SESSIONS`) is persisted, and only then is the intent unlinked;
  on crash recovery, `intents_recover` finishes both the renames and recording `(session, seq)` into
  `sess_tab`, eliminating any split-brain window.
- **In-flight window bound**: Clients MUST keep at most 64 unacknowledged idempotent write frames in
  flight per session (draining before sending the 65th) so no failed seq can fall behind the 64-seq
  sliding bitmap while newer seqs commit. Retrying a `TSDB_ERR_PARTIAL` multi-volume batch with the
  same `(session, seq)` and `attempt + 1` is safe because deduplication is per-volume.
- **Persistence across WAL retirement (`SESSIONS` file)**:
  - Before retiring flushed WAL segments (and on clean close), the volume atomically writes a
    checksummed `SESSIONS` file (magic `"TSDBSES1"`, entry count, entries, xxh64 checksum) via
    temp file + fdatasync + rename + dir sync.
  - On volume open: load `SESSIONS`, then replay WAL segments (updating `sess_tab` from
    `WAL_COL_SESSION`, `MKC_SESSION`, and `MK_SESSION` records).
- **Cluster replication & snapshots**:
  - Followers apply `WAL_COL_SESSION`, `MKC_SESSION`, and `MK_SESSION` from the replicated log
    into their own `sess_tab`, so a promoted leader already knows every committed `(session, seq)`.
  - `snap_make` / `snap_install` include `SESSIONS` as `SNAP_SESSIONS = 9` in `SNAPMAN`.
  - Forwarding envelope (`server/fwdreq.h`) bumps `FWDR_MAGIC` to `"FWD2"` (`FWDR_ENV = 56`)
    carrying `u8 session[16]` from entry node to volume owner.

---

## 4. Wire Protocol 16 (`include/tsdb_protocol.h`)

- `TSDB_PROTOCOL_VERSION = 16`, `TSDB_PROTOCOL_MIN = 16`.
- `tsdb_wire_width(type)`: `1` for `BOOL (3)`, `8` for `FLOAT64 (1)`, `INT64 (2)`, `COUNTER (5)`,
  `4` for `FLOAT32 (0)`, `STATE (4)`.
- **`HELLO` (op 1)**:
  - Request: `u32 version` (4 bytes, no session) OR `u32 version, u8 session[16]` (20 bytes, non-zero session).
  - Reply: unchanged (`u32 version, u16 flags, u16 n, n x (u8 len, mechanism)`).
- **`SERIES_CREATE` (op 12)** *(breaking layout change)*:
  - Request: `u8 type, u8 flags, u16 len, name[len], u16 plen, path[plen]`
  - Reply: `u64 id`
- **`SERIES_FLAGS` (op 53)**:
  - Request: `u64 id`
  - Reply: `u32 flags`
  - Requires `TSDB_RIGHT_READ` on `id`.
- **`SERIES_LIST` (op 54)**:
  - Request: `u32 limit, u16 prefix_len, u16 flags, u64 cursor, prefix[prefix_len]`
    (`limit == 0` defaults to `1000`, capped at `TSDB_SERIES_LIST_MAX = 65536`; `flags` must be `0`;
    `cursor` is the **inclusive minimum `tsdb_sid`** to scan from, `0` to start from the beginning).
  - Reply: `u64 next_cursor, u32 count, count x { u64 id, u8 type, u8 flags, u16 name_len, name[name_len] }`
    (`next_cursor == 0` when exhausted; otherwise pass as `cursor` on the next call; filtered by
    `TSDB_RIGHT_READ` grants; ascending `(volume, local_id)` across all open volumes on the node).
- **`TSDB_OP_SERIES` (op 2)**: Unchanged wire layout; creates float32 series with `flags = 0`.
- **Idempotent writes (`TSDB_IDEMP = 4`, `TSDB_IDEMP_HEADER = 16`)**:
  - `INSERT_VALUES` (op 14) with `flags & TSDB_IDEMP`:
    `TSDB_VALUES_HEADER` (16 B) + `u64 seq, u32 attempt, u32 0` (16 B) + unpacked or packed payload.
    All v0.12.0 clients should send float32 inserts via `INSERT_VALUES` with `TSDB_IDEMP` (even when
    unpacked) rather than legacy `TSDB_OP_INSERT` (op 4) so float32 retries are idempotent.
  - `REPLACE_RANGE` (op 26) with `flags & TSDB_IDEMP`:
    `TSDB_REPLACE_HEADER` (32 B) + `u64 seq, u32 attempt, u32 0` (16 B) + unpacked payload.
  - `DELETE_RANGE` (op 25): 24 B (no idemp) or 40 B (`u64 series, i64 start, i64 end, u64 seq, u32 attempt, u32 0`).
  - Clients generate a random 16-byte `session` once per client instance, send it in `HELLO`
    (reusing it across reconnects/failovers), assign strictly increasing `seq >= 1` per write frame
    with `attempt = 0`, and increment `attempt` on every retry.
