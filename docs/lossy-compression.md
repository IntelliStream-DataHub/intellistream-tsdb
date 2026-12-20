<!-- SPDX-License-Identifier: AGPL-3.0-only -->
# Opt-in Error-Bounded Lossy Compression

tsdb is **100% lossless by default**. Every series created through standard APIs, clients, or `tsdb create` stores
exact bit-for-bit IEEE-754 values (`TSDB_LOSSY_NONE`) and creates no lossy metadata.

For `float32` and `float64` sensor or telemetry series where exact least-significant noise bits are not meaningful,
you can opt in per series to error-bounded lossy compression with a strict, documented worst-case error guarantee on
every stored value.

## Modes and Error Guarantees

Values are quantized or smoothed **once on write** (before the WAL). Flushes, merges, snapshots, replication, and
queries operate on the stored values and never re-round them. Special values (`NaN`, `±Inf`, `NULL`) are
preserved unchanged; `-0.0` is normalized to `+0.0`.

| CLI spec | Mode | Worst-case error per value | Valid range | Best for |
|---|---|---|---|---|
| `none` | `TSDB_LOSSY_NONE` | `0` (exact lossless) | Default | Counters, exact measurements, financial/audit data |
| `step10:d` | `TSDB_LOSSY_STEP10` | `±0.5 × 10^-d` (absolute) | `f32: -6..10`, `f64: -6..15` | Fixed decimal precision (e.g. `step10:2` = `0.01` step, `±0.005`) |
| `step2:d` | `TSDB_LOSSY_STEP2` | `±0.5 × 2^-d` (absolute) | `f32: -10..24`, `f64: -10..30` | Binary fixed-point steps (exact IEEE-754 powers of two) |
| `mantissa:m` | `TSDB_LOSSY_MANTISSA` | `±2^-(m+1) × max(\|v\|, min_normal)` (relative) | `f32: 1..22`, `f64: 1..51` | Signals spanning many orders of magnitude |
| `bound:e` | `TSDB_LOSSY_BOUND` | `±e` (absolute, `e > 0`) | `f32: 1e-30..1e35`, `f64: 1e-290..1e300` | **Highest compression** on smooth/noisy sensors (adaptive `arb-q` + integer-slope PLA, encoded via `BLK_QUANT_STEP`) |
| `deadband:e[:gap]` | `TSDB_LOSSY_DEADBAND` | `±e` step-hold (`e >= 0`; `0` = store-on-change) | Client-side only | Slow or flat sensors (valves, setpoints, temperatures); drops redundant rows before sending |
| `swingdoor:e[:gap]` | `TSDB_LOSSY_SWINGDOOR` | `±e` linear corridor (`e >= 0`) | Client-side only | Smooth drifting signals (ramps, tank levels, boilers); keeps only corner points |

> **Sign convention for `step10` and `step2`**: positive `d` means finer fractional steps (`step10:1` -> step `0.1`,
> `±0.05`; `step10:2` -> step `0.01`, `±0.005`); `d = 0` means integer rounding (`step = 1.0`, `±0.5`); negative `d`
> means coarser multiples (`step10:-1` -> step `10.0`, `±5.0`).

### Why `bound:e` Compresses Much Better Than Grid Rounding

Grid rounding (`step10` / `step2`) rounds each sample independently to the nearest grid line, so a noisy signal hovering
near a midpoint still oscillates between two grid levels. `bound:e` guarantees the same strict per-sample error bound
`|stored - raw| <= e` while fitting piecewise constant/linear segments within the `±e` corridor (and storing step
indices losslessly in `BLK_QUANT_STEP`). In measurements (`docs/design-lossy.md`), `bound:e` compresses smooth signals
to roughly `0.04–1.0` bits/value (versus `1.5–5.6` bits/value on noisy chunks) while staying strictly inside `±e`.

## Aggregation Caveats (`±e`)

Every query returns conservative error bounds in `tsdb_query_stats` (`max_abs_error`, `max_rel_error`, `lossy_flags`)
and the CLI prints a notice whenever any lossy range was read (e.g. `values within ±0.05 (lossy)`).

Keep these statistical properties in mind:

- **Individual values, `min`, `max`, percentiles**: each stays within the per-value bound `±e` (absolute modes) or
  `±2^-(m+1) × max(|v|, min_normal)` (`mantissa:m`).
- **`mean`, `twa`**: within `±e` for absolute modes (`step10`, `step2`, `bound`). For `mantissa:m`, per-sample error is
  `e_i = 2^-(m+1) × max(|v_i|, min_normal)`, so the error in `mean`/`twa` is bounded by the (time-weighted) mean of `e_i`
  — which can be much larger than `2^-(m+1) × |mean|` when large positive and negative values cancel out.
- **`sum` over `N` samples**: worst-case error scales linearly as **`±N × e`** for absolute modes (or `sum(e_i)` for
  `mantissa:m`). For example, summing 100,000 samples
  of a steady `20.04` signal rounded to `step10:1` (`20.0`, bias `-0.04` per sample) produces a cumulative error of
  `-4,000`. Do **not** enable lossy compression on series whose values are integrated by `sum` unless `N × e` is
  acceptable — or use a `counter` / exact `float64` series for cumulative totals.
- **`count`**: unaffected (tsdb's phase-Q lossy modes keep every timestamp and never drop rows).

## CLI Usage

Works both locally (`tsdb <dir> ...`) and against a running server (`tsdb ... --server HOST:PORT`):

```sh
# Create a lossless series (default — no --lossy flag)
tsdb /var/lib/tsdb create sensor.raw --type float64

# Create an opt-in lossy series with ±0.05 bound (Option B)
tsdb /var/lib/tsdb create sensor.temp --type float32 --lossy bound:0.05

# Create over --server (Protocol 17)
tsdb create sensor.pressure --type float64 --lossy step10:2 --server 127.0.0.1:4242

# Inspect current lossy setting and full history
tsdb /var/lib/tsdb lossy sensor.temp

# Change setting coarser (immediate, effective from timestamp or now)
tsdb /var/lib/tsdb lossy sensor.temp step10:0 --from 1700000000000

# Change setting finer or back to exact lossless (automatically placed past newest row and now)
tsdb /var/lib/tsdb lossy sensor.temp none

# Queries automatically print approximate-answer bounds on stderr
tsdb /var/lib/tsdb query sensor.temp now-1h now raw
# ... values within ±0.05 (lossy)
```

## Client APIs

All four language bindings expose opt-in lossy creation, setting changes, history/bound inspection, exact-write flags
(`TSDB_WRITE_EXACT`), and query error bounds on `QueryStats`:

- **C (`include/tsdb.h`, `client/tsdb_client.h`)**: `tsdb_series_create_lossy`, `tsdb_series_create_lossy_history`,
  `tsdb_series_set_lossy`, `tsdb_series_set_lossy_multi`, `tsdb_series_lossy`, `tsdb_series_lossy_history`,
  `tsdb_series_lossy_bound`, `tsdb_lossy_rule_add`, `tsdb_lossy_rule_drop`, `tsdb_lossy_rule_list`,
  `tsdb_requantize` (offline embedded library), `tsdb_insert_values_ex(..., TSDB_WRITE_EXACT)`,
  `tsdb_replace_range_ex(..., TSDB_WRITE_EXACT)` (and `tsdbc_*` equivalents over Protocol 17, except `tsdb_requantize`).
- **Rust (`tsdb_client`, `tsdb-embedded`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `LossySelector`, `LossyRule`,
  `LOSSY_RULE_EXISTING`, `LOSSY_RULE_ALL_VOLUMES`, `WRITE_EXACT`, `create_lossy_series`,
  `create_lossy_series_history`, `set_lossy`, `set_lossy_multi`, `series_lossy`, `series_lossy_history`,
  `series_lossy_bound`, `lossy_rule_add`, `lossy_rule_drop`, `lossy_rule_list`,
  `insert_series_values_ex(..., WRITE_EXACT)`, `insert_values_ex(..., WRITE_EXACT)`,
  `replace_range_ex(..., WRITE_EXACT)`.
- **Python (`tsdb_client`, `tsdb_embedded`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `LossyRule`,
  `LOSSY_RULE_EXISTING`, `LOSSY_RULE_ALL_VOLUMES`, `create_lossy_series`, `create_lossy_series_history`, `set_lossy`,
  `set_lossy_multi`, `series_lossy`, `series_lossy_history`, `series_lossy_bound`, `lossy_rule_add`,
  `lossy_rule_drop`, `lossy_rule_list`, `insert_series_exact`, `replace_range_exact`.
- **Java (`ai.intellistream.tsdb`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `LossyRule`
  (`SEL_ALL`, `SEL_PREFIX`, `SEL_NAME`, `SEL_GLOB`, `FLAG_EXISTING`, `ALL_VOLUMES`), `LossyConfig.WRITE_EXACT`,
  `createLossySeries`, `createLossySeriesHistory`, `setLossy`, `setLossyMulti`, `seriesLossy`,
  `seriesLossyHistory`, `seriesLossyBound`, `lossyRuleAdd`, `lossyRuleDrop`, `lossyRuleList`,
  `insertSeriesValuesExact` / `insertSeriesValuesEx(..., LossyConfig.WRITE_EXACT)`,
  `replaceRangeExact` / `replaceRangeEx(..., LossyConfig.WRITE_EXACT)`.

Client-side filter helpers (Apache-2.0, identical keep/drop decisions across every client via
`tests/data/lossy_filter_vectors.json`):

- **C (`client/tsdb_filter.h`, `client/tsdb_client.h`, `client/tsdb_spool.h`)**: `tsdb_filter_cfg`,
  `tsdb_filter_init`, `tsdb_filter_push_f64` / `_f32` / `_null`, `tsdb_filter_flush`, `tsdb_filter_batch_*`,
  `tsdb_filter_query_warning`, `tsdbc_series_create_filtered`, `tsdbc_filter_declare`,
  `tsdbc_insert_series_filtered`, `tsdbc_spool_set_filter`.
- **Rust (`tsdb_client`)**: `FilterConfig::{store_on_change, deadband, swing_door}`, `SeriesFilter`,
  `create_series_filtered`, `declare_filter`, `insert_series_filtered`, `Spool::set_filter`,
  `QueryStats::lossy_warning`.
- **Python (`tsdb_client`)**: `LossyConfig.{deadband, swingdoor}`,
  `SeriesFilter.{store_on_change, deadband, swing_door}`, `Client.create_series_filtered`,
  `Client.declare_filter`, `Client.insert_series_filtered`, `Spool.set_filter`, `QueryStats.lossy_warning()`.
- **Java (`tsdb-client`, `tsdb-client-native`)**: `LossyConfig.{deadband, swingdoor}`,
  `SeriesFilter.{storeOnChange, deadband, swingDoor}`, `createSeriesFiltered`, `declareFilter`,
  `insertSeriesFiltered`, `TsdbSpool.setFilter`, `QueryStats.lossyWarning()`.
- **Pulsar sink (`connectors/pulsar`)**: `filterMode` (`none` default, `store-on-change`, `deadband`,
  `swingdoor`), `filterBand`, `filterMaxGapMs`.

Age-based summary policy APIs (Phase D, Protocol 17 ops 64–68):

- **C (`include/tsdb.h`, `client/tsdb_client.h`)**: `tsdb_summary_policy`, `tsdb_summary_rule`,
  `TSDB_SUMMARY_MIN_HORIZON_MS`, `TSDB_SUMMARY_MIN_INTERVAL_MS`, `TSDB_SUMMARY_MAX_INTERVAL_MS`,
  `TSDB_QOPT_APPROXIMATE`, `TSDB_ERR_SUMMARIZED`, `TSDB_LOSSY_F_SUMMARY`, `TSDB_LOSSY_F_SUMMARY_APPROX`,
  `tsdb_series_set_summary`, `tsdb_series_summary`, `tsdb_summary_rule_add`, `tsdb_summary_rule_drop`,
  `tsdb_summary_rule_list` (and `tsdbc_*` equivalents over Protocol 17).
- **Rust (`tsdb_client`, `tsdb-embedded`)**: `SummaryPolicy`, `SummaryRule`, `QueryOpts::approximate`,
  `TwaOpts::approximate`, `series_set_summary`, `series_summary`, `summary_rule_add`, `summary_rule_drop`,
  `summary_rule_list`.
- **Python (`tsdb_client`, `tsdb_embedded`)**: `SummaryPolicy`, `SummaryRule`, `approximate=True` on
  bucketed/group/bounds/spread/twa/multi queries, `series_set_summary`, `series_summary`, `summary_rule_add`,
  `summary_rule_drop`, `summary_rule_list`.
- **Java (`tsdb-client`, `tsdb-client-native`, `tsdb-embedded`)**: `SummaryPolicy`, `SummaryRule`,
  `QueryOptions.allowApproximate()`, `TwaOptions.allowApproximate()`, `seriesSetSummary`, `seriesSummary`,
  `summaryRuleAdd`, `summaryRuleDrop`, `summaryRuleList`.
- **Pulsar sink (`connectors/pulsar`)**: dead-letters writes rejected with `TSDB_ERR_SUMMARIZED` using reason
  `"below_summary_horizon"` and increments `tsdb_dead_lettered_below_summary_horizon`.

## Downsampling by Age (Summary Granules)

By default, **tsdb never downsamples old data** (`summarize_after_ms == 0, interval_ms == 0`: 100% lossless).
When you want to keep recent readings at full resolution and roll older history down to compact summaries,
configure an **age-based summary policy** on a series or via a summary rule:

- **How it works (`FORMAT_VERSION` 13):** once you set `summarize_after_ms` (at least 3 days,
  `TSDB_SUMMARY_MIN_HORIZON_MS`) and `interval_ms` (1 minute to 1 day, dividing both 1 day UTC and the volume's
  `partition_ms`), readings older than the horizon are **immediately** served through a canonical logical view and
  rewritten in the background into compact **`GT_SUMMARY`** granules. Supported types: `float32`, `float64`,
  `int64`, and `counter` (`bool` and `state` are refused; once set, a non-zero `interval_ms` cannot be changed to
  a different non-zero interval).
- **What queries return:**
  - **Aligned buckets** (multiples of `interval_ms`) combine canonical summaries directly and stay fast.
  - **Finer or unaligned buckets** are refused by default (`TSDB_ERR_INVALID` naming the summary interval) so
    you never get misleading precision silently. Pass `--approximate` (`TSDB_QOPT_APPROXIMATE` /
    `approximate=True` / `allowApproximate()`) to count each summary interval whole in its start bucket.
  - **Raw reads** return the interval's **2 real end rows** (the first and last row of each summarized interval).
  - **`latest`** stays exact, and **retention** expires a summary interval only once the whole interval is past
    the cutoff. `tsdb_query_stats` reports `rows_from_summary`, `granules_from_summary`, `TSDB_LOSSY_F_SUMMARY`,
    and `TSDB_LOSSY_F_SUMMARY_APPROX`.
- **Late writes and deletes (`TSDB_ERR_SUMMARIZED`):** inserts, replaces, and partial deletes below the summary
  horizon are refused with `TSDB_ERR_SUMMARIZED` (`-20`), while **whole-interval deletes** are allowed. The Pulsar
  sink dead-letters records refused for this reason with property `tsdb-error=below_summary_horizon` and counts
  them in `tsdb_dead_lettered_below_summary_horizon`.
- **Backups and export/import:** `tsdb export` writes a **non-optional** `REC_SUMMARY` record (kind 7,
  `REC_F_OPTIONAL == 0`), so older readers refuse the stream instead of silently dropping summary data.
- **Clusters and EC:** on replicated volumes, the leader builds the canonical summary granules and ships them
  via `MK_COLD` (`MK_COLD_SUMMARY`), keeping every replica bit-identical across failovers (covered by
  `MK_DIGEST` and R10 re-encode).

```sh
# Summarize readings older than 30 days into 1-hour summary granules (works online with --server)
tsdb /var/lib/tsdb summarize set pump1.temp --after 30d --interval 1h
tsdb /var/lib/tsdb summarize rule add --prefix sensors/temp/ --after 30d --interval 1h --volume 0 --existing

# Aligned queries work normally; finer/unaligned buckets require --approximate
tsdb /var/lib/tsdb query pump1.temp now-60d now avg 1h
tsdb /var/lib/tsdb query pump1.temp now-60d now avg 15m --approximate
```

## Client-Side Filtering (Deadband, Store-on-Change, and Swinging Door)

**The server never drops or filters incoming rows itself.** Every series created through standard APIs stays
100% lossless (`TSDB_LOSSY_NONE`). When you want to reduce row count *before* data crosses the network, enable
a **client-side filter** in your application, store-and-forward spool, or Pulsar sink and declare it on the
series (`requires=lossyfilter` in `META`, 40-byte `LOSSY` record on disk, 32-byte wire record carrying `max_gap_ms`):

- **Store-on-change (`deadband:0[:max_gap]`):** drops consecutive equal readings (for example, a valve position
  that holds `100.0` for hours). Exact equality — zero error on step reconstruction.
- **Deadband (`deadband:e[:max_gap]`):** keeps a reading only when it differs from the last kept anchor by
  strictly more than `±e`. Best for slow or noisy sensors that hover near a flat value.
- **Swinging door (`swingdoor:e[:max_gap]`):** fits straight-line corridors of half-width `±e` and emits only
  corner points when a new sample closes the slope corridor. Best for ramps, tank levels, and boiler curves.
  *(Note: swinging door holds its latest pending point in memory until the next sample arrives or you call
  `flush` / `close`.)*
- **Forced heartbeat (`max_gap_ms`):** if `max_gap_ms > 0`, a sample arriving at least `max_gap_ms` after the
  last kept point is always emitted even if the value stayed inside the band. `0` means unbounded.
- **When to use filters vs quantization:** quantization (`bound:e`, `step10:d`) keeps *every* timestamp and shrinks
  bytes on disk (especially good for high-rate vibration or regular-grid analytics). Client-side filters drop
  redundant *rows* and cut network traffic, WAL writes, and memory on slow or smooth telemetry.

### Important: Always Use TWA on Filtered Series

Because client-side filters drop rows while a signal stays flat or linear, **row `count`, `sum`, and plain
`mean` reflect kept rows only** — a steady signal held for 10 hours might appear as just 2 rows. Use
time-weighted average instead:

- **Deadband / store-on-change:** `twa` (step-forward hold) stays within `±e` (`0` for store-on-change).
- **Swinging door:** `twa --linear` (linear interpolation between corner points) stays within `±e`.

Queries spanning a declared filter (including **empty ranges** where samples were dropped after the last stored
row) set `TSDB_LOSSY_F_DEADBAND` / `TSDB_LOSSY_F_SWINGDOOR` in `tsdb_query_stats.lossy_flags`, print a warning on
stderr after `query` and `latest`, and expose `lossy_warning()` / `lossyWarning()` / `tsdb_filter_query_warning()`.
Over the network, declaring a filter requires `TSDB_RIGHT_RETENTION` (plus create/write rights as needed).

All five client implementations (C, Rust, Python, Java, and Pulsar) are tested against the same canonical test
vectors in `tests/data/lossy_filter_vectors.json`, guaranteeing bit-for-bit identical keep/drop decisions across
languages.

```sh
# Declare store-on-change (60 s heartbeat) or ±0.2 swinging door (5 m heartbeat)
tsdb /var/lib/tsdb create valve.pos --type float64 --lossy deadband:0:60s
tsdb /var/lib/tsdb create boiler.temp --type float64 --lossy swingdoor:0.2:5m

# Query with TWA (step for deadband, --linear for swinging door)
tsdb /var/lib/tsdb query valve.pos now-1h now twa 5m
tsdb /var/lib/tsdb query boiler.temp now-1h now twa 5m --linear
```

## Rule-Based Lossy Defaults

When you have many sensors under a common naming pattern (for example, `sensors/temp/*`), you can add a durable
**lossy rule** instead of passing `--lossy` on every create call. **When no rule matches, plain series creation
remains 100% lossless (`TSDB_LOSSY_NONE`).**

- **Selectors** reuse tsdb's standard matching syntax: `all`, `prefix:sensors/temp/`, `name:exact.series`, and
  `glob:sensors/*/temp`. The **newest matching active rule** wins.
- **Explicit settings always win**: calling `create_lossy` or `create_lossy_history` (including explicitly passing
  `none` / `TSDB_LOSSY_NONE`) overrides any matching rule.
- **Future-only vs existing + future**: by default, a rule applies only to series created after it. Pass
  `--existing` (or `TSDB_LOSSY_RULE_EXISTING` / `existing=True` / `LossyRule.FLAG_EXISTING`) to also append a new
  lossy entry to existing matching float series (incompatible series types are skipped, and the finer-change guard
  still applies so past rounded data is never under-reported).
- **Volumes**: `rule add` and `rule list` default to `--volume all` (`TSDB_LOSSY_RULE_ALL_VOLUMES`); `rule drop`
  targets a single volume (`--volume 0` by default) using the rule id assigned on that volume.
- **Reserved word**: `rule` is a reserved subcommand under `tsdb lossy` (`tsdb lossy rule add|list|drop`).
- **Permissions and durability**: adding, dropping, or listing rules over Protocol 17 (ops 61–63:
  `LOSSY_RULE_ADD`, `LOSSY_RULE_DROP`, `LOSSY_RULE_LIST`) requires `TSDB_RIGHT_RETENTION` on the matching selector
  (`all` for `all` rules). Local `tsdb DIR lossy rule list` opens read-only. Rules are stored durably in `LOSSY`
  (`LOSSY_REC_RULE` / `LOSSY_REC_RULE_DROP`, guarded by `requires=lossy`) and replicated via `MK_LOSSY`
  (`MK_LOSSY_RULE` / `MK_LOSSY_RULE_DROP`). Dropping a rule stops it from matching future series while preserving the
  documented history of series that already received it.

```sh
# Apply ±0.05 to all future sensors/temp/* series (other series stay 100% lossless)
tsdb /var/lib/tsdb lossy rule add prefix:sensors/temp/ bound:0.05

# Apply to existing and future matching series on volume 0 (default --from is "now" with --existing)
tsdb /var/lib/tsdb lossy rule add 'glob:sensors/*/raw_temp' bound:0.05 --volume 0 --existing

# List active rules (read-only locally) and drop rule 1 on volume 0
tsdb /var/lib/tsdb lossy rule list
tsdb /var/lib/tsdb lossy rule drop 1 --volume 0

# Against a running server (Protocol 17)
tsdb lossy rule add prefix:sensors/temp/ bound:0.05 --server 127.0.0.1:7070 --login admin
tsdb lossy rule list --server 127.0.0.1:7070 --login admin
```

## Offline Historical Requantization

Existing on-disk data written losslessly can be shrunk later with the offline, crash-safe `tsdb requantize` tool
(embedded C API: `tsdb_requantize` in `include/tsdb.h`).

```sh
# Stop tsdbd first — requantize acquires the exclusive writer lock.
# 1. Preview savings and check the D19 >10% safety guard first
tsdb /var/lib/tsdb requantize --all --dry-run

# 2. Requantize all float series that already have an active lossy setting
tsdb /var/lib/tsdb requantize --all

# Or target a single series with an explicit setting (use --force to override the >10% guard)
tsdb /var/lib/tsdb requantize sensor.temp --spec bound:0.05 --dry-run
tsdb /var/lib/tsdb requantize sensor.temp --spec bound:0.05
```

Important safety guarantees:

- **Offline only**: refuses to run while a live writer holds `LOCK` (`TSDB_ERR_LOCKED`), checks that `META` exists,
  replays any pending WAL segments into parts first, and quiesces tier settle workers.
- **Lossless series untouched by default**: series with `TSDB_LOSSY_NONE` (or switched back to `none`) are skipped
  unless you explicitly pass `--spec SPEC`.
- **Never double-rounds**: already-lossy rows are never re-quantized. Passing a `--spec` that conflicts with a
  series' existing lossy history is refused even with `--force`.
- **D19 >10% range guard**: if the requested step or bound exceeds 10% of a series' observed value range (including
  constant series whose value would change), `--dry-run` reports it and real runs refuse across all volumes before
  modifying anything unless `--force` is passed.
- **Crash-safe atomic swap**: writes replacement parts using the standard part writer, publishes atomically through
  `manifest_publish` + `fsync`, and updates `LOSSY` via atomic `LOSSY.tmp` rename (preserving lossy rules in causal
  order). A power cut at any point leaves either the old exact part or the new requantized part whole.
- **EC and followers**: settled `.ec`, settling, and damaged partitions are skipped cleanly with a reported count.
  Reopen any live read-only followers after an offline `requantize` (atomic `LOSSY` replacement may keep the same
  file size).

## Changing Settings and Repairing Past Ranges

- **Making a series coarser** (e.g. `none` → `step10:1` → `step10:0`): takes effect immediately from the requested
  timestamp (`--from TS` or `now`) without blocking writes.
- **Making a series finer** (e.g. `step10:0` → `step10:2` or `none`): the engine automatically moves the effective
  timestamp `from_ts` past both the newest stored timestamp of the series and current time so no previously rounded
  row is ever under-reported as more accurate than it is.
- **Repairing a past range**: to replace previously rounded rows with raw source data, first set the series to `none`
  (or a finer bound) from now, then rewrite the historical range using `TSDB_WRITE_EXACT` (or `tsdb import --exact`).
  Over the network, `TSDB_WRITE_EXACT` requires both write permission and retention/lossy-admin permission
  (`TSDB_RIGHT_RETENTION`).

## Export and Import

`tsdb export` (and `tsdb cluster backup export`) emits an optional `LOSSY` record (record kind 6, stream version 1)
immediately after each lossy series' `SERIES` record carrying its full timestamp-ordered history:

- **New series**: `tsdb import` creates the series atomically with its full history and writes rows with
  `TSDB_WRITE_EXACT` for a byte-faithful round-trip.
- **Existing series (`--merge` / `--replace`)**: accepted only when the target series' lossy history documents a bound
  at least as large as the stream's for every imported timestamp (checked before any row is written or deleted).
- **Repair import (`--exact`)**: imports a stream without a `LOSSY` record using `TSDB_WRITE_EXACT` so raw source rows
  are not re-rounded by a lossy target series.
- **Backward compatibility**: because `LOSSY` is an optional record in stream version 1, older `tsdb` binaries skip it
  cleanly and import the rounded values into an unmarked series.
