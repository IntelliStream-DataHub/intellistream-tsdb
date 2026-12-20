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
  `tsdb_series_lossy_bound`, `tsdb_insert_values_ex(..., TSDB_WRITE_EXACT)`, `tsdb_replace_range_ex(..., TSDB_WRITE_EXACT)`
  (and `tsdbc_*` equivalents over Protocol 17).
- **Rust (`tsdb_client`, `tsdb-embedded`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `WRITE_EXACT`,
  `create_lossy_series`, `create_lossy_series_history`, `set_lossy`, `set_lossy_multi`, `series_lossy`,
  `series_lossy_history`, `series_lossy_bound`, `insert_series_values_ex(..., WRITE_EXACT)`,
  `insert_values_ex(..., WRITE_EXACT)`, `replace_range_ex(..., WRITE_EXACT)`.
- **Python (`tsdb_client`, `tsdb_embedded`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `create_lossy_series`,
  `create_lossy_series_history`, `set_lossy`, `set_lossy_multi`, `series_lossy`, `series_lossy_history`,
  `series_lossy_bound`, `insert_series_exact`, `replace_range_exact`.
- **Java (`ai.intellistream.tsdb`)**: `LossyMode`, `LossyConfig`, `LossyBound`, `LossyConfig.WRITE_EXACT`,
  `createLossySeries`, `createLossySeriesHistory`, `setLossy`, `setLossyMulti`, `seriesLossy`,
  `seriesLossyHistory`, `seriesLossyBound`, `insertSeriesValuesExact` / `insertSeriesValuesEx(..., LossyConfig.WRITE_EXACT)`,
  `replaceRangeExact` / `replaceRangeEx(..., LossyConfig.WRITE_EXACT)`.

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
