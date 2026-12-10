# Concepts — CLI and Client Examples

Reference examples for every concept on the [Concepts](../site/docs/concepts.html) page, shown for the CLI (`tsdb`)
and all four client libraries (C, Rust, Python, Java). Each fenced block is mirrored directly into
`site/docs/concepts.html` by `python3 tests/check_site.py`.

## Series and points

```sh
# Create a series (default type: float32) and insert "timestamp_ms,value" rows
tsdb /data/sensors create pump7.flow
printf "1700000000000,42.5\n1700000060000,43.1\n" | tsdb /data/sensors insert pump7.flow
```

```c
/* C (libtsdbclient): requires `create` to make a new series, `insert` to add rows */
tsdb_sid flow;
tsdbc_series(c, "pump7.flow", 1, &flow); /* 1 = create if missing; 0 = lookup only */

int64_t ts[2] = {1700000000000LL, 1700000060000LL};
float vals[2] = {42.5f, 43.1f};
tsdbc_insert_series(c, flow, ts, vals, 2);
```

```rust
// Rust (intellistream-tsdb-client)
let flow = client.series("pump7.flow")?; // creates if missing; use series_lookup() for lookup only

let ts = [1_700_000_000_000_i64, 1_700_000_060_000];
let vals = [42.5_f32, 43.1];
client.insert_series(flow, &ts, &vals)?;
```

```python
# Python (intellistream-tsdb-client)
flow = client.series("pump7.flow")  # create=True by default; pass create=False for lookup only

client.insert_series(flow, [1_700_000_000_000, 1_700_000_060_000], [42.5, 43.1])
```

```java
// Java (tsdb-client)
long flow = client.series("pump7.flow"); // creates if missing; series(name, false) for lookup only

long[] ts = {1_700_000_000_000L, 1_700_000_060_000L};
float[] vals = {42.5f, 43.1f};
client.insert(flow, ts, vals);
```

## Value types

```sh
# Choose the type at creation time: float32 (default), float64, int64, bool, or state
tsdb /data/sensors create meter.wh --type int64
tsdb /data/sensors create pump7.mode --type state

# Null values are written as empty or "null"
printf "1700000000000,1000\n1700000060000,null\n1700000120000,1250\n" | tsdb /data/sensors insert meter.wh
printf "1700000000000,running\n1700000060000,stopped\n" | tsdb /data/sensors insert pump7.mode
```

```c
/* C: create typed series (int64 with a null bitmap, and state codes) */
tsdb_sid energy, mode;
tsdbc_series_create(c, "meter.wh", TSDB_INT64, NULL, &energy);
tsdbc_series_create(c, "pump7.mode", TSDB_STATE, NULL, &mode);

int64_t ts[3] = {t0, t0 + 60000, t0 + 120000};
int64_t wh[3] = {1000, 0, 1250};
uint8_t valid[1] = {0x05}; /* bits 0 and 2 valid; index 1 is null */
tsdb_values v = {.type = TSDB_INT64, .i64 = wh, .valid = valid};
tsdbc_insert_series_values(c, energy, ts, &v, 3);
```

```rust
// Rust: typed series with Option values (None = null) and state codes
let energy = client.series_create("meter.wh", ValueType::Int64, None)?;
let mode = client.series_create("pump7.mode", ValueType::State, None)?;

let ts = [t0, t0 + 60_000, t0 + 120_000];
client.insert_series_values(energy, &ts, &Column::from_options([Some(1000_i64), None, Some(1250)]))?;
let running = client.state(mode, "running")?;
client.insert_series_values(mode, &[t0], &Column::State(vec![running]))?;
```

```python
# Python: typed series with None for nulls and state names directly
energy = client.series_create("meter.wh", "int64")
mode = client.series_create("pump7.mode", "state")

client.insert_series_values(energy, [t0, t0 + 60_000, t0 + 120_000], [1000, None, 1250])
running = client.state(mode, "running")
client.insert_series_values(mode, [t0], [running])
```

```java
// Java: typed series with BitSet validity bitmap and state dictionary
long energy = client.seriesCreate("meter.wh", ValueType.INT64);
long mode = client.seriesCreate("pump7.mode", ValueType.STATE);

long[] ts = {t0, t0 + 60_000, t0 + 120_000};
BitSet unknown = new BitSet();
unknown.set(1); // index 1 is null
client.insertSeriesValues(energy, ts, Column.ofLongs(1000, 0, 1250).withNulls(unknown));

int running = client.state(mode, "running");
client.insertSeriesValues(mode, new long[] {t0}, Column.ofStates(running));
```

## Raw points

```sh
# Newest 10 raw points of pump7.flow (stops early after reading ~10 points)
tsdb /data/sensors query pump7.flow min max raw --desc --limit 10
```

```c
/* C: newest 10 points (descending, early stop) */
tsdb_query_opts opts = {.order = TSDB_DESC, .limit = 10};
tsdb_points pts = {0};
tsdbc_query_points_ex(c, flow, INT64_MIN, INT64_MAX, &opts, &pts);
for (size_t i = 0; i < pts.count; i++)
    printf("%" PRId64 " %.2f\n", pts.ts[i], pts.values[i]);
tsdbc_points_free(&pts);
```

```rust
// Rust: newest 10 points (descending, early stop)
let pts = client.query_points(flow, .., QueryOpts::desc().limit(10))?;
for (ts, val) in pts.iter() {
    println!("{ts} {val}");
}
```

```python
# Python: newest 10 points (descending, early stop)
ts, values = client.query_raw(flow, None, None, order="desc", limit=10)
```

```java
// Java: newest 10 points (descending, early stop)
Points pts = client.queryPoints(flow, Long.MIN_VALUE, Long.MAX_VALUE, Order.DESC, 10);
for (int i = 0; i < pts.size(); i++) {
    System.out.println(pts.timestamp(i) + " " + pts.value(i));
}
```

## Buckets

```sh
# Fixed 1-hour buckets over one day, and the newest 10 hourly buckets
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 all 1h
tsdb /data/sensors query pump7.flow min max all 1h --desc --limit 10
```

```c
/* C: fixed 1-hour buckets (3,600,000 ms), newest 10 first */
tsdb_query_opts opts = {.order = TSDB_DESC, .limit = 10};
tsdb_bucket *b = NULL;
size_t nb = 0;
tsdbc_query_agg_ex(c, flow, INT64_MIN, INT64_MAX, 3600000, &opts, &b, &nb);
for (size_t i = 0; i < nb; i++)
    printf("%" PRId64 " count=%" PRIu64 " avg=%.2f\n", b[i].start, b[i].count, tsdb_bucket_avg(&b[i]));
free(b);
```

```rust
// Rust: fixed 1-hour buckets, newest 10 first
let buckets = client.query_agg_ex(flow, .., 3_600_000, QueryOpts::desc().limit(10))?;
for b in buckets {
    println!("{} count={} avg={:.2} min={} max={}", b.start, b.count, b.avg(), b.min, b.max);
}
```

```python
# Python: fixed 1-hour buckets, newest 10 first
buckets = client.query_agg(flow, None, None, 3_600_000, order="desc", limit=10)
for b in buckets:
    print(b.start, b.count, b.avg, b.min, b.max)
```

```java
// Java: fixed 1-hour buckets, newest 10 first
List<Bucket> buckets = client.queryAgg(flow, Long.MIN_VALUE, Long.MAX_VALUE, 3_600_000, Order.DESC, 10);
for (Bucket b : buckets) {
    System.out.printf("%d count=%d avg=%.2f min=%s max=%s%n", b.start(), b.count(), b.avg(), b.min(), b.max());
}
```

## Time zones

```sh
# Calendar days in Europe/Oslo (handles DST 23h/25h transitions automatically)
tsdb /data/sensors query pump7.flow 2024-03-01 2024-04-01 all 1d --tz Europe/Oslo
```

```c
/* C: calendar days in Europe/Oslo */
tsdb_group day = {.unit = TSDB_DAY, .count = 1, .tz = "Europe/Oslo"};
tsdb_bucket *days = NULL;
size_t ndays = 0;
tsdbc_query_group(c, flow, start, end, &day, NULL, &days, &ndays);
free(days);
```

```rust
// Rust: calendar days in Europe/Oslo
let days = Group::new(Unit::Day).timezone("Europe/Oslo");
let buckets = client.query_group(flow, start..end, Some(&days), QueryOpts::asc())?;
```

```python
# Python: calendar days in Europe/Oslo
buckets = client.query_group(flow, start, end, unit="day", count=1, timezone="Europe/Oslo")
```

```java
// Java: calendar days in Europe/Oslo
Group osloDays = Group.of(Unit.DAY, 1, ZoneId.of("Europe/Oslo"));
List<Bucket> buckets = client.queryGroup(flow, start, end, osloDays);
```

## Spread

```sh
# Hourly range, sample standard deviation, and population variance
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 all 1h
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 stddev_samp 1h
```

```c
/* C: range, variance, and standard deviation per hour */
tsdb_spread_bucket *sb = NULL;
size_t n = 0;
tsdbc_query_spread(c, flow, start, end, 3600000, NULL, &sb, &n);
for (size_t i = 0; i < n; i++)
    printf("%" PRId64 " range=%.2f stddev=%.3f\n", sb[i].start, sb[i].range, sb[i].stddev_samp);
free(sb);
```

```rust
// Rust: range, variance, and standard deviation per hour
let spread = client.query_spread(flow, start..end, 3_600_000, QueryOpts::asc())?;
for b in spread {
    println!("{} range={} stddev={:.3}", b.start, b.range, b.stddev_samp);
}
```

```python
# Python: range, variance, and standard deviation per hour
spread = client.query_spread(flow, start, end, 3_600_000)
for b in spread:
    print(b.start, b.range, b.var_pop, b.stddev_samp)
```

```java
// Java: range, variance, and standard deviation per hour
List<SpreadBucket> spread = client.querySpread(flow, start, end, 3_600_000);
for (SpreadBucket b : spread) {
    System.out.printf("%d range=%.2f stddev=%.3f%n", b.start(), b.range(), b.stddevSamp());
}
```

## Time-weighted averages (TWA)

```sh
# Step TWA (default) and linear TWA ignoring gaps longer than 10 minutes
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 twa 1h
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 twa 1h --linear --max-gap 10m
```

```c
/* C: linear TWA per hour with a 10-minute max gap */
tsdb_twa_opts topts = {.mode = TSDB_TWA_LINEAR, .max_gap_ms = 600000};
tsdb_twa_bucket *tb = NULL;
size_t n = 0;
tsdbc_query_twa(c, flow, start, end, 3600000, &topts, &tb, &n);
for (size_t i = 0; i < n; i++)
    printf("%" PRId64 " twa=%.2f covered=%" PRIu64 "ms\n", tb[i].start, tb[i].twa, tb[i].covered_ms);
free(tb);
```

```rust
// Rust: linear TWA per hour with a 10-minute max gap
let opts = TwaOpts::linear().max_gap(600_000);
let twa = client.query_twa(flow, start..end, 3_600_000, opts)?;
for b in twa {
    println!("{} twa={:.2} covered={}ms", b.start, b.twa, b.covered_ms);
}
```

```python
# Python: linear TWA per hour with a 10-minute max gap
twa = client.query_twa(flow, start, end, 3_600_000, mode="linear", max_gap_ms=600_000)
for b in twa:
    print(b.start, b.twa, b.covered_ms)
```

```java
// Java: linear TWA per hour with a 10-minute max gap
List<TwaBucket> twa = client.queryTwa(flow, start, end, 3_600_000,
        TwaOptions.linear().maxGap(600_000));
for (TwaBucket b : twa) {
    System.out.printf("%d twa=%.2f covered=%dms%n", b.start(), b.twa(), b.coveredMs());
}
```

## Downsampling for charts (LTTB)

```sh
# Downsample a day of high-frequency readings to 500 real points for a chart
tsdb /data/sensors query pump7.vibration 2024-06-01 2024-06-02 lttb 500
```

```c
/* C: downsample to at most 500 stored points (callback receives chunks) */
tsdbc_query_lttb(c, vib, start, end, 500, on_values, ctx);
```

```rust
// Rust: downsample to at most 500 stored points
let chart = client.query_lttb(vib, start..end, 500, QueryOpts::asc())?;
println!("{} points", chart.len());
```

```python
# Python: downsample to at most 500 stored points
ts, values = client.query_lttb(vib, 500, start, end)
```

```java
// Java: downsample to at most 500 stored points
ValuePoints chart = client.queryLttb(vib, start, end, 500);
```

## Deletes

```sh
# Delete values in [start, end) (end excluded; requires `delete` right)
tsdb /data/sensors delete pump7.flow 2024-06-01T10:00:00Z 2024-06-01T11:00:00Z
```

```c
/* C: delete values in [t0, t0 + 1h) */
tsdbc_delete_range(c, flow, t0, t0 + 3600000);
```

```rust
// Rust: delete values in [t0, t0 + 1h)
client.delete_range(flow, t0..t0 + 3_600_000)?;
```

```python
# Python: delete values in [t0, t0 + 1h)
client.delete_range(flow, t0, t0 + 3_600_000)
```

```java
// Java: delete values in [t0, t0 + 1h)
client.deleteRange(flow, t0, t0 + 3_600_000);
```

## Replace

```sh
# Replace is exposed through the client libraries and embedded C API, or via export/import --replace
tsdb /data/sensors import corrected.tsdb --replace
```

```c
/* C: atomically replace [t0, t0 + 120s) with corrected readings */
int64_t ts[2] = {t0, t0 + 60000};
float vals[2] = {41.8f, 42.0f};
tsdb_values v = {.type = TSDB_FLOAT32, .f32 = vals};
tsdbc_replace_range(c, flow, t0, t0 + 120000, ts, &v, 2);
```

```rust
// Rust: atomically replace [t0, t0 + 120s) with corrected readings
client.replace_range(flow, t0..t0 + 120_000, &[t0, t0 + 60_000], &[41.8_f32, 42.0][..])?;
```

```python
# Python: atomically replace [t0, t0 + 120s) with corrected readings
client.replace_range(flow, t0, t0 + 120_000, [t0, t0 + 60_000], [41.8, 42.0])
```

```java
// Java: atomically replace [t0, t0 + 120s) with corrected readings
client.replaceRange(flow, t0, t0 + 120_000,
        new long[] {t0, t0 + 60_000}, Column.ofFloats(41.8f, 42.0f));
```

## Retention

```sh
# Single series: keep 30 days (or "off" to keep forever)
tsdb /data/sensors retention acme/pump1.flow 30d
tsdb /data/sensors retention acme/pump1.flow        # show current limit

# Specified list of series (validates all series before applying)
tsdb /data/sensors retention --list 90d acme/pump1.flow acme/pump2.flow

# Persistent default for ALL existing and newly created series
tsdb /data/sensors retention --all 365d
tsdb /data/sensors retention --all                  # show current default

# Override one series back to unlimited after setting --all
tsdb /data/sensors retention acme/audit.events off
```

```c
/* C (libtsdbclient): requires `retention` right (`retention` on `all` for set_retention_all) */
const int64_t DAY_MS = 86400000LL;

/* 1. Single series: keep 30 days (0 = keep forever) */
tsdbc_set_retention(c, pump1, 30 * DAY_MS);

/* 2. Specified list of series (validates all IDs before applying; idempotent to retry) */
tsdb_sid list[2] = {pump1, pump2};
tsdbc_set_retention_multi(c, list, 2, 90 * DAY_MS);

/* 3. Persistent default for all existing and future series */
tsdbc_set_retention_all(c, 365 * DAY_MS);

/* Read back the effective limit of a series (ms; 0 = unlimited) */
int64_t limit_ms = 0;
tsdbc_get_retention(c, pump1, &limit_ms);
```

```rust
// Rust (intellistream-tsdb-client): requires `Rights::RETENTION`
const DAY_MS: i64 = 86_400_000;

// 1. Single series: keep 30 days (0 = keep forever)
client.set_retention(pump1, 30 * DAY_MS)?;

// 2. Specified list of series (validates all IDs before applying; idempotent to retry)
client.set_retention_multi(&[pump1, pump2], 90 * DAY_MS)?;

// 3. Persistent default for all existing and future series (requires retention on Selector::All)
client.set_retention_all(365 * DAY_MS)?;

// Read back the effective limit of a series (ms; 0 = unlimited)
let limit_ms = client.retention(pump1)?;
```

```python
# Python (intellistream-tsdb-client): requires RIGHT_RETENTION
DAY_MS = 86_400_000

# 1. Single series: keep 30 days (0 = keep forever)
client.set_retention(pump1, 30 * DAY_MS)

# 2. Specified list of series (validates all IDs before applying; idempotent to retry)
client.set_retention_multi([pump1, pump2], 90 * DAY_MS)

# 3. Persistent default for all existing and future series (requires retention on "all")
client.set_retention_all(365 * DAY_MS)

# Read back the effective limit of a series (ms; 0 = unlimited)
limit_ms = client.retention(pump1)
```

```java
// Java (tsdb-client): requires Rights.RETENTION
long dayMs = 86_400_000L;

// 1. Single series: keep 30 days (0 = keep forever)
client.setRetention(pump1, 30 * dayMs);

// 2. Specified list of series (validates all IDs before applying; idempotent to retry)
client.setRetentionMulti(new long[] {pump1, pump2}, 90 * dayMs);

// 3. Persistent default for all existing and future series (requires retention on Selector.all())
client.setRetentionAll(365 * dayMs);

// Read back the effective limit of a series (ms; 0 = unlimited)
long limitMs = client.retention(pump1);
```

## Many series in one request

```sh
# Fetch the newest point of many series in one snapshot call
tsdb /data/sensors latest pump0.flow pump1.flow pump2.flow
```

```c
/* C: hourly buckets across multiple series from one snapshot */
tsdb_sid pumps[3] = {pump0, pump1, pump2};
tsdb_multi_query mq = {
    .kind = TSDB_MULTI_BUCKETS,
    .start = start,
    .end = end,
    .interval_ms = 3600000,
};
tsdb_series_result *res = NULL;
tsdbc_query_multi_collect(c, &mq, pumps, 3, NULL, &res);
for (size_t i = 0; i < 3; i++)
    printf("series %zu: status=%d buckets=%zu\n", i, res[i].status, res[i].nbuckets);
tsdbc_series_results_free(res, 3);
```

```rust
// Rust: hourly buckets across multiple series from one snapshot
let pumps = [pump0, pump1, pump2];
let hourly = client.query_buckets_multi(
    &pumps,
    start..end,
    Buckets::Every(3_600_000),
    QueryOpts::asc(),
    MultiOpts::default(),
)?;
for (id, res) in pumps.iter().zip(hourly) {
    match res {
        Ok(buckets) => println!("{id}: {} hours", buckets.len()),
        Err(e) => println!("{id}: error {e}"),
    }
}
```

```python
# Python: hourly buckets across multiple series from one snapshot
pumps = [pump0, pump1, pump2]
r = client.query_buckets_multi(pumps, start, end, interval_ms=3_600_000)
for i in range(len(pumps)):
    print(f"pump{i}: {len(r[i])} hours, sum={r[i].sum.sum():.2f}")
```

```java
// Java: hourly buckets across multiple series from one snapshot
long[] pumps = {pump0, pump1, pump2};
List<SeriesResult<List<Bucket>>> hourly = client.queryBucketsMulti(
        pumps, start, end, Buckets.every(3_600_000), Order.ASC, 0, MultiOptions.defaults());
for (int i = 0; i < pumps.length; i++) {
    SeriesResult<List<Bucket>> r = hourly.get(i);
    if (r.ok()) System.out.println("pump " + pumps[i] + ": " + r.get().size() + " hours");
}
```

## Safe writes

```sh
# Default: every acknowledged write is fsynced on disk (group commit)
tsdbd /data/sensors --wal-sync-ms 0

# Periodic sync: bound power-loss window to the last 10 ms for higher single-client throughput
tsdbd /data/sensors --wal-sync-ms 10
```

```c
/* Embedded C API: configure WAL sync durability when opening the database */
tsdb_options opts = {0};
opts.wal_sync_ms = 0;  /* default: fsync every write (group commit); >0 = periodic sync interval */
tsdb *db = NULL;
tsdb_open("/data/sensors", &opts, &db);
```
