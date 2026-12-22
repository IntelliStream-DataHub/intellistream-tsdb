# Concepts — CLI and Client Examples

Reference examples for every concept on the [Concepts](../site/docs/concepts.html) page, shown for the CLI (`tsdb`)
and all four client libraries (C, Rust, Python, Java). Each fenced block is mirrored directly into
`site/docs/concepts.html` by `python3 tests/check_site.py`.

## Series and points

```sh
# Create a series (default type: float32; allows duplicate same-ms timestamps) and insert rows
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

## Unique timestamps (UNIQUE_TS)

```sh
# Opt into last-write-wins unique timestamps at series creation time (immutable)
tsdb /data/sensors create pump7.setpoint --type float32 --unique-ts
```

```c
/* C (libtsdbclient): opt into last-write-wins unique timestamps and inspect flags */
tsdb_sid setpoint;
tsdbc_series_create_ex(c, "pump7.setpoint", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &setpoint);

uint32_t flags = 0;
tsdbc_series_flags(c, setpoint, &flags); /* (flags & TSDB_SERIES_UNIQUE_TS) != 0 */
```

```rust
// Rust (intellistream-tsdb-client): opt into last-write-wins unique timestamps
let setpoint = client.series_create_unique("pump7.setpoint", ValueType::Float32, None)?;
// Equivalent: client.series_create_ex("pump7.setpoint", ValueType::Float32, None, SERIES_UNIQUE_TS)?;
let is_unique = (client.series_flags(setpoint)? & SERIES_UNIQUE_TS) != 0;
```

```python
# Python (intellistream-tsdb-client): opt into last-write-wins unique timestamps
setpoint = client.series_create("pump7.setpoint", "float32", unique_ts=True)
flags = client.series_flags(setpoint)  # bit 0 (1) = UNIQUE_TS
```

```java
// Java (tsdb-client): opt into last-write-wins unique timestamps
long setpoint = client.seriesCreate("pump7.setpoint", ValueType.FLOAT32, null, true);
// Equivalent: client.seriesCreateEx("pump7.setpoint", ValueType.FLOAT32, null, TsdbClient.SERIES_UNIQUE_TS);
boolean isUnique = (client.seriesFlags(setpoint) & TsdbClient.SERIES_UNIQUE_TS) != 0;
```

## Value types

```sh
# Choose the type at creation time: float32 (default), float64, int64, bool, state, or counter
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

int64_t ts[3] = {t0, t0 + TSDB_MINUTES(1), t0 + TSDB_MINUTES(2)};
int64_t wh[3] = {1000, 0, 1250};
uint8_t valid[1] = {0x05}; /* bits 0 and 2 valid; index 1 is null */
tsdb_values v = {.type = TSDB_INT64, .values = wh, .valid = valid};
tsdbc_insert_series_values(c, energy, ts, &v, 3);
```

```rust
// Rust: typed series with Option values (None = null) and state codes
let energy = client.series_create("meter.wh", ValueType::Int64, None)?;
let mode = client.series_create("pump7.mode", ValueType::State, None)?;

let ts = [t0, t0 + 60_000, t0 + 120_000];
client.insert_series_values(energy, &ts, &Column::from_options([Some(1000_i64), None, Some(1250)]))?;
let running = client.state(mode, "running")?;
client.insert_series_values(mode, &[t0], &[running])?;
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

## Persistent counters

```sh
# Create a persistent counter; same-ms deltas coalesce automatically by saturating addition
tsdb /data/sensors create api.requests --type counter
printf "1700000000000,1\n1700000000000,4\n1700000060000,10\n" | tsdb /data/sensors insert api.requests

# Raw rows show coalesced per-ms totals (5 at 1700000000000, 10 at 1700000060000)
tsdb /data/sensors query api.requests 1700000000000 1700000120000 raw

# Fast range total served directly from exact 128-bit granule summaries (15)
tsdb /data/sensors query api.requests 1700000000000 1700000120000 sum
```

```c
/* C (libtsdbclient): create a TSDB_COUNTER, add single/batch deltas, and read fast range total */
tsdb_sid reqs;
tsdbc_series_create(c, "api.requests", TSDB_COUNTER, NULL, &reqs);

tsdbc_counter_add(c, reqs, t0, 1);
int64_t ts[2] = {t0, t0 + TSDB_MINUTES(1)};
int64_t deltas[2] = {4, 10};
tsdbc_counter_add_batch(c, reqs, ts, deltas, 2);

int64_t total = 0;
tsdbc_counter_total(c, reqs, t0, t0 + TSDB_MINUTES(2), &total); /* 15 */
```

```rust
// Rust (intellistream-tsdb-client): create counter, increment/add batch, and read fast range total
let reqs = client.counter_create("api.requests", None)?;

client.counter_increment(reqs, t0)?;
client.counter_add(reqs, t0, 4)?;
client.counter_add_batch(reqs, &[t0 + 60_000, t0 + 120_000], &[10, 5])?;

let total = client.counter_total(reqs, t0..t0 + 180_000)?; // 20
```

```python
# Python (intellistream-tsdb-client): create counter, increment/add batch, and read fast range total
reqs = client.counter_create("api.requests")

client.counter_increment(reqs, t0)
client.counter_add(reqs, t0, 4)
client.counter_add_batch(reqs, [t0 + 60_000, t0 + 120_000], [10, 5])

total = client.counter_total(reqs, t0, t0 + 180_000)  # 20
```

```java
// Java (tsdb-client): create counter, increment/add batch, and read fast range total
long reqs = client.counterCreate("api.requests");

client.counterIncrement(reqs, t0);
client.counterAdd(reqs, t0, 4L);
client.counterAddBatch(reqs, new long[] {t0 + 60_000, t0 + 120_000}, new long[] {10L, 5L});

long total = client.counterTotal(reqs, t0, t0 + 180_000); // 20
```

## Raw points

```sh
# Newest 10 raw points of pump7.flow (stops early after reading ~10 points)
tsdb /data/sensors query pump7.flow min max raw --desc --limit 10
```

```c
/* C: newest 10 points (descending, early stop) */
tsdbc_points_request req = {
    .series = flow,
    .all_time = 1,
    .newest_first = 1,
    .limit = 10,
};
tsdb_points pts = {0};
tsdbc_read_points(c, &req, &pts);
for (size_t i = 0; i < pts.n; i++)
    printf("%" PRId64 " %.2f\n", pts.ts[i], pts.values[i]);
free(pts.ts);
free(pts.values);
```

```rust
// Rust: newest 10 points (descending, early stop)
let pts = client.points(flow).all_time().newest_first().limit(10).execute()?;
for (ts, val) in pts.iter() {
    println!("{ts} {val}");
}
```

```python
# Python: newest 10 points (descending, early stop)
ts, values = client.points(flow, newest_first=True, limit=10)
```

```java
// Java: newest 10 points (descending, early stop)
Points pts = client.points(flow).allTime().newestFirst().limit(10).execute();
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
/* C: fixed 1-hour buckets, newest 10 first */
tsdbc_agg_request req = {
    .series = flow,
    .all_time = 1,
    .every_ms = TSDB_HOURS(1),
    .newest_first = 1,
    .limit = 10,
};
tsdb_bucket *b = NULL;
size_t nb = 0;
tsdbc_aggregate(c, &req, &b, &nb);
for (size_t i = 0; i < nb; i++)
    printf("%" PRId64 " count=%" PRIu64 " avg=%.2f\n", b[i].start, b[i].count, tsdb_bucket_avg(&b[i]));
free(b);
```

```rust
// Rust: fixed 1-hour buckets, newest 10 first
let buckets = client
    .aggregate(flow)
    .all_time()
    .every(Duration::from_secs(3600))
    .newest_first()
    .limit(10)
    .execute()?;
for b in buckets {
    println!("{} count={} avg={:.2} min={} max={}", b.start, b.sample_count(), b.average(), b.min, b.max);
}
```

```python
# Python: fixed 1-hour buckets, newest 10 first
buckets = client.aggregate(flow, every=timedelta(hours=1), newest_first=True, limit=10)
for b in buckets:
    print(b.window_start, b.sample_count, b.average, b.min, b.max)
```

```java
// Java: fixed 1-hour buckets, newest 10 first
List<Bucket> buckets = client.aggregate(flow)
        .allTime()
        .every(Duration.ofHours(1))
        .newestFirst()
        .limit(10)
        .execute();
for (Bucket b : buckets) {
    System.out.printf("%s count=%d avg=%.2f min=%s max=%s%n",
            b.windowStart(), b.sampleCount(), b.average(), b.min(), b.max());
}
```

## Time zones

```sh
# Calendar days in Europe/Oslo (handles DST 23h/25h transitions automatically)
tsdb /data/sensors query pump7.flow 2024-03-01 2024-04-01 all 1d --tz Europe/Oslo
```

```c
/* C: calendar days in Europe/Oslo */
tsdb_group day = {.unit = TSDB_DAY, .count = 1, .timezone = "Europe/Oslo"};
tsdbc_agg_request req = {
    .series = flow,
    .start_ms = start,
    .end_ms = end,
    .calendar = &day,
};
tsdb_bucket *days = NULL;
size_t ndays = 0;
tsdbc_aggregate(c, &req, &days, &ndays);
free(days);
```

```rust
// Rust: calendar days in Europe/Oslo (start, end: SystemTime)
let days = Group::days().in_time_zone("Europe/Oslo");
let buckets = client.aggregate(flow).between(start, end).by_calendar(days).execute()?;
```

```python
# Python: calendar days in Europe/Oslo (start, end: UTC datetime or epoch ms)
buckets = client.aggregate(flow, start=start, end=end, unit="day", timezone="Europe/Oslo")
```

```java
// Java: calendar days in Europe/Oslo (start, end: Instant)
Group osloDays = Group.days().inTimeZone("Europe/Oslo");
List<Bucket> buckets = client.aggregate(flow).between(start, end).byCalendar(osloDays).execute();
```

## Spread

```sh
# Hourly range, sample standard deviation, and population variance
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 all 1h
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 stddev_samp 1h
```

```c
/* C: range, variance, and standard deviation per hour */
tsdbc_agg_request req = {
    .series = flow,
    .start_ms = start,
    .end_ms = end,
    .every_ms = TSDB_HOURS(1),
};
tsdb_spread_bucket *sb = NULL;
size_t n = 0;
tsdbc_spread(c, &req, &sb, &n);
for (size_t i = 0; i < n; i++)
    printf("%" PRId64 " range=%.2f stddev=%.3f\n", sb[i].b.start, sb[i].range, sb[i].stddev_samp);
free(sb);
```

```rust
// Rust: range, variance, and standard deviation per hour
let spread = client
    .spread(flow)
    .between(start, end)
    .every(Duration::from_secs(3600))
    .execute()?;
for b in spread {
    println!("{} range={} stddev={:.3}", b.start(), b.range, b.sample_std_dev());
}
```

```python
# Python: range, variance, and standard deviation per hour
spread = client.spread(flow, start=start, end=end, every=timedelta(hours=1))
for b in spread:
    print(b.window_start, b.range, b.population_variance, b.sample_std_dev)
```

```java
// Java: range, variance, and standard deviation per hour
List<SpreadBucket> spread = client.spread(flow)
        .between(start, end)
        .every(Duration.ofHours(1))
        .execute();
for (SpreadBucket b : spread) {
    System.out.printf("%s range=%.2f stddev=%.3f%n", b.windowStart(), b.range(), b.sampleStdDev());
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
tsdbc_twa_request req = {
    .series = flow,
    .start_ms = start,
    .end_ms = end,
    .every_ms = TSDB_HOURS(1),
    .interpolation = TSDB_TWA_LINEAR,
    .max_gap_ms = TSDB_MINUTES(10),
};
tsdb_twa_bucket *tb = NULL;
size_t n = 0;
tsdbc_time_weighted_average(c, &req, &tb, &n);
for (size_t i = 0; i < n; i++)
    printf("%" PRId64 " twa=%.2f covered=%" PRId64 "ms\n", tb[i].start, tb[i].twa, tb[i].covered_ms);
free(tb);
```

```rust
// Rust: linear TWA per hour with a 10-minute max gap
let twa = client
    .time_weighted_average(flow)
    .between(start, end)
    .every(Duration::from_secs(3600))
    .interpolate_linearly()
    .ignore_gaps_longer_than(Duration::from_secs(600))
    .execute()?;
for b in twa {
    println!("{:?} avg={:.2} covered={:?}", b.window_start(), b.average(), b.covered_duration());
}
```

```python
# Python: linear TWA per hour with a 10-minute max gap
twa = client.time_weighted_average(
    flow,
    start=start,
    end=end,
    every=timedelta(hours=1),
    interpolation="linear",
    max_gap=timedelta(minutes=10),
)
for b in twa:
    print(b.window_start, b.average, b.covered_duration)
```

```java
// Java: linear TWA per hour with a 10-minute max gap
List<TwaBucket> twa = client.timeWeightedAverage(flow)
        .between(start, end)
        .every(Duration.ofHours(1))
        .interpolateLinearly()
        .ignoreGapsLongerThan(Duration.ofMinutes(10))
        .execute();
for (TwaBucket b : twa) {
    System.out.printf("%s avg=%.2f covered=%s%n", b.windowStart(), b.average(), b.coveredDuration());
}
```

## Downsampling for charts (LTTB)

```sh
# Downsample a day of high-frequency readings to 500 real points for a chart
tsdb /data/sensors query pump7.vibration 2024-06-01 2024-06-02 lttb 500
```

```c
/* C: downsample to at most 500 stored points (callback receives chunks) */
tsdbc_downsample_request req = {
    .series = vib,
    .start_ms = start,
    .end_ms = end,
    .max_points = 500,
};
tsdbc_downsample(c, &req, on_values, ctx);
```

```rust
// Rust: downsample to at most 500 stored points
let chart = client.downsample(vib).between(start, end).max_points(500).execute()?;
println!("{} points", chart.len());
```

```python
# Python: downsample to at most 500 stored points
ts, values = client.downsample(vib, start=start, end=end, max_points=500)
```

```java
// Java: downsample to at most 500 stored points
ValuePoints chart = client.downsample(vib).between(start, end).maxPoints(500).execute();
```

## A value at regular times (resampling)

Sensors often report when they like, or only when the value changes. Resampling gives one value at each regular time:

```sh
# a value every 10 seconds, on a straight line between the readings; no value in gaps over 5 minutes
tsdb /data/sensors query tank1.level 2024-06-01 2024-06-02 resample 10s --method linear --max-gap 5m
```

```c
/* C */
tsdb_resample_opts o = {.method = TSDB_RESAMPLE_LINEAR, .max_gap_ms = TSDB_MINUTES(5)};
tsdbc_query_resample(c, tank, start, end, 10000, &o, on_values, ctx);
```

```python
# Python
ts, values = db.resample(tank, every=timedelta(seconds=10), start=start, end=end, method="linear")
```

| method | the value at a time | good for |
|---|---|---|
| `previous` | the last reading before it | states, set points, series stored on change |
| `nearest` | the closest reading | lining up sensors with nearly equal clocks |
| `linear` | on the line between the readings around it | levels, temperatures |
| `pchip` | on a smooth curve that stays between the readings | smooth charts without false peaks |
| `akima` | on a smooth curve that may overshoot a little | smooth signals |

## First and last value, candles

```sh
tsdb /data/sensors query pump7.flow 2024-06-01 2024-06-02 ohlc 1h      # first, highest, lowest, last
tsdb /data/sensors query meter3.kwh 2024-06-01 2024-07-01 delta 1d     # last - first: used per day
```

`delta` compares readings inside one bucket: what a meter counted between the last reading of one day and the first of the
next is in neither.

## Only values in a range

```sh
tsdb /data/sensors query pump7.temp 2024-06-01 2024-06-02 count 1h --min 80    # readings of 80 and more, per hour
tsdb /data/sensors query pump7.temp 2024-06-01 2024-06-02 avg 1h --min -100    # leave the -999 dropouts out
```

Both ends are included. Missing values (null, NaN) never match.

## Following every write (change feed)

A program can get every write as it happens and go on where it was after a restart: see [feed.md](feed.md).

## Deletes

```sh
# Delete values in [start, end) (end excluded; requires `delete` right)
tsdb /data/sensors delete pump7.flow 2024-06-01T10:00:00Z 2024-06-01T11:00:00Z
```

```c
/* C: delete values in [t0, t0 + 1h) */
tsdbc_delete_range(c, flow, t0, t0 + TSDB_HOURS(1));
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
// Java: delete values in [start, start + 1h) (start: Instant)
client.deleteRange(flow, start, start.plus(Duration.ofHours(1)));
```

## Replace

```sh
# Replace is exposed through the client libraries and embedded C API, or via export/import --replace
tsdb /data/sensors import corrected.tsdb --replace
```

```c
/* C: atomically replace [t0, t0 + 2m) with corrected readings */
int64_t ts[2] = {t0, t0 + TSDB_MINUTES(1)};
float vals[2] = {41.8f, 42.0f};
tsdb_values v = {.type = TSDB_FLOAT32, .values = vals};
tsdbc_replace_range(c, flow, t0, t0 + TSDB_MINUTES(2), ts, &v, 2);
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
/* 1. Single series: keep 30 days (0 = keep forever) */
tsdbc_set_retention(c, pump1, TSDB_DAYS(30));

/* 2. Specified list of series (validates all IDs before applying; idempotent to retry) */
tsdb_sid list[2] = {pump1, pump2};
tsdbc_set_retention_multi(c, list, 2, TSDB_DAYS(90));

/* 3. Persistent default for all existing and future series */
tsdbc_set_retention_all(c, TSDB_DAYS(365));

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
// 1. Single series: keep 30 days (Duration.ZERO = keep forever)
client.setRetention(pump1, Duration.ofDays(30));

// 2. Specified list of series (validates all IDs before applying; idempotent to retry)
client.setRetentionMulti(new long[] {pump1, pump2}, Duration.ofDays(90).toMillis());

// 3. Persistent default for all existing and future series (requires retention on Selector.all())
client.setRetentionAll(Duration.ofDays(365).toMillis());

// Read back the effective limit of a series (Duration.ZERO = unlimited)
Duration limit = client.retentionDuration(pump1);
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
    .interval_ms = TSDB_HOURS(1),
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
        pumps, start, end, Buckets.every(Duration.ofHours(1)), Order.ASC, 0, MultiOptions.defaults());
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
