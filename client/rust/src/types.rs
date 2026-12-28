// SPDX-License-Identifier: Apache-2.0
//! Query options and results.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::value::{Column, Value, ValueType};

pub(crate) fn ms_to_system_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

pub(crate) fn system_time_to_ms(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => {
            let ms = e.duration().as_millis();
            i64::try_from(ms).map(|v| -v).unwrap_or(i64::MIN)
        }
    }
}

pub(crate) fn duration_to_ms_i64(d: Duration) -> i64 {
    if d.is_zero() {
        return 0;
    }
    let ms = d.as_millis();
    if ms == 0 {
        1
    } else {
        i64::try_from(ms).unwrap_or(i64::MAX)
    }
}

/// The order of raw rows or buckets, by timestamp.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Order {
    /// Oldest first.
    #[default]
    Asc,
    /// Newest first. A descending raw query reads backwards, so "the newest N
    /// points" touches about N rows on the server.
    Desc,
}

/// A filter on the value (protocol version 18): only the rows whose value lies in the range take part in a query, as if
/// the others were not there. Both ends are inclusive.
///
/// A raw query returns the matching rows, an aggregate is that of the matching rows, and a bucket without one is not
/// returned. Nulls and NaN never match. Granules whose minimum and maximum lie outside the range are skipped without
/// being decoded. Bool and state series can only be compared for equality ([`equals_int`](ValueFilter::equals_int): 0 or
/// 1, or the state's code). Time-weighted averages and resampling take no filter.
///
/// ```
/// use tsdb_client::{QueryOpts, ValueFilter};
/// let hot = QueryOpts::asc().filter(ValueFilter::at_least(80.0));
/// assert_eq!(hot.filter, Some(ValueFilter::Float { min: 80.0, max: f64::INFINITY }));
/// ```
#[derive(Debug, Clone, Copy)]
pub enum ValueFilter {
    /// `min <= value <= max` as doubles; an infinite end is no bound. A NaN end or `min > max` is
    /// [`Status::Invalid`](crate::Status::Invalid).
    Float {
        /// The smallest value that matches.
        min: f64,
        /// The largest value that matches.
        max: f64,
    },
    /// `min <= value <= max` as int64, for bounds a double does not hold (from 2^53 on); `i64::MIN` and `i64::MAX` are
    /// no bound.
    Int {
        /// The smallest value that matches.
        min: i64,
        /// The largest value that matches.
        max: i64,
    },
}

impl ValueFilter {
    /// Values from `min` to `max`, both included.
    pub fn between(min: f64, max: f64) -> Self {
        ValueFilter::Float { min, max }
    }

    /// Values of at least `min`.
    pub fn at_least(min: f64) -> Self {
        ValueFilter::Float { min, max: f64::INFINITY }
    }

    /// Values of at most `max`.
    pub fn at_most(max: f64) -> Self {
        ValueFilter::Float { min: f64::NEG_INFINITY, max }
    }

    /// Exactly `v`.
    pub fn equals(v: f64) -> Self {
        ValueFilter::Float { min: v, max: v }
    }

    /// Integer values from `min` to `max`, both included.
    pub fn between_int(min: i64, max: i64) -> Self {
        ValueFilter::Int { min, max }
    }

    /// Exactly the integer `v`; for a bool series 0 or 1, for a state series the state's code.
    pub fn equals_int(v: i64) -> Self {
        ValueFilter::Int { min: v, max: v }
    }

    /// The wire record (`TSDB_FILTER_WIRE_REC`): the kind and both ends.
    pub(crate) fn wire(&self) -> [u8; 17] {
        let (kind, a, b) = match *self {
            ValueFilter::Float { min, max } => (1, min.to_le_bytes(), max.to_le_bytes()),
            ValueFilter::Int { min, max } => (2, min.to_le_bytes(), max.to_le_bytes()),
        };
        let mut r = [0; 17];
        r[0] = kind;
        r[1..9].copy_from_slice(&a);
        r[9..].copy_from_slice(&b);
        r
    }
}

// By the bits of the ends, so that options that hold a filter can be compared and hashed.
impl PartialEq for ValueFilter {
    fn eq(&self, o: &Self) -> bool {
        self.wire() == o.wire()
    }
}
impl Eq for ValueFilter {}
impl std::hash::Hash for ValueFilter {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.wire().hash(h);
    }
}

/// Order, limit and value filter for the queries: [`query_points`](crate::Client::query_points),
/// [`query_rows`](crate::Client::query_rows), [`query_group`](crate::Client::query_group),
/// [`query_bounds`](crate::Client::query_bounds) and their streaming forms.
///
/// ```
/// use tsdb_client::QueryOpts;
/// let newest_five = QueryOpts::desc().limit(5);
/// assert_eq!(newest_five.limit, Some(5));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct QueryOpts {
    /// Ascending (the default) or descending by timestamp.
    pub order: Order,
    /// At most this many rows or buckets; `None` returns all of them.
    /// `Some(0)` returns nothing, without asking the server.
    pub limit: Option<u64>,
    /// Allow finer/unaligned buckets over summarized ranges by counting whole summary intervals
    /// (`TSDB_QOPT_APPROXIMATE`). Default `false`.
    pub approximate: bool,
    /// Only the rows whose value matches (needs a server of protocol version 18); `None`: every row.
    pub filter: Option<ValueFilter>,
}

impl QueryOpts {
    /// Ascending, no limit.
    pub fn asc() -> Self {
        QueryOpts::default()
    }

    /// Descending, no limit.
    pub fn desc() -> Self {
        QueryOpts { order: Order::Desc, ..QueryOpts::default() }
    }

    /// Sets the limit.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    /// Allow approximate whole-interval answers over summarized ranges (`TSDB_QOPT_APPROXIMATE`).
    pub fn approximate(mut self, yes: bool) -> Self {
        self.approximate = yes;
        self
    }

    /// Only the rows whose value matches `f`.
    pub fn filter(mut self, f: ValueFilter) -> Self {
        self.filter = Some(f);
        self
    }

    /// The limit as the protocol carries it (0: none), or `None` for `Some(0)`.
    pub(crate) fn wire_limit(&self) -> Option<u64> {
        match self.limit {
            None => Some(0),
            Some(0) => None,
            Some(n) => Some(n),
        }
    }
}

/// A calendar unit for [`Group`] (`tsdb_unit`).
///
/// Seconds, minutes and hours are fixed-length buckets; days, ISO weeks
/// (from Monday), months, quarters and years follow the local calendar, so a
/// day across a DST change lasts 23 or 25 hours.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Unit {
    /// Seconds.
    Second = 1,
    /// Minutes.
    Minute = 2,
    /// Hours.
    Hour = 3,
    /// Local days.
    Day = 4,
    /// ISO weeks, starting on Monday.
    Week = 5,
    /// Local months.
    Month = 6,
    /// Local quarters.
    Quarter = 7,
    /// Local years.
    Year = 8,
}

/// Calendar grouping for [`query_group`](crate::Client::query_group):
/// `count` units per bucket, in a time zone.
///
/// ```
/// use tsdb_client::{Group, Unit};
/// let days = Group::new(Unit::Day).timezone("Europe/Oslo");
/// let quarter_hours = Group::new(Unit::Minute).count(15);
/// # let _ = (days, quarter_hours);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Group {
    /// The unit.
    pub unit: Unit,
    /// Units per bucket; 0 is treated as 1. Multiples are counted from 1970 in local time.
    pub count: u32,
    /// `None` or `"UTC"`, a fixed offset (`"+02:00"`, `"-0530"`) or an IANA
    /// name such as `"Europe/Oslo"`. The client reads the zone from the
    /// system's zoneinfo and computes the bounds of the local periods (see
    /// [`calendar_bounds`](crate::calendar_bounds)).
    pub timezone: Option<String>,
}

impl Group {
    /// One `unit` per bucket, in UTC.
    pub fn new(unit: Unit) -> Self {
        Group { unit, count: 1, timezone: None }
    }

    /// 1-second calendar buckets in UTC.
    pub fn seconds() -> Self { Self::new(Unit::Second) }
    /// 1-minute calendar buckets in UTC.
    pub fn minutes() -> Self { Self::new(Unit::Minute) }
    /// 1-hour calendar buckets in UTC.
    pub fn hours() -> Self { Self::new(Unit::Hour) }
    /// 1-day calendar buckets in UTC.
    pub fn days() -> Self { Self::new(Unit::Day) }
    /// 1-week calendar buckets in UTC.
    pub fn weeks() -> Self { Self::new(Unit::Week) }
    /// 1-month calendar buckets in UTC.
    pub fn months() -> Self { Self::new(Unit::Month) }
    /// 1-quarter calendar buckets in UTC.
    pub fn quarters() -> Self { Self::new(Unit::Quarter) }
    /// 1-year calendar buckets in UTC.
    pub fn years() -> Self { Self::new(Unit::Year) }

    /// Sets the number of units per bucket.
    pub fn count(mut self, count: u32) -> Self {
        self.count = count;
        self
    }

    /// Sets the time zone; see [`Group::timezone`](Group#structfield.timezone).
    pub fn timezone(mut self, tz: impl Into<String>) -> Self {
        self.timezone = Some(tz.into());
        self
    }

    /// Readable alias for [`Group::timezone`].
    pub fn in_time_zone(self, tz: impl Into<String>) -> Self {
        self.timezone(tz)
    }
}

/// One aggregate bucket (`tsdb_bucket`).
///
/// Aggregates skip nulls: `count` is the number of known values, and a bucket
/// whose rows are all null is returned with count 0 (buckets without rows are
/// not returned). For int64 and bool series (false 0, true 1) `isum`, `imin`
/// and `imax` are exact, where the f64 fields may round; `isum` saturates at
/// `i64::MIN`/`i64::MAX`. For state series only `count` is meaningful.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    /// The bucket's start in ms since the epoch (the UTC instant its local
    /// period begins); for a single bucket, the query's start.
    pub start: i64,
    /// Number of known values.
    pub count: u64,
    /// Sum of the values (NaN values propagate into it). Every NaN `sum`,
    /// `min` or `max` has the bits `0x7ff8000000000000`, whatever NaNs were
    /// stored, so results compare bit for bit.
    pub sum: f64,
    /// Smallest value, ignoring NaN (NaN if there is no other value).
    pub min: f64,
    /// Largest value, ignoring NaN (NaN if there is no other value).
    pub max: f64,
    /// Exact sum, for int64 and bool series.
    pub isum: i64,
    /// Exact minimum, for int64 and bool series.
    pub imin: i64,
    /// Exact maximum, for int64 and bool series.
    pub imax: i64,
}

impl Bucket {
    /// The mean, `sum / count` (0 for an empty bucket).
    pub fn avg(&self) -> f64 {
        if self.count == 0 { 0.0 } else { self.sum / self.count as f64 }
    }

    /// The start of this bucket window as a [`SystemTime`].
    pub fn window_start(&self) -> SystemTime {
        ms_to_system_time(self.start)
    }

    /// The arithmetic mean (`sum / count`, or `0.0` for an empty bucket).
    pub fn average(&self) -> f64 {
        self.avg()
    }

    /// Number of known (non-null) samples in this bucket.
    pub fn sample_count(&self) -> u64 {
        self.count
    }

    /// Exact integer sum for int64/bool series.
    pub fn exact_sum(&self) -> i64 {
        self.isum
    }

    /// Exact integer minimum for int64/bool series.
    pub fn exact_min(&self) -> i64 {
        self.imin
    }

    /// Exact integer maximum for int64/bool series.
    pub fn exact_max(&self) -> i64 {
        self.imax
    }
}

/// A [`Bucket`] with the spread of its known values (protocol version 8):
/// `range` is max - min; the population variance and standard deviation
/// divide by `count`, the sample ones by `count - 1` (NaN for one value). All
/// are NaN for a bucket without known values and for state series; a NaN or an
/// infinity among the values makes the variances NaN, not the range.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SpreadBucket {
    /// Count, sum, min and max, as from the plain queries.
    pub bucket: Bucket,
    /// `max - min`.
    pub range: f64,
    /// Population variance.
    pub var_pop: f64,
    /// Sample variance.
    pub var_samp: f64,
    /// Population standard deviation.
    pub stddev_pop: f64,
    /// Sample standard deviation.
    pub stddev_samp: f64,
}

impl SpreadBucket {
    /// The start of this bucket window as a [`SystemTime`].
    pub fn window_start(&self) -> SystemTime {
        self.bucket.window_start()
    }

    /// The bucket start timestamp in epoch milliseconds.
    pub fn start(&self) -> i64 {
        self.bucket.start
    }

    /// Number of known (non-null) samples in this bucket.
    pub fn sample_count(&self) -> u64 {
        self.bucket.count
    }

    /// Sum of values in this bucket.
    pub fn sum(&self) -> f64 {
        self.bucket.sum
    }

    /// Minimum value in this bucket.
    pub fn min(&self) -> f64 {
        self.bucket.min
    }

    /// Maximum value in this bucket.
    pub fn max(&self) -> f64 {
        self.bucket.max
    }

    /// Arithmetic mean of values in this bucket.
    pub fn average(&self) -> f64 {
        self.bucket.average()
    }

    /// Population variance.
    pub fn population_variance(&self) -> f64 {
        self.var_pop
    }

    /// Sample variance (`NaN` for fewer than 2 samples).
    pub fn sample_variance(&self) -> f64 {
        self.var_samp
    }

    /// Population standard deviation.
    pub fn population_std_dev(&self) -> f64 {
        self.stddev_pop
    }

    /// Sample standard deviation (`NaN` for fewer than 2 samples).
    pub fn sample_std_dev(&self) -> f64 {
        self.stddev_samp
    }
}

/// A [`Bucket`] with its first and last known value in time order (protocol version 18): `first`, `bucket.max`,
/// `bucket.min` and `last` are the open, high, low and close of a candle, and [`delta`](FirstLastBucket::delta) is the
/// change of a meter.
///
/// Nulls are skipped, NaN values are not. A bucket without known values has `first` and `last` NaN and the rest 0. For
/// int64, counter and bool series `ifirst` and `ilast` are exact; for state series they are the codes and `first` and
/// `last` are NaN.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FirstLastBucket {
    /// Count, sum, min and max, as from the plain queries.
    pub bucket: Bucket,
    /// Timestamp of the first known value.
    pub first_ts: i64,
    /// Timestamp of the last known value.
    pub last_ts: i64,
    /// The first known value.
    pub first: f64,
    /// The last known value.
    pub last: f64,
    /// The first known value, exact, for int64, counter and bool series; a state's code.
    pub ifirst: i64,
    /// The last known value, exact, for int64, counter and bool series; a state's code.
    pub ilast: i64,
}

impl FirstLastBucket {
    /// `last - first`: how much the value changed from the bucket's first reading to its last.
    pub fn delta(&self) -> f64 {
        self.last - self.first
    }

    /// `ilast - ifirst`, exact, for int64 series (it wraps where the difference is no i64).
    pub fn exact_delta(&self) -> i64 {
        self.ilast.wrapping_sub(self.ifirst)
    }

    /// The start of this bucket window as a [`SystemTime`].
    pub fn window_start(&self) -> SystemTime {
        self.bucket.window_start()
    }
}

/// How [`query_resample`](crate::Client::query_resample) makes a value between readings (`tsdb_resample_method`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ResampleMethod {
    /// The last reading at or before the time.
    #[default]
    Previous = 0,
    /// The reading nearest in time, the earlier of two equally near.
    Nearest = 1,
    /// On the straight line between the readings on either side.
    Linear = 2,
    /// A smooth curve that never leaves the range of the two readings around it (PCHIP).
    Pchip = 3,
    /// A smooth curve that follows bends more closely and may overshoot (Akima 1970).
    Akima = 4,
}

/// Options of [`query_resample`](crate::Client::query_resample).
///
/// ```
/// use tsdb_client::{ResampleMethod, ResampleOpts};
/// let o = ResampleOpts::new(ResampleMethod::Linear).max_gap(60_000);
/// assert_eq!(o.max_gap_ms, 60_000);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ResampleOpts {
    /// Previous (the default), nearest, linear, PCHIP or Akima.
    pub method: ResampleMethod,
    /// Null where the readings are more than this far apart (for previous and nearest: the reading from the time);
    /// 0: any distance.
    pub max_gap_ms: i64,
    /// Order of the times.
    pub order: Order,
    /// At most this many times, nulls included; `None` returns all of them, `Some(0)` none.
    pub limit: Option<u64>,
    /// Allow the answer over summarized ranges (`TSDB_QOPT_APPROXIMATE`). Default `false`.
    pub approximate: bool,
}

impl ResampleOpts {
    /// This method, no gap limit, ascending, no limit.
    pub fn new(method: ResampleMethod) -> Self {
        ResampleOpts { method, ..ResampleOpts::default() }
    }

    /// Sets the longest gap that is still bridged.
    pub fn max_gap(mut self, ms: i64) -> Self {
        self.max_gap_ms = ms;
        self
    }

    /// Newest time first.
    pub fn desc(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Sets the limit.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    /// The order and limit as [`QueryOpts`].
    #[doc(hidden)]
    pub fn query_opts(&self) -> QueryOpts {
        QueryOpts { order: self.order, limit: self.limit, ..QueryOpts::default() }
    }
}

/// How a time-weighted average joins two readings (`tsdb_twa_method`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum TwaMethod {
    /// Each value holds until the next reading (last observation carried
    /// forward); a null reading ends the previous value.
    #[default]
    Step,
    /// The value runs on a straight line from one reading to the next; a
    /// segment with a null at either end covers nothing.
    Linear,
}

/// Options of the time-weighted average queries.
///
/// ```
/// use tsdb_client::{TwaMethod, TwaOpts};
/// let o = TwaOpts::linear().max_gap(60_000).desc().limit(10);
/// assert_eq!(o.method, TwaMethod::Linear);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct TwaOpts {
    /// Step (the default) or linear.
    pub method: TwaMethod,
    /// A segment longer than this covers nothing (the value is stale); 0: no limit.
    pub max_gap_ms: i64,
    /// Order of the buckets.
    pub order: Order,
    /// At most this many buckets; `None` returns all of them, `Some(0)` none.
    pub limit: Option<u64>,
    /// Allow finer/unaligned buckets over summarized ranges by counting whole summary intervals
    /// (`TSDB_QOPT_APPROXIMATE`). Default `false`.
    pub approximate: bool,
}

impl TwaOpts {
    /// Step, no gap limit, ascending, no limit.
    pub fn step() -> Self {
        TwaOpts::default()
    }

    /// Linear interpolation, otherwise as [`step`](TwaOpts::step).
    pub fn linear() -> Self {
        TwaOpts { method: TwaMethod::Linear, ..TwaOpts::default() }
    }

    /// Sets the longest segment that still counts.
    pub fn max_gap(mut self, ms: i64) -> Self {
        self.max_gap_ms = ms;
        self
    }

    /// Sets the longest segment that still counts using a [`Duration`].
    pub fn max_gap_duration(mut self, gap: Duration) -> Self {
        self.max_gap_ms = duration_to_ms_i64(gap);
        self
    }

    /// Readable alias for [`TwaOpts::max_gap_duration`]: gaps longer than `gap` are ignored as stale.
    pub fn ignore_gaps_longer_than(self, gap: Duration) -> Self {
        self.max_gap_duration(gap)
    }

    /// Oldest bucket first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Newest bucket first.
    pub fn desc(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Readable alias for [`TwaOpts::desc`]: return buckets newest first.
    pub fn newest_first(self) -> Self {
        self.desc()
    }

    /// Sets the limit.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    /// Allow approximate whole-interval answers over summarized ranges (`TSDB_QOPT_APPROXIMATE`).
    pub fn approximate(mut self, yes: bool) -> Self {
        self.approximate = yes;
        self
    }

    /// The order, limit, and approximate flag as [`QueryOpts`].
    #[doc(hidden)]
    pub fn query_opts(&self) -> QueryOpts {
        QueryOpts { order: self.order, limit: self.limit, approximate: self.approximate, filter: None }
    }
}

/// One bucket of a time-weighted average.
///
/// `area` and `covered_ms` add up across buckets: the average over several
/// buckets is the sum of their areas over the sum of their `covered_ms`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TwaBucket {
    /// The bucket's start in ms since the epoch; for a single bucket, the query's start.
    pub start: i64,
    /// `area / covered_ms`, NaN when nothing is covered.
    pub twa: f64,
    /// The integral of the value over time, in value x ms.
    pub area: f64,
    /// The time covered by segments, in ms.
    pub covered_ms: i64,
    /// Known readings in the bucket and in the query's range.
    pub count: u64,
}

impl TwaBucket {
    /// The start of this time window as a [`SystemTime`].
    pub fn window_start(&self) -> SystemTime {
        ms_to_system_time(self.start)
    }

    /// The time-weighted average value (`NaN` when nothing is covered).
    pub fn average(&self) -> f64 {
        self.twa
    }

    /// How much of this time window was covered by valid non-stale segments.
    pub fn covered_duration(&self) -> Duration {
        Duration::from_millis(self.covered_ms.max(0) as u64)
    }

    /// Number of known (non-null) samples contributing to this window.
    pub fn sample_count(&self) -> u64 {
        self.count
    }

    /// Whether this window has a finite covered time-weighted average.
    pub fn has_data(&self) -> bool {
        self.covered_ms > 0 && !self.twa.is_nan()
    }
}

/// Raw points of one series, as two columns of equal length.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Points {
    /// Timestamps in ms since the epoch, in the query's order.
    pub ts: Vec<i64>,
    /// The value of each timestamp.
    pub values: Vec<Value>,
}

impl Points {
    /// Number of points.
    pub fn len(&self) -> usize {
        self.ts.len()
    }

    /// Whether there are no points.
    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }

    /// Iterates over `(timestamp, value)` pairs.
    pub fn iter(&self) -> impl Iterator<Item = (i64, Value)> + '_ {
        self.ts.iter().copied().zip(self.values.iter().copied())
    }
}

/// Raw points of a series of any type, with nulls: timestamps and a [`Column`] of equal length.
#[derive(Debug, Clone)]
pub struct Rows {
    /// Timestamps in ms since the epoch, in the query's order.
    pub ts: Vec<i64>,
    /// The value of each timestamp.
    pub values: Column,
}

impl Rows {
    /// Number of rows.
    pub fn len(&self) -> usize {
        self.ts.len()
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }

    /// The series' value type.
    pub fn value_type(&self) -> ValueType {
        self.values.value_type()
    }
}

/// Database statistics (`tsdb_stats`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Stats {
    /// Parts on disk.
    pub parts: u64,
    /// Partitions.
    pub partitions: u64,
    /// Rows in parts.
    pub rows: u64,
    /// Bytes in parts.
    pub bytes: u64,
    /// Merges done since the server started.
    pub merges: u64,
    /// Rows written by those merges.
    pub merged_rows: u64,
    /// Granules merges copied without decoding.
    pub passthrough_granules: u64,
    /// Rows in the WAL-backed memtable, not yet in parts.
    pub memtable_rows: u64,
}

/// What the server did for this connection's previous query (`tsdb_query_stats`),
/// like ClickHouse's "Processed N rows, M MB".
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct QueryStats {
    /// Seconds the server spent on the query.
    pub elapsed_s: f64,
    /// Rows covered: `rows_decoded + rows_from_stats + memtable_rows`.
    pub rows: u64,
    /// Rows decompressed (whole granules).
    pub rows_decoded: u64,
    /// Rows answered from granule statistics, without decoding.
    pub rows_from_stats: u64,
    /// Rows read from memtables (not yet in parts).
    pub memtable_rows: u64,
    /// Uncompressed size of the rows covered (timestamp + value).
    pub bytes: u64,
    /// Compressed bytes of the granules decoded.
    pub bytes_read: u64,
    /// Parts with rows of the series in the range.
    pub parts: u64,
    /// Their granules in the range.
    pub granules: u64,
    /// Granules answered from their index entry.
    pub granules_from_stats: u64,
    /// Rows, or buckets, returned.
    pub result_rows: u64,
    /// Upper bound on absolute error across any absolute-error lossy rows in the answer (0 if none).
    pub max_abs_error: f64,
    /// Upper bound on relative error across any relative-error (mantissa) lossy rows in the answer (0 if none).
    pub max_rel_error: f64,
    /// Bitmask of [`LOSSY_F_ABS`], [`LOSSY_F_REL`], [`LOSSY_F_DEADBAND`], [`LOSSY_F_SWINGDOOR`],
    /// [`LOSSY_F_SUMMARY`], and [`LOSSY_F_SUMMARY_APPROX`] (0 when every row in the answer is exact).
    pub lossy_flags: u32,
    /// Rows represented by summary granules (canonical or physical `GT_SUMMARY`).
    pub rows_from_summary: u64,
    /// Summary granules read (canonical or physical `GT_SUMMARY`).
    pub granules_from_summary: u64,
}

impl QueryStats {
    /// True if any lossy series contributed approximate values to the query answer.
    pub const fn is_lossy(&self) -> bool {
        self.lossy_flags != 0
    }

    /// Returns a plain-text warning when the query spans a series with a declared client-side
    /// deadband or swinging-door filter (`LOSSY_F_DEADBAND` / `LOSSY_F_SWINGDOOR`).
    pub fn lossy_warning(&self) -> Option<String> {
        let db = self.lossy_flags & LOSSY_F_DEADBAND != 0;
        let sd = self.lossy_flags & LOSSY_F_SWINGDOOR != 0;
        let kind = match (db, sd) {
            (false, false) => return None,
            (true, false) => "deadband",
            (false, true) => "swinging-door",
            (true, true) => "deadband and swinging-door",
        };
        Some(format!(
            "Warning: series uses client-side {kind} filtering; row counts, sums, and plain means reflect stored points only — use time-weighted average (TWA) for unbiased means."
        ))
    }
}

/// How a multi-series bucket query ([`Client::query_buckets_multi`](crate::Client::query_buckets_multi),
/// `_spread_multi`, `_twa_multi`) cuts each series' range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Buckets<'a> {
    /// One bucket for the whole range.
    One,
    /// Fixed buckets of this many ms (0: one bucket), the same for every series.
    Every(i64),
    /// Fixed buckets, `intervals[i]` ms for series `i` (as long as the series list).
    Intervals(&'a [i64]),
    /// Calendar periods, in any time zone (as `query_group`).
    Group(&'a Group),
    /// These bucket bounds for every series (as `query_bounds`).
    Bounds(&'a [i64]),
}

/// Options of the multi-series calls (protocol version 10).
///
/// ```
/// use tsdb_client::MultiOpts;
/// let starts = [0, 1_000];
/// let m = MultiOpts { starts: Some(&starts), max_rows: 1_000_000, ..MultiOpts::default() };
/// assert_eq!(m.threads, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MultiOpts<'a> {
    /// Threads the request uses at most; 0: the server's (or the database's) `request_threads`.
    pub threads: u16,
    /// Rows or buckets in all series together, at most; past it the call fails with
    /// [`Status::TooManyBuckets`](crate::Status::TooManyBuckets). 0: the server's `--multi-max-rows`
    /// (embedded: no limit).
    pub max_rows: u64,
    /// The start of series `i`'s range instead of the range's (as long as the series list).
    pub starts: Option<&'a [i64]>,
    /// The end (exclusive) of series `i`'s range instead of the range's.
    pub ends: Option<&'a [i64]>,
}

/// Series flag (`TSDB_SERIES_UNIQUE_TS`): enforce unique timestamps (last-write-wins).
///
/// By default (`flags = 0`), series allow multiple values at the exact same millisecond, preserved in insertion
/// order. Passing `SERIES_UNIQUE_TS` to [`Client::series_create_ex`](crate::Client::series_create_ex) opts into
/// last-write-wins overwrite semantics for duplicate timestamps. Rejected for [`ValueType::Counter`].
pub const SERIES_UNIQUE_TS: u32 = 1 << 0;

/// Metadata of one series returned by [`Client::series_list`](crate::Client::series_list).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesInfo {
    /// The series id.
    pub id: crate::SeriesId,
    /// The series' value type.
    pub value_type: ValueType,
    /// Series flags (bitmask; see [`SERIES_UNIQUE_TS`]).
    pub flags: u32,
    /// The series name.
    pub name: String,
}

impl SeriesInfo {
    /// Whether this series enforces unique timestamps (`flags & SERIES_UNIQUE_TS != 0`).
    pub fn unique_ts(&self) -> bool {
        self.flags & SERIES_UNIQUE_TS != 0
    }
}

/// One page returned by [`Client::series_list`](crate::Client::series_list).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesListPage {
    /// Series in ascending `(volume, local_id)` order, filtered by the caller's read grants.
    pub series: Vec<SeriesInfo>,
    /// Cursor to pass to the next call; `0` when no more series remain.
    pub next_cursor: u64,
}

/// Maximum number of lossy history entries per series (`TSDB_LOSSY_HISTORY_MAX`).
pub const LOSSY_HISTORY_MAX: usize = 64;
/// Maximum number of series IDs in one `SERIES_LOSSY_SET_MULTI` frame (`TSDB_LOSSY_MULTI_MAX`).
pub const LOSSY_MULTI_MAX: usize = 65_536;
/// Sentinel timestamp for `set_lossy` meaning "effective from now (or past newest row if finer)".
pub const LOSSY_TS_NOW: i64 = i64::MIN;
/// Sentinel timestamp for `create_lossy_series` meaning "effective for all timestamps".
pub const LOSSY_TS_ALL: i64 = i64::MIN;
/// Lossy error-bound flag: range includes an absolute-error lossy mode (`STEP10`, `STEP2`, `BOUND`).
pub const LOSSY_F_ABS: u32 = 1 << 0;
/// Lossy error-bound flag: range includes a relative-error lossy mode (`MANTISSA`).
pub const LOSSY_F_REL: u32 = 1 << 1;
/// Lossy error-bound flag: answer span includes a declared `DEADBAND` filter.
pub const LOSSY_F_DEADBAND: u32 = 1 << 2;
/// Lossy error-bound flag: answer span includes a declared `SWINGDOOR` filter.
pub const LOSSY_F_SWINGDOOR: u32 = 1 << 3;
/// Lossy error-bound flag: answer read canonical or physical `GT_SUMMARY` data (`TSDB_LOSSY_F_SUMMARY`).
pub const LOSSY_F_SUMMARY: u32 = 1 << 4;
/// Lossy error-bound flag: `approximate` counted a summary interval whole (`TSDB_LOSSY_F_SUMMARY_APPROX`).
pub const LOSSY_F_SUMMARY_APPROX: u32 = 1 << 5;
/// Minimum age-based summary horizon in ms (3 days, `TSDB_SUMMARY_MIN_HORIZON_MS`).
pub const SUMMARY_MIN_HORIZON_MS: i64 = 3 * 86_400_000;
/// Minimum summary bucket interval in ms (1 minute, `TSDB_SUMMARY_MIN_INTERVAL_MS`).
pub const SUMMARY_MIN_INTERVAL_MS: i64 = 60_000;
/// Maximum summary bucket interval in ms (1 day UTC, `TSDB_SUMMARY_MAX_INTERVAL_MS`).
pub const SUMMARY_MAX_INTERVAL_MS: i64 = 86_400_000;
/// Write flag bypassing lossy rounding on insert/replace (`TSDB_WRITE_EXACT`).
pub const WRITE_EXACT: u32 = 1 << 0;

/// Opt-in per-series error-bounded lossy compression mode (`tsdb_lossy_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum LossyMode {
    /// Default: 100% exact lossless storage.
    #[default]
    None = 0,
    /// Decimal step `10^-exp`, max absolute error `step / 2`.
    Step10 = 1,
    /// Binary step `2^-exp`, max absolute error `step / 2`.
    Step2 = 2,
    /// Keep `exp` stored mantissa bits, max relative error `2^-(exp + 1)`.
    Mantissa = 3,
    /// Arbitrary error bound `±band > 0` (adaptive quantization + integer-slope PLA).
    Bound = 4,
    /// Declared client-side deadband / store-on-change filter (`band >= 0`, `max_gap_ms >= 0`).
    Deadband = 5,
    /// Declared client-side swinging door filter (`band >= 0`, `max_gap_ms >= 0`).
    SwingDoor = 6,
}

impl LossyMode {
    pub(crate) fn from_code(c: u8) -> Option<Self> {
        match c {
            0 => Some(Self::None),
            1 => Some(Self::Step10),
            2 => Some(Self::Step2),
            3 => Some(Self::Mantissa),
            4 => Some(Self::Bound),
            5 => Some(Self::Deadband),
            6 => Some(Self::SwingDoor),
            _ => None,
        }
    }
}

/// Per-series opt-in lossy compression configuration (`tsdb_lossy`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LossyConfig {
    /// Quantization or declared filter mode (`LossyMode::None` for exact lossless).
    pub mode: LossyMode,
    /// Exponent for `Step10` / `Step2` / `Mantissa`; 0 for `None`, `Bound`, `Deadband`, and `SwingDoor`.
    pub exp: i32,
    /// Error bound (`> 0` for `Bound`; `>= 0` for `Deadband`/`SwingDoor`; 0.0 for all other modes).
    pub band: f64,
    /// Inclusive effective timestamp (`LOSSY_TS_ALL` / `LOSSY_TS_NOW` = `i64::MIN`).
    pub from_ts: i64,
    /// Forced-write max gap in ms for `Deadband` / `SwingDoor` (`>= 0`, `0` = unbounded); must be `0` otherwise.
    pub max_gap_ms: i64,
}

impl Default for LossyConfig {
    fn default() -> Self {
        Self::lossless()
    }
}

impl LossyConfig {
    /// Exact lossless configuration (`TSDB_LOSSY_NONE`).
    pub const fn lossless() -> Self {
        Self { mode: LossyMode::None, exp: 0, band: 0.0, from_ts: LOSSY_TS_ALL, max_gap_ms: 0 }
    }

    /// Decimal step `10^-exp` (e.g. `exp = 2` -> step 0.01, max error ±0.005).
    pub const fn step10(exp: i32) -> Self {
        Self { mode: LossyMode::Step10, exp, band: 0.0, from_ts: LOSSY_TS_ALL, max_gap_ms: 0 }
    }

    /// Binary step `2^-exp`.
    pub const fn step2(exp: i32) -> Self {
        Self { mode: LossyMode::Step2, exp, band: 0.0, from_ts: LOSSY_TS_ALL, max_gap_ms: 0 }
    }

    /// Mantissa truncation keeping `bits` stored mantissa bits.
    pub const fn mantissa(bits: i32) -> Self {
        Self { mode: LossyMode::Mantissa, exp: bits, band: 0.0, from_ts: LOSSY_TS_ALL, max_gap_ms: 0 }
    }

    /// Arbitrary absolute error bound `±band > 0` (Option B).
    pub const fn bound(band: f64) -> Self {
        Self { mode: LossyMode::Bound, exp: 0, band, from_ts: LOSSY_TS_ALL, max_gap_ms: 0 }
    }

    /// Declared client-side deadband / store-on-change filter (`band >= 0`, `max_gap_ms >= 0`).
    pub const fn deadband(band: f64, max_gap_ms: i64) -> Self {
        Self { mode: LossyMode::Deadband, exp: 0, band, from_ts: LOSSY_TS_ALL, max_gap_ms }
    }

    /// Declared client-side swinging door filter (`band >= 0`, `max_gap_ms >= 0`).
    pub const fn swingdoor(band: f64, max_gap_ms: i64) -> Self {
        Self { mode: LossyMode::SwingDoor, exp: 0, band, from_ts: LOSSY_TS_ALL, max_gap_ms }
    }

    /// Sets the inclusive `from_ts` timestamp for setting changes or history entries.
    pub const fn from_ts(mut self, ts: i64) -> Self {
        self.from_ts = ts;
        self
    }

    /// Sets `max_gap_ms` (forced-write interval for declared filter modes; `0` = unbounded).
    pub const fn max_gap_ms(mut self, ms: i64) -> Self {
        self.max_gap_ms = ms;
        self
    }
}

/// Conservative error bound over a query range (`tsdb_series_lossy_bound`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LossyBound {
    /// Conservative upper bound on absolute error across the range (0.0 if none).
    pub max_abs_error: f64,
    /// Conservative upper bound on relative error across the range (0.0 if none).
    pub max_rel_error: f64,
    /// Bitmask of [`LOSSY_F_ABS`] and [`LOSSY_F_REL`] (0 when exact).
    pub flags: u32,
}

impl LossyBound {
    /// True if any lossy setting applies to the range.
    pub const fn is_lossy(&self) -> bool {
        self.flags != 0
    }
}

/// Apply a lossy rule to existing matching series as well as future ones.
pub const LOSSY_RULE_EXISTING: u32 = 1 << 0;
/// Target all volumes when adding or listing lossy rules (`0` names the root volume).
pub const LOSSY_RULE_ALL_VOLUMES: u32 = 0xffff;
/// Maximum selector pattern length (excluding NUL) for lossy rules.
pub const LOSSY_RULE_PAT_MAX: usize = 1024;
/// Selector kind matching every series (`TSDB_LOSSY_SEL_ALL`).
pub const LOSSY_SEL_ALL: u32 = 0;
/// Selector kind matching a name prefix (`TSDB_LOSSY_SEL_PREFIX`).
pub const LOSSY_SEL_PREFIX: u32 = 1;
/// Selector kind matching an exact series name (`TSDB_LOSSY_SEL_NAME`).
pub const LOSSY_SEL_NAME: u32 = 2;
/// Selector kind matching a glob pattern (`TSDB_LOSSY_SEL_GLOB`).
pub const LOSSY_SEL_GLOB: u32 = 3;

/// Name selector for a lossy default rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LossySelector {
    /// Matches every float series.
    All,
    /// Matches float series whose name starts with the prefix.
    Prefix(String),
    /// Matches the single float series with this exact name.
    Name(String),
    /// Matches float series whose name matches the glob pattern.
    Glob(String),
}

impl LossySelector {
    /// Wire/C selector kind integer (`0..=3`).
    pub fn kind(&self) -> u32 {
        match self {
            Self::All => LOSSY_SEL_ALL,
            Self::Prefix(_) => LOSSY_SEL_PREFIX,
            Self::Name(_) => LOSSY_SEL_NAME,
            Self::Glob(_) => LOSSY_SEL_GLOB,
        }
    }

    /// Pattern string (`""` for [`LossySelector::All`]).
    pub fn pattern(&self) -> &str {
        match self {
            Self::All => "",
            Self::Prefix(p) | Self::Name(p) | Self::Glob(p) => p.as_str(),
        }
    }

    /// Build from `(kind, pattern)` integers/strings.
    pub fn from_parts(kind: u32, pattern: String) -> Option<Self> {
        match kind {
            LOSSY_SEL_ALL => Some(Self::All),
            LOSSY_SEL_PREFIX => Some(Self::Prefix(pattern)),
            LOSSY_SEL_NAME => Some(Self::Name(pattern)),
            LOSSY_SEL_GLOB => Some(Self::Glob(pattern)),
            _ => None,
        }
    }
}

/// Active rule-based lossy default (`tsdb_lossy_rule`).
#[derive(Debug, Clone, PartialEq)]
pub struct LossyRule {
    /// Monotonic per-volume rule id (`>= 1`).
    pub id: u64,
    /// Volume index (`0` = root).
    pub volume: u32,
    /// Rule flags (`0` = future-only, [`LOSSY_RULE_EXISTING`] = existing + future).
    pub flags: u32,
    /// Series name selector.
    pub selector: LossySelector,
    /// First local series id created after the rule was recorded.
    pub first_id: u32,
    /// Lossy configuration applied by the rule.
    pub config: LossyConfig,
}

/// Per-series age-based summary policy (`tsdb_summary_policy`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct SummaryPolicy {
    /// Age threshold in ms; `0` disables summarization. Otherwise `>= SUMMARY_MIN_HORIZON_MS` and `>= interval_ms`.
    pub summarize_after_ms: i64,
    /// Summary bucket width in ms; `0` when disabled. Otherwise `1m..=1d`, dividing `86_400_000` and volume `partition_ms`.
    pub interval_ms: i64,
}

impl SummaryPolicy {
    /// Disabled (lossless) summary policy.
    pub const fn disabled() -> Self {
        Self { summarize_after_ms: 0, interval_ms: 0 }
    }

    /// Enabled summary policy with the given horizon and interval in ms.
    pub const fn new(summarize_after_ms: i64, interval_ms: i64) -> Self {
        Self { summarize_after_ms, interval_ms }
    }

    /// True if summarization is enabled.
    pub const fn is_enabled(&self) -> bool {
        self.summarize_after_ms > 0 && self.interval_ms > 0
    }
}

/// Active rule-based age summary policy (`tsdb_summary_rule`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryRule {
    /// Monotonic per-volume summary rule id (`>= 1`).
    pub id: u64,
    /// Volume index (`0` = root).
    pub volume: u32,
    /// Rule flags (`0` = future-only, [`LOSSY_RULE_EXISTING`] = existing + future).
    pub flags: u32,
    /// Series name selector.
    pub selector: LossySelector,
    /// First local series id created after the rule was recorded (`0` when retrieved over the network).
    pub first_id: u32,
    /// Summary policy applied by the rule.
    pub policy: SummaryPolicy,
}
