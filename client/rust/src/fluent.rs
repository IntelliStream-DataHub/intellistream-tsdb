// SPDX-License-Identifier: Apache-2.0
//! Self-describing fluent query builders for [`Client`] and [`ClusterClient`].
//!
//! ```no_run
//! use std::time::{Duration, SystemTime};
//! use tsdb_client::Client;
//!
//! let mut client = Client::connect(("127.0.0.1", tsdb_client::DEFAULT_PORT))?;
//! let flow = client.series("pump7.flow")?;
//! let end = SystemTime::now();
//! let start = end - Duration::from_secs(6 * 3600);
//!
//! let hourly = client
//!     .time_weighted_average(flow)
//!     .between(start, end)
//!     .every(Duration::from_secs(3600))
//!     .interpolate_linearly()
//!     .ignore_gaps_longer_than(Duration::from_secs(600))
//!     .execute()?;
//! for b in hourly {
//!     println!("{:?} avg={:.2} covered={:?}", b.window_start(), b.average(), b.covered_duration());
//! }
//! # Ok::<(), tsdb_client::Error>(())
//! ```

use std::time::{Duration, SystemTime};

use crate::client::Client;
use crate::cluster::ClusterClient;
use crate::error::Result;
use crate::types::{
    Bucket, FirstLastBucket, Group, Order, Points, QueryOpts, Rows, SpreadBucket, TwaBucket, TwaMethod, TwaOpts,
    ValueFilter, duration_to_ms_i64, system_time_to_ms,
};
use crate::SeriesId;

enum Target<'a> {
    Client(&'a mut Client),
    Cluster(&'a ClusterClient),
}

enum Window {
    FixedMs(i64),
    Calendar(Group),
    Bounds(Vec<i64>),
}

/// Fluent builder for time-weighted average (TWA) queries.
pub struct TimeWeightedAverageQuery<'a> {
    target: Target<'a>,
    series: SeriesId,
    start_ms: i64,
    end_ms: i64,
    window: Window,
    method: TwaMethod,
    max_gap_ms: i64,
    order: Order,
    limit: Option<u64>,
}

impl<'a> TimeWeightedAverageQuery<'a> {
    pub(crate) fn for_client(client: &'a mut Client, series: SeriesId) -> Self {
        Self {
            target: Target::Client(client),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            method: TwaMethod::Step,
            max_gap_ms: 0,
            order: Order::Asc,
            limit: None,
        }
    }

    pub(crate) fn for_cluster(cluster: &'a ClusterClient, series: SeriesId) -> Self {
        Self {
            target: Target::Cluster(cluster),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            method: TwaMethod::Step,
            max_gap_ms: 0,
            order: Order::Asc,
            limit: None,
        }
    }

    /// Query samples in the half-open time range `[start, end)`.
    pub fn between(mut self, start: SystemTime, end: SystemTime) -> Self {
        self.start_ms = system_time_to_ms(start);
        self.end_ms = system_time_to_ms(end);
        self
    }

    /// Query samples in the half-open time range `[start_ms, end_ms)` (epoch milliseconds).
    pub fn between_ms(mut self, start_ms: i64, end_ms: i64) -> Self {
        self.start_ms = start_ms;
        self.end_ms = end_ms;
        self
    }

    /// Query the entire stored history of the series.
    pub fn all_time(mut self) -> Self {
        self.start_ms = i64::MIN;
        self.end_ms = i64::MAX;
        self
    }

    /// Compute one bucket per fixed `interval`.
    pub fn every(mut self, interval: Duration) -> Self {
        self.window = Window::FixedMs(duration_to_ms_i64(interval));
        self
    }

    /// Readable alias for [`TimeWeightedAverageQuery::every`].
    pub fn window(self, interval: Duration) -> Self {
        self.every(interval)
    }

    /// Compute one bucket per fixed `interval_ms` milliseconds (`0` for a single bucket).
    pub fn every_ms(mut self, interval_ms: i64) -> Self {
        self.window = Window::FixedMs(interval_ms);
        self
    }

    /// Compute a single bucket across the whole range.
    pub fn single_bucket(mut self) -> Self {
        self.window = Window::FixedMs(0);
        self
    }

    /// Bucket by calendar periods (e.g. `Group::days().in_time_zone("Europe/Oslo")`).
    pub fn by_calendar(mut self, group: Group) -> Self {
        self.window = Window::Calendar(group);
        self
    }

    /// Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
    pub fn at_bounds(mut self, bounds_ms: &[i64]) -> Self {
        self.window = Window::Bounds(bounds_ms.to_vec());
        self
    }

    /// Use linear interpolation between consecutive readings.
    pub fn interpolate_linearly(mut self) -> Self {
        self.method = TwaMethod::Linear;
        self
    }

    /// Hold each reading constant until the next reading (step / zero-order hold; the default).
    pub fn step_forward(mut self) -> Self {
        self.method = TwaMethod::Step;
        self
    }

    /// Ignore gaps between consecutive readings longer than `gap` (stale data).
    pub fn ignore_gaps_longer_than(mut self, gap: Duration) -> Self {
        self.max_gap_ms = duration_to_ms_i64(gap);
        self
    }

    /// Alias for [`TimeWeightedAverageQuery::ignore_gaps_longer_than`].
    pub fn max_gap(self, gap: Duration) -> Self {
        self.ignore_gaps_longer_than(gap)
    }

    /// Allow segments of any length without marking gaps stale.
    pub fn no_gap_limit(mut self) -> Self {
        self.max_gap_ms = 0;
        self
    }

    /// Return buckets oldest first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Return buckets newest first.
    pub fn newest_first(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Explicit bucket ordering.
    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Limit the number of buckets returned.
    pub fn limit(mut self, max_buckets: u64) -> Self {
        self.limit = Some(max_buckets);
        self
    }

    /// Execute the time-weighted average query.
    pub fn execute(self) -> Result<Vec<TwaBucket>> {
        let opts = TwaOpts {
            method: self.method,
            max_gap_ms: self.max_gap_ms,
            order: self.order,
            limit: self.limit,
            approximate: false,
        };
        let range = self.start_ms..self.end_ms;
        match (self.target, self.window) {
            (Target::Client(c), Window::FixedMs(ms)) => c.query_twa(self.series, range, ms, opts),
            (Target::Client(c), Window::Calendar(g)) => c.query_twa_group(self.series, range, Some(&g), opts),
            (Target::Client(c), Window::Bounds(b)) => c.query_twa_bounds(self.series, range, &b, opts),
            (Target::Cluster(c), Window::FixedMs(ms)) => c.query_twa(self.series, range, ms, opts),
            (Target::Cluster(c), Window::Calendar(g)) => c.query_twa_group(self.series, range, Some(&g), opts),
            (Target::Cluster(c), Window::Bounds(b)) => c.query_twa_bounds(self.series, range, &b, opts),
        }
    }
}

/// Fluent builder for aggregate (count/sum/min/max/average) queries.
pub struct AggregateQuery<'a> {
    target: Target<'a>,
    series: SeriesId,
    start_ms: i64,
    end_ms: i64,
    window: Window,
    order: Order,
    limit: Option<u64>,
    filter: Option<ValueFilter>,
}

impl<'a> AggregateQuery<'a> {
    pub(crate) fn for_client(client: &'a mut Client, series: SeriesId) -> Self {
        Self {
            target: Target::Client(client),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    pub(crate) fn for_cluster(cluster: &'a ClusterClient, series: SeriesId) -> Self {
        Self {
            target: Target::Cluster(cluster),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    /// Query samples in the half-open time range `[start, end)`.
    pub fn between(mut self, start: SystemTime, end: SystemTime) -> Self {
        self.start_ms = system_time_to_ms(start);
        self.end_ms = system_time_to_ms(end);
        self
    }

    /// Query samples in the half-open time range `[start_ms, end_ms)` (epoch milliseconds).
    pub fn between_ms(mut self, start_ms: i64, end_ms: i64) -> Self {
        self.start_ms = start_ms;
        self.end_ms = end_ms;
        self
    }

    /// Query the entire stored history of the series.
    pub fn all_time(mut self) -> Self {
        self.start_ms = i64::MIN;
        self.end_ms = i64::MAX;
        self
    }

    /// Compute one bucket per fixed `interval`.
    pub fn every(mut self, interval: Duration) -> Self {
        self.window = Window::FixedMs(duration_to_ms_i64(interval));
        self
    }

    /// Readable alias for [`AggregateQuery::every`].
    pub fn window(self, interval: Duration) -> Self {
        self.every(interval)
    }

    /// Compute one bucket per fixed `interval_ms` milliseconds (`0` for a single bucket).
    pub fn every_ms(mut self, interval_ms: i64) -> Self {
        self.window = Window::FixedMs(interval_ms);
        self
    }

    /// Compute a single bucket across the whole range.
    pub fn single_bucket(mut self) -> Self {
        self.window = Window::FixedMs(0);
        self
    }

    /// Bucket by calendar periods.
    pub fn by_calendar(mut self, group: Group) -> Self {
        self.window = Window::Calendar(group);
        self
    }

    /// Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
    pub fn at_bounds(mut self, bounds_ms: &[i64]) -> Self {
        self.window = Window::Bounds(bounds_ms.to_vec());
        self
    }

    /// Return buckets oldest first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Return buckets newest first.
    pub fn newest_first(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Explicit bucket ordering.
    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Only the rows whose value matches (protocol version 18): `.matching(ValueFilter::at_least(80.0))`.
    pub fn matching(mut self, filter: ValueFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Limit the number of buckets returned.
    pub fn limit(mut self, max_buckets: u64) -> Self {
        self.limit = Some(max_buckets);
        self
    }

    /// Execute the aggregate query.
    pub fn execute(self) -> Result<Vec<Bucket>> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match (self.target, self.window) {
            (Target::Client(c), Window::FixedMs(ms)) => c.query_agg_ex(self.series, range, ms, opts),
            (Target::Client(c), Window::Calendar(g)) => c.query_group(self.series, range, Some(&g), opts),
            (Target::Client(c), Window::Bounds(b)) => c.query_bounds(self.series, range, &b, opts),
            (Target::Cluster(c), Window::FixedMs(ms)) => c.query_agg_ex(self.series, range, ms, opts),
            (Target::Cluster(c), Window::Calendar(g)) => c.query_group(self.series, range, Some(&g), opts),
            (Target::Cluster(c), Window::Bounds(b)) => c.query_bounds(self.series, range, &b, opts),
        }
    }

    /// Execute the query with the first and last value of every bucket (candles, the change of a meter).
    pub fn execute_first_last(self) -> Result<Vec<FirstLastBucket>> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match (self.target, self.window) {
            (Target::Client(c), Window::FixedMs(ms)) => c.query_first_last(self.series, range, ms, opts),
            (Target::Client(c), Window::Calendar(g)) => c.query_first_last_group(self.series, range, Some(&g), opts),
            (Target::Client(c), Window::Bounds(b)) => c.query_first_last_bounds(self.series, range, &b, opts),
            (Target::Cluster(c), Window::FixedMs(ms)) => c.query_first_last(self.series, range, ms, opts),
            (Target::Cluster(c), Window::Calendar(g)) => c.query_first_last_group(self.series, range, Some(&g), opts),
            (Target::Cluster(c), Window::Bounds(b)) => c.query_first_last_bounds(self.series, range, &b, opts),
        }
    }
}

/// Fluent builder for spread (variance, standard deviation, range) queries.
pub struct SpreadQuery<'a> {
    target: Target<'a>,
    series: SeriesId,
    start_ms: i64,
    end_ms: i64,
    window: Window,
    order: Order,
    limit: Option<u64>,
    filter: Option<ValueFilter>,
}

impl<'a> SpreadQuery<'a> {
    pub(crate) fn for_client(client: &'a mut Client, series: SeriesId) -> Self {
        Self {
            target: Target::Client(client),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    pub(crate) fn for_cluster(cluster: &'a ClusterClient, series: SeriesId) -> Self {
        Self {
            target: Target::Cluster(cluster),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            window: Window::FixedMs(0),
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    /// Query samples in the half-open time range `[start, end)`.
    pub fn between(mut self, start: SystemTime, end: SystemTime) -> Self {
        self.start_ms = system_time_to_ms(start);
        self.end_ms = system_time_to_ms(end);
        self
    }

    /// Query samples in the half-open time range `[start_ms, end_ms)` (epoch milliseconds).
    pub fn between_ms(mut self, start_ms: i64, end_ms: i64) -> Self {
        self.start_ms = start_ms;
        self.end_ms = end_ms;
        self
    }

    /// Query the entire stored history of the series.
    pub fn all_time(mut self) -> Self {
        self.start_ms = i64::MIN;
        self.end_ms = i64::MAX;
        self
    }

    /// Compute one bucket per fixed `interval`.
    pub fn every(mut self, interval: Duration) -> Self {
        self.window = Window::FixedMs(duration_to_ms_i64(interval));
        self
    }

    /// Readable alias for [`SpreadQuery::every`].
    pub fn window(self, interval: Duration) -> Self {
        self.every(interval)
    }

    /// Compute one bucket per fixed `interval_ms` milliseconds (`0` for a single bucket).
    pub fn every_ms(mut self, interval_ms: i64) -> Self {
        self.window = Window::FixedMs(interval_ms);
        self
    }

    /// Compute a single bucket across the whole range.
    pub fn single_bucket(mut self) -> Self {
        self.window = Window::FixedMs(0);
        self
    }

    /// Bucket by calendar periods.
    pub fn by_calendar(mut self, group: Group) -> Self {
        self.window = Window::Calendar(group);
        self
    }

    /// Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
    pub fn at_bounds(mut self, bounds_ms: &[i64]) -> Self {
        self.window = Window::Bounds(bounds_ms.to_vec());
        self
    }

    /// Return buckets oldest first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Return buckets newest first.
    pub fn newest_first(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Explicit bucket ordering.
    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }

    /// Only the rows whose value matches (protocol version 18): `.matching(ValueFilter::at_least(80.0))`.
    pub fn matching(mut self, filter: ValueFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Limit the number of buckets returned.
    pub fn limit(mut self, max_buckets: u64) -> Self {
        self.limit = Some(max_buckets);
        self
    }

    /// Execute the spread query.
    pub fn execute(self) -> Result<Vec<SpreadBucket>> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match (self.target, self.window) {
            (Target::Client(c), Window::FixedMs(ms)) => c.query_spread(self.series, range, ms, opts),
            (Target::Client(c), Window::Calendar(g)) => c.query_spread_group(self.series, range, Some(&g), opts),
            (Target::Client(c), Window::Bounds(b)) => c.query_spread_bounds(self.series, range, &b, opts),
            (Target::Cluster(c), Window::FixedMs(ms)) => c.query_spread(self.series, range, ms, opts),
            (Target::Cluster(c), Window::Calendar(g)) => c.query_spread_group(self.series, range, Some(&g), opts),
            (Target::Cluster(c), Window::Bounds(b)) => c.query_spread_bounds(self.series, range, &b, opts),
        }
    }
}

/// Fluent builder for visually-preserving LTTB downsampling queries.
pub struct DownsampleQuery<'a> {
    target: Target<'a>,
    series: SeriesId,
    start_ms: i64,
    end_ms: i64,
    max_points: u64,
    order: Order,
    limit: Option<u64>,
    filter: Option<ValueFilter>,
}

impl<'a> DownsampleQuery<'a> {
    pub(crate) fn for_client(client: &'a mut Client, series: SeriesId) -> Self {
        Self {
            target: Target::Client(client),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            max_points: 1000,
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    pub(crate) fn for_cluster(cluster: &'a ClusterClient, series: SeriesId) -> Self {
        Self {
            target: Target::Cluster(cluster),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            max_points: 1000,
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    /// Query samples in the half-open time range `[start, end)`.
    pub fn between(mut self, start: SystemTime, end: SystemTime) -> Self {
        self.start_ms = system_time_to_ms(start);
        self.end_ms = system_time_to_ms(end);
        self
    }

    /// Query samples in the half-open time range `[start_ms, end_ms)` (epoch milliseconds).
    pub fn between_ms(mut self, start_ms: i64, end_ms: i64) -> Self {
        self.start_ms = start_ms;
        self.end_ms = end_ms;
        self
    }

    /// Query the entire stored history of the series.
    pub fn all_time(mut self) -> Self {
        self.start_ms = i64::MIN;
        self.end_ms = i64::MAX;
        self
    }

    /// Maximum number of points to preserve via LTTB (default 1000).
    pub fn max_points(mut self, max_points: u64) -> Self {
        self.max_points = max_points;
        self
    }

    /// Return points oldest first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Return points newest first.
    pub fn newest_first(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Only the rows whose value matches (protocol version 18): `.matching(ValueFilter::at_least(80.0))`.
    pub fn matching(mut self, filter: ValueFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Limit the number of points returned.
    pub fn limit(mut self, max_returned: u64) -> Self {
        self.limit = Some(max_returned);
        self
    }

    /// Execute the LTTB downsampling query.
    pub fn execute(self) -> Result<Rows> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match self.target {
            Target::Client(c) => c.query_lttb(self.series, range, self.max_points, opts),
            Target::Cluster(c) => c.query_lttb(self.series, range, self.max_points, opts),
        }
    }
}

/// Fluent builder for raw points queries.
pub struct PointsQuery<'a> {
    target: Target<'a>,
    series: SeriesId,
    start_ms: i64,
    end_ms: i64,
    order: Order,
    limit: Option<u64>,
    filter: Option<ValueFilter>,
}

impl<'a> PointsQuery<'a> {
    pub(crate) fn for_client(client: &'a mut Client, series: SeriesId) -> Self {
        Self {
            target: Target::Client(client),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    pub(crate) fn for_cluster(cluster: &'a ClusterClient, series: SeriesId) -> Self {
        Self {
            target: Target::Cluster(cluster),
            series,
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            order: Order::Asc,
            limit: None,
            filter: None,
        }
    }

    /// Query samples in the half-open time range `[start, end)`.
    pub fn between(mut self, start: SystemTime, end: SystemTime) -> Self {
        self.start_ms = system_time_to_ms(start);
        self.end_ms = system_time_to_ms(end);
        self
    }

    /// Query samples in the half-open time range `[start_ms, end_ms)` (epoch milliseconds).
    pub fn between_ms(mut self, start_ms: i64, end_ms: i64) -> Self {
        self.start_ms = start_ms;
        self.end_ms = end_ms;
        self
    }

    /// Query the entire stored history of the series.
    pub fn all_time(mut self) -> Self {
        self.start_ms = i64::MIN;
        self.end_ms = i64::MAX;
        self
    }

    /// Return points oldest first.
    pub fn oldest_first(mut self) -> Self {
        self.order = Order::Asc;
        self
    }

    /// Return points newest first.
    pub fn newest_first(mut self) -> Self {
        self.order = Order::Desc;
        self
    }

    /// Only the rows whose value matches (protocol version 18): `.matching(ValueFilter::at_least(80.0))`.
    pub fn matching(mut self, filter: ValueFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Limit the number of points returned.
    pub fn limit(mut self, max_points: u64) -> Self {
        self.limit = Some(max_points);
        self
    }

    /// Fetch float32 points.
    pub fn execute(self) -> Result<Points> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match self.target {
            Target::Client(c) => c.query_points(self.series, range, opts),
            Target::Cluster(c) => c.query_points(self.series, range, opts),
        }
    }

    /// Fetch typed rows (float32, float64, int64, bool, state, nullable).
    pub fn execute_rows(self) -> Result<Rows> {
        let opts = QueryOpts { order: self.order, limit: self.limit, filter: self.filter, ..QueryOpts::default() };
        let range = self.start_ms..self.end_ms;
        match self.target {
            Target::Client(c) => c.query_rows(self.series, range, opts),
            Target::Cluster(c) => c.query_rows(self.series, range, opts),
        }
    }
}
