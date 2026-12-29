// SPDX-License-Identifier: Apache-2.0
//! A client for tsdbd, the network server of the tsdb time series database.
//!
//! One [`Client`] is one TCP connection. With it you create series, insert
//! rows and read them back, raw or aggregated into buckets.
//!
//! ```no_run
//! use tsdb_client::{Client, Group, QueryOpts, Unit};
//!
//! let mut c = Client::connect(("127.0.0.1", tsdb_client::DEFAULT_PORT))?;
//!
//! // a series has a name and a numeric id
//! let id = c.series("tank.level_bar")?;
//!
//! // insert rows: timestamps in ms since 1970-01-01 UTC, and values
//! c.insert_series(id, &[1_700_000_000_000, 1_700_000_060_000], &[4.2, 4.3])?;
//!
//! // read them back, newest first
//! for (ts, v) in c.query_points(id, .., QueryOpts::desc())?.iter() {
//!     println!("{ts} {v}");
//! }
//!
//! // one bucket per day in Oslo, with count, sum, min, max
//! let days = Group::new(Unit::Day).timezone("Europe/Oslo");
//! for b in c.query_group(id, .., Some(&days), QueryOpts::asc())? {
//!     println!("{} {} {}", b.start, b.count, b.avg());
//! }
//! # Ok::<(), tsdb_client::Error>(())
//! ```
//!
//! # Basics
//!
//! - **Time** is `i64` milliseconds since the epoch. A time range is any Rust
//!   range of those: `t0..t1` includes `t0` and stops before `t1`; `..` is
//!   everything.
//! - **Value types.** A series has a [`ValueType`], fixed when it is created:
//!   float32 (what [`Client::series`] creates), float64, int64, bool or state
//!   (codes of names, see [`Client::state`]). Typed values travel as a
//!   [`Column`], whose validity [`Bitmap`] marks nulls
//!   ([`Client::insert_series_values`], [`Client::query_rows`]). Float32
//!   series also have a fast path with plain `f32` slices
//!   ([`Client::insert_series`], [`Client::query_points`]).
//! - **Series ids** are [`SeriesId`] (`u64`), handed out by the database: opaque numbers, not dense (list
//!   them with `Db::series_ids`, not `0..series_count`). Protocol 11 carries all 64 bits; `u64::MAX` is
//!   reserved (the marker of a request with a series per row) and refused as the id of an insert.
//! - **Writing a timestamp again** adds a second row, unless the series was made with [`SERIES_UNIQUE_TS`]: there the
//!   last write wins.
//! - **Aggregates** ([`Client::query_agg`], [`Client::query_group`],
//!   [`Client::query_bounds`]) return [`Bucket`]s with count, sum, min and
//!   max; they skip nulls.
//! - **Time zones.** The server knows UTC only. For local days, weeks,
//!   months, quarters or years, the client computes the UTC instants where
//!   the periods begin ([`calendar_bounds`]) from the system's time zone
//!   files, and the server groups by those. [`Client::query_group`] does
//!   this for you.
//! - **Errors.** Every call returns [`Result`]. An error status from the
//!   server is [`Error::Server`] with a [`Status`]; [`Error::code`] gives the
//!   `TSDB_ERR_*` number. After an I/O or protocol error the client refuses
//!   further calls: connect again.
//! - **Speed.** Inserts are compressed with zstd for servers of protocol
//!   version 3 or later ([`Client::set_compression`]; level -1 by default, 0
//!   turns it off). Many small inserts go faster sent without waiting for
//!   each answer ([`Client::insert_series_async`], then [`Client::wait`]).
//!
//! The protocol is described in `include/tsdb_protocol.h` of the tsdb
//! repository; this crate mirrors the C client in `client/tsdb_client.h`.
//! Its dependencies are `zstd`, `rayon` (the thread pool of the batch calls: [`Pool`] and the
//! `*_many` calls of `Db`), `sha2` and `hmac` (the login) and, on Unix, `libc` (for the TCP keepalive
//! options and the login's nonces). The embedded `Db` (the database inside your process) is not here: it is
//! the crate `intellistream-tsdb-embedded` (AGPL-3.0-only), which builds on this one.
//!
//! A tsdbd that requires a login (the default) is reached with [`Client::connect_opts`] or
//! [`Pool::connect_opts`] and a [`ConnectOptions`] naming the user and the password; the users and their
//! grants are managed with [`Client::user_create`], [`Client::grant`] and the calls beside them.
#![warn(missing_docs)]

mod auth;
mod batch;
mod calendar;
mod client;
mod cluster;
mod database;
mod error;
mod feed;
mod filter;
mod fluent;
mod ha;
mod keepalive;
mod latest;
mod pack;
mod protocol;
mod spool;
mod stats;
mod tls;
mod types;
mod value;

#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use auth::test_hooks;
pub use auth::{Grant, PASSWORD_MAX, Rights, SCRAM_ITERATIONS, Selector, User};
pub use batch::{AggQuery, InsertBatch, Pool, RangeQuery, Target};
pub use calendar::calendar_bounds;
pub use client::{CONNECT_TIMEOUT, Client, ConnectOptions, DEFAULT_COMPRESSION};
pub use cluster::{
    ClusterClient, ClusterOptions, DEFAULT_CONNECTIONS_PER_NODE, DEFAULT_TOPOLOGY_REFRESH, volume_of,
};
pub use database::Database;
pub use error::{Error, Result, Status, strerror};
pub use feed::{
    FEED_END_SLOT_INVALID, FEED_END_SLOT_MISSING, FEED_EV_SLOT_RESYNCING, FEED_SLOT_ACTIVE, FEED_SLOT_ALL_VOLUMES,
    FEED_SLOT_FROM_OLDEST, FEED_SLOT_INV_AGE, FEED_SLOT_INV_BYTES, FEED_SLOT_INV_FREE, FEED_SLOT_INV_NONE,
    FEED_SLOT_INVALID, FEED_SLOT_RESET, FEED_SLOT_RESYNCED, FEED_SLOT_RESYNCING, FeedChange, FeedCursor, FeedEvent,
    FeedInfo, FeedOpts, FeedOrigin, FeedSlotInfo, FeedSlotSpec, FeedSlotVolInfo,
};
pub use filter::{FilterConfig, FilterStats, SeriesFilter};
pub use fluent::{AggregateQuery, DownsampleQuery, PointsQuery, SpreadQuery, TimeWeightedAverageQuery};
pub use ha::{
    DEFAULT_RETRY_BUDGET, ErrorInfo, MOVED_HANDOFF, Moved, PartialVol, TOPO_TIER_CORRUPT, TOPO_TIER_LOST,
    TOPO_TIER_NONE, TOPO_TIER_OK, TOPO_TIER_UNAVAILABLE, TOPO_YOUNG_NA, TopoNode, TopoVol, Topology, Unavailable,
    VOL_ANY, WHY_LOST, WHY_TOO_MANY_PARTS,
};
pub use keepalive::KeepAlive;
pub use latest::{Latest, LatestKind, LatestOpts, LatestValue};
pub use protocol::{DEFAULT_PORT, PROTOCOL_VERSION};
pub use spool::{
    DEFAULT_SPOOL_INITIAL_BACKOFF, DEFAULT_SPOOL_MAX_BACKOFF, DEFAULT_SPOOL_MAX_BYTES, DEFAULT_SPOOL_MEM_BYTES,
    DEFAULT_SPOOL_RETRY_BUDGET, FullPolicy, Spool, SpoolOptions, SpoolStats,
};
pub use stats::{
    Hot, HotKind, SSTAT_NO_BOUND, SSTAT_NO_RANGE, SSTAT_WRITE_FROM_MTIME, SeriesStat, TenantCaller, TenantNumbers,
    TenantOpts, TenantRow, TenantStats,
};
pub use tls::{ReconnectOptions, TlsOptions};
pub use types::{
    Bucket, Buckets, FirstLastBucket, Group, LOSSY_F_ABS, LOSSY_F_DEADBAND, LOSSY_F_REL, LOSSY_F_SUMMARY,
    LOSSY_F_SUMMARY_APPROX, LOSSY_F_SWINGDOOR, LOSSY_HISTORY_MAX, LOSSY_MULTI_MAX, LOSSY_RULE_ALL_VOLUMES,
    LOSSY_RULE_EXISTING, LOSSY_RULE_PAT_MAX, LOSSY_SEL_ALL, LOSSY_SEL_GLOB, LOSSY_SEL_NAME, LOSSY_SEL_PREFIX,
    LOSSY_TS_ALL, LOSSY_TS_NOW, LossyBound, LossyConfig, LossyMode, LossyRule, LossySelector, MultiOpts, Order, Points,
    QueryOpts, QueryStats, ResampleMethod, ResampleOpts, Rows, SERIES_UNIQUE_TS, SUMMARY_MAX_INTERVAL_MS,
    SUMMARY_MIN_HORIZON_MS, SUMMARY_MIN_INTERVAL_MS, SeriesInfo, SeriesListPage, SpreadBucket, Stats, SummaryPolicy,
    SummaryRule, TwaBucket, TwaMethod, TwaOpts, Unit, ValueFilter, WRITE_EXACT,
};
/// A series id: 64 bits, handed out by the database, valid for its life. Ids are not dense.
pub type SeriesId = u64;

pub use value::{Bitmap, Column, ColumnRef, NULL_F32_BITS, NULL_F64_BITS, Native, Value, ValueType, Values, ValuesRef};

/// What the sibling crate `intellistream-tsdb-embedded` (the embedded `Db`) builds on. Not a public API: no
/// semver promise, so that crate pins this one with `=`.
#[doc(hidden)]
pub mod __private {
    pub use crate::batch::{chains, par_map};
    pub use crate::client::bounds;
    pub use crate::error::*;
    pub use crate::feed::*;
    pub use crate::latest::*;
    pub use crate::types::*;
    pub use crate::value::*;
}
