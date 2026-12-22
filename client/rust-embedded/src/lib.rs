// SPDX-License-Identifier: AGPL-3.0-only
//! The database inside this process: [`Db`] calls the C engine (crate `tsdb-sys`) directly,
//! with no tsdbd and no network, and mirrors [`Client`](tsdb_client::Client) method for method.
//!
//! Design notes:
//! - A [`Db`] is `Send + Sync` and every method takes `&self`: the engine is thread safe for one
//!   handle (`tsdb.h`: "All functions are thread safe"), so threads share a `Db` (or an
//!   `Arc<Db>`) without a lock. The handle is closed when the `Db` is dropped, or by
//!   [`Db::close`], which reports the result.
//! - Errors are the TCP client's [`Error`]: an engine status is [`Error::Server`] with the
//!   same [`Status`] tsdbd would have sent, so code that matches on statuses works for both.
//! - Query callbacks run on the calling thread, inside the engine. They are called through
//!   `extern "C"` trampolines that catch a panic, stop the query and resume the panic once the
//!   engine has returned, so a panic never unwinds through C. The slices a callback gets point
//!   into the engine's buffers (zero copy) and cannot outlive the call.
//! - Every array the engine allocates (buckets, bounds) is copied and freed with `tsdb_free`.
//! - Raw queries stream chunks of decoded rows; [`Db::query_chunks`] hands them over without a
//!   copy, [`Db::query_values`] as a [`Column`] like the TCP client.

use std::any::Any;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fmt;
use std::ops::{ControlFlow, RangeBounds};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::ptr::{self, NonNull};
use std::sync::Mutex;

use tsdb_sys as sys;

use tsdb_client::__private::{
    Bitmap, Bucket, Column, ColumnRef, Error, FirstLastBucket, Group, Order, Points, QueryOpts, QueryStats,
    ResampleOpts, Result, Rows, SpreadBucket, Stats, Status, TwaBucket, TwaMethod, TwaOpts, Value, ValueFilter,
    ValueType, Values, ValuesRef, bounds,
};
use tsdb_client::{
    LOSSY_HISTORY_MAX, LOSSY_MULTI_MAX, LOSSY_RULE_PAT_MAX, LossyBound, LossyConfig, LossyMode, LossyRule,
    LossySelector, SeriesId, SummaryPolicy, SummaryRule,
};

pub use tsdb_client::{
    LOSSY_F_ABS as TSDB_LOSSY_F_ABS, LOSSY_F_DEADBAND as TSDB_LOSSY_F_DEADBAND, LOSSY_F_REL as TSDB_LOSSY_F_REL,
    LOSSY_F_SUMMARY as TSDB_LOSSY_F_SUMMARY, LOSSY_F_SUMMARY_APPROX as TSDB_LOSSY_F_SUMMARY_APPROX,
    LOSSY_F_SWINGDOOR as TSDB_LOSSY_F_SWINGDOOR, LOSSY_TS_ALL as TSDB_LOSSY_TS_ALL,
    LOSSY_TS_NOW as TSDB_LOSSY_TS_NOW, LossyBound as EmbeddedLossyBound, LossyConfig as EmbeddedLossyConfig,
    LossyMode as EmbeddedLossyMode, SUMMARY_MAX_INTERVAL_MS as TSDB_SUMMARY_MAX_INTERVAL_MS,
    SUMMARY_MIN_HORIZON_MS as TSDB_SUMMARY_MIN_HORIZON_MS, SUMMARY_MIN_INTERVAL_MS as TSDB_SUMMARY_MIN_INTERVAL_MS,
    SummaryPolicy as EmbeddedSummaryPolicy, SummaryRule as EmbeddedSummaryRule, WRITE_EXACT as TSDB_WRITE_EXACT,
};

mod batch;
mod database;
mod feed;
mod latest;
mod multi;
mod stats;

pub use feed::{Feed, FeedKeep};

/// How the engine encodes float values (`TSDB_VALUES_*`); all are lossless.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValueCodec {
    /// Scaled decimal integers where that is exact, else the smallest of the float codecs.
    #[default]
    Auto,
    /// Gorilla XOR for every granule.
    Gorilla,
    /// Chimp XOR for every granule.
    Chimp,
}

/// Options of [`Db::open`] (`tsdb_options`). `Options::default()` holds the engine's defaults;
/// change fields with struct update syntax:
///
/// ```
/// let opts = tsdb_embedded::Options { fsync: false, merge_threads: 1, ..Default::default() };
/// # let _ = opts;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// Width of a time partition in ms; fixed when the database is created. Default 1 day.
    pub partition_ms: i64,
    /// Partition classes; fixed when the database is created. Default true: a series slower than about one
    /// row per 1.3 s (at the defaults: under eight granules per partition) gets partitions of 7, 28 or 364
    /// base partitions, chosen from its rate. False: every series in base partitions.
    pub partition_classes: bool,
    /// Rows per granule; fixed when the database is created. Default 8192.
    pub granule_rows: u32,
    /// zstd level of the blocks merges write; 0 disables zstd. Default 1.
    pub zstd_level: i32,
    /// zstd level of the parts inserts and memtable flushes write; default 0: none (faster to write, larger
    /// until a background merge re-encodes them at `zstd_level`). -1: `zstd_level`, as merges.
    pub insert_zstd_level: i32,
    /// Bytes of memory for the latest tables of the whole process (16 bytes a series); default RAM / 16; 0: no
    /// table, `latest` is answered from the parts and memtables (the same answers, much slower per series).
    pub latest_cache: usize,
    /// Value encoding.
    pub value_codec: ValueCodec,
    /// fsync parts before publishing them. Default true.
    pub fsync: bool,
    /// Background merge threads; 0 disables merges. Default 2.
    pub merge_threads: i32,
    /// Threads for one query. Default: every logical CPU.
    pub query_threads: i32,
    /// Memtable rows before it is flushed into parts. Default 1 M.
    pub buffer_rows: usize,
    /// Memtable age in ms before it is flushed into parts. Default 5000.
    pub flush_interval_ms: i32,
    /// 0: every small write waits for the WAL fsync (group commit, the default); N > 0: the WAL
    /// is synced every N ms in the background; -1: no WAL, small writes live in memory until flushed.
    pub wal_sync_ms: i32,
    /// Inserts below this many rows go WAL + memtable, larger ones straight to parts. Default 65536.
    pub wal_max_batch_rows: usize,
    /// Merges never produce parts larger than this. Default 4 GiB.
    pub max_part_bytes: u64,
    /// Open without writing, merging or locking exclusively.
    pub read_only: bool,
    /// Read only, and keep following a writer of the same directory.
    pub follow: bool,
    /// How often a follower polls the writer's MANIFEST, in ms. Default 100.
    pub refresh_ms: i32,
    /// A partition without new parts for this many seconds is merged down; -1 never. Default 300.
    pub merge_idle_s: i32,
    /// Parts replaced by merges are deleted this many seconds later (for readers on NFS). Default 480.
    pub obsolete_part_lifetime_s: i32,
    /// Queries check each granule's checksum before decoding it (a mismatch is [`Error::Server`] with
    /// `TSDB_ERR_CORRUPT`). Default false: for storage that checks its data itself (ZFS, ECC memory).
    pub verify_checksums: bool,
    /// Each part's granule index and tombstones are copied into memory when the open checks them, so damage that
    /// reaches the file later cannot change what queries see; about 32 to 51 bytes of RAM per granule. Default
    /// false: read in place (damage after the open can give wrong answers, never a read outside the part).
    pub pin_index: bool,
    /// A part holding rows past their series' retention is rewritten without them once it is this many
    /// seconds old; -1 never (merges still drop them). Default 3600.
    pub retention_merge_s: i32,
    /// [`series_at`](Db::series_at) and [`series_create`](Db::series_create) add a volume for a path that is
    /// not one yet (with the checks of `tsdb_volume_add`); false: such a path is NotFound. Default true.
    pub create_volumes: bool,
    /// Threads one query (or one multi-series call) uses at most, its caller included; 0: `query_threads`.
    pub request_threads: i32,
    /// Statistics of what is stored (docs/design-stats.md): -1 off (no sweeper thread, no query counters,
    /// column totals 0); 0 lazy, the sweeper starts at the first volume-stats call (default); 1 with the open.
    pub stats: i32,
    /// The stats sweeper reads at most this many MB/s of granule indexes; 0: 256; negative: no cap.
    pub stats_sweep_mb_s: i32,
}

impl Default for Options {
    fn default() -> Options {
        let mut o = sys::tsdb_options::default();
        unsafe { sys::tsdb_options_init(&mut o) };
        Options {
            partition_ms: o.partition_ms,
            partition_classes: o.partition_classes != 0,
            granule_rows: o.granule_rows,
            zstd_level: o.zstd_level,
            insert_zstd_level: o.insert_zstd_level,
            stats: o.stats,
            stats_sweep_mb_s: o.stats_sweep_mb_s,
            latest_cache: o.latest_cache,
            value_codec: match o.value_codec {
                sys::TSDB_VALUES_GORILLA => ValueCodec::Gorilla,
                sys::TSDB_VALUES_CHIMP => ValueCodec::Chimp,
                _ => ValueCodec::Auto,
            },
            fsync: o.fsync != 0,
            merge_threads: o.merge_threads,
            query_threads: o.query_threads,
            buffer_rows: o.buffer_rows,
            flush_interval_ms: o.flush_interval_ms,
            wal_sync_ms: o.wal_sync_ms,
            wal_max_batch_rows: o.wal_max_batch_rows,
            max_part_bytes: o.max_part_bytes,
            read_only: o.read_only != 0,
            follow: o.follow != 0,
            refresh_ms: o.refresh_ms,
            merge_idle_s: o.merge_idle_s,
            obsolete_part_lifetime_s: o.obsolete_part_lifetime_s,
            verify_checksums: o.verify_checksums != 0,
            pin_index: o.pin_index != 0,
            retention_merge_s: o.retention_merge_s,
            create_volumes: o.create_volumes != 0,
            request_threads: o.request_threads,
        }
    }
}

impl Options {
    fn to_c(&self) -> sys::tsdb_options {
        sys::tsdb_options {
            partition_ms: self.partition_ms,
            granule_rows: self.granule_rows,
            zstd_level: self.zstd_level,
            value_codec: match self.value_codec {
                ValueCodec::Auto => sys::TSDB_VALUES_AUTO,
                ValueCodec::Gorilla => sys::TSDB_VALUES_GORILLA,
                ValueCodec::Chimp => sys::TSDB_VALUES_CHIMP,
            },
            fsync: self.fsync as c_int,
            merge_threads: self.merge_threads,
            query_threads: self.query_threads,
            buffer_rows: self.buffer_rows,
            flush_interval_ms: self.flush_interval_ms,
            wal_sync_ms: self.wal_sync_ms,
            wal_max_batch_rows: self.wal_max_batch_rows,
            max_part_bytes: self.max_part_bytes,
            read_only: self.read_only as c_int,
            follow: self.follow as c_int,
            refresh_ms: self.refresh_ms,
            merge_idle_s: self.merge_idle_s,
            obsolete_part_lifetime_s: self.obsolete_part_lifetime_s,
            verify_checksums: self.verify_checksums as c_int,
            retention_merge_s: self.retention_merge_s,
            // the wall clock: CLOCK_REALTIME
            clock_ms: None,
            clock_arg: std::ptr::null_mut(),
            create_volumes: self.create_volumes as c_int,
            request_threads: self.request_threads,
            partition_classes: self.partition_classes as c_int,
            pin_index: self.pin_index as c_int,
            insert_zstd_level: self.insert_zstd_level,
            stats: self.stats,
            stats_sweep_mb_s: self.stats_sweep_mb_s,
            latest_cache: self.latest_cache,
            // the defaults; the tenant list is not offered here yet
            stats_recompute_s: 0,
            stats_resident_s: 0,
            tenants: std::ptr::null(),
            ntenants: 0,
        }
    }
}

/// One part file, as [`Db::parts`] lists them (`tsdb_part_info`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInfo {
    /// File name.
    pub name: String,
    /// The number of the base partition (`partition_ms`) its partition starts in; with partition classes a
    /// partition is (`partition`, `cls`).
    pub partition: i64,
    /// Oldest timestamp in it.
    pub min_ts: i64,
    /// Newest timestamp in it.
    pub max_ts: i64,
    /// Rows.
    pub rows: u64,
    /// Bytes on disk.
    pub bytes: u64,
    /// Granules.
    pub granules: u64,
    /// Merge level: 0 for a part an insert wrote.
    pub level: u32,
    /// When the file was written (Unix seconds).
    pub created_s: i64,
    /// When its newest rows were inserted (Unix seconds).
    pub written_s: i64,
    /// Partition class 0 to 3: 1, 7, 28 or 364 base partitions.
    pub cls: i32,
    /// The partition's time range `[start_ms, end_ms)`.
    pub start_ms: i64,
    /// End of the partition (exclusive).
    pub end_ms: i64,
}

/// Borrowed values of one chunk of a raw query, as the engine holds them: no copy.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum RawValues<'a> {
    /// float32 values.
    Float32(&'a [f32]),
    /// float64 values.
    Float64(&'a [f64]),
    /// int64 values.
    Int64(&'a [i64]),
    /// bool values as bytes: 0 false, 1 true (a null's byte is unspecified).
    Bool(&'a [u8]),
    /// State codes.
    State(&'a [u32]),
    /// 64-bit persistent counter deltas.
    Counter(&'a [i64]),
}

/// One chunk of a raw query of any type ([`Db::query_chunks`]), borrowed from the engine.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChunkRef<'a> {
    /// The values; a null's value is unspecified.
    pub values: RawValues<'a>,
    /// Validity bitmap, bit i (LSB first) set when value i is known; `None`: all are known.
    pub valid: Option<&'a [u8]>,
    len: usize,
}

impl ChunkRef<'_> {
    /// Number of rows.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the chunk has no rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The value type.
    pub fn value_type(&self) -> ValueType {
        match self.values {
            RawValues::Float32(_) => ValueType::Float32,
            RawValues::Float64(_) => ValueType::Float64,
            RawValues::Int64(_) => ValueType::Int64,
            RawValues::Bool(_) => ValueType::Bool,
            RawValues::State(_) => ValueType::State,
            RawValues::Counter(_) => ValueType::Counter,
        }
    }

    /// Whether row `i` is null.
    pub fn is_null(&self, i: usize) -> bool {
        assert!(i < self.len, "row {i} of {}", self.len);
        self.valid.is_some_and(|v| v[i >> 3] >> (i & 7) & 1 == 0)
    }

    /// Whether any row is null.
    pub fn has_nulls(&self) -> bool {
        let Some(v) = self.valid else { return false };
        let full = self.len / 8;
        v[..full].iter().any(|&b| b != 0xff) || (self.len & 7 != 0 && v[full] | !((1u8 << (self.len & 7)) - 1) != 0xff)
    }

    /// Appends the values to `col` (which must have the chunk's type): validity only if needed.
    fn append_to(&self, col: &mut Column) {
        let before = col.len();
        match (&mut col.values, self.values) {
            (Values::Float32(d), RawValues::Float32(s)) => d.extend_from_slice(s),
            (Values::Float64(d), RawValues::Float64(s)) => d.extend_from_slice(s),
            (Values::Int64(d), RawValues::Int64(s)) => d.extend_from_slice(s),
            (Values::Bool(d), RawValues::Bool(s)) => d.extend(s.iter().map(|&b| b != 0)),
            (Values::State(d), RawValues::State(s)) => d.extend_from_slice(s),
            (Values::Counter(d), RawValues::Counter(s)) => d.extend_from_slice(s),
            _ => unreachable!("chunk of another type"),
        }
        match (self.has_nulls().then_some(self.valid).flatten(), &mut col.valid) {
            (Some(bits), valid) => {
                valid.get_or_insert_with(|| Bitmap::all_valid(before)).extend_from_wire(bits, self.len)
            }
            (None, Some(valid)) => valid.extend_valid(self.len),
            (None, None) => {}
        }
    }

    /// Copies the chunk into an owned [`Column`] (with a bitmap only if there are nulls).
    pub fn to_column(&self) -> Column {
        let mut col = Column::empty(self.value_type());
        self.append_to(&mut col);
        col
    }
}

impl<'a> ChunkRef<'a> {
    /// # Safety
    /// `v` describes `n` rows that stay valid for `'a`.
    unsafe fn from_c(v: &sys::tsdb_values, n: usize) -> Option<ChunkRef<'a>> {
        unsafe {
            let values = match v.type_ {
                sys::TSDB_FLOAT32 => RawValues::Float32(slice(v.values.cast(), n)),
                sys::TSDB_FLOAT64 => RawValues::Float64(slice(v.values.cast(), n)),
                sys::TSDB_INT64 => RawValues::Int64(slice(v.values.cast(), n)),
                sys::TSDB_BOOL => RawValues::Bool(slice(v.values.cast(), n)),
                sys::TSDB_STATE => RawValues::State(slice(v.values.cast(), n)),
                sys::TSDB_COUNTER => RawValues::Counter(slice(v.values.cast(), n)),
                _ => return None,
            };
            let valid = (!v.valid.is_null()).then(|| slice(v.valid, n.div_ceil(8)));
            Some(ChunkRef { values, valid, len: n })
        }
    }
}

/// An open database in this process: the embedded counterpart of [`Client`](tsdb_client::Client).
///
/// ```no_run
/// use tsdb_client::{Group, QueryOpts, Unit};
/// use tsdb_embedded::{Db, Options};
///
/// let db = Db::open("/tmp/plant", &Options::default())?;
/// let id = db.series("tank.level_bar")?;
/// db.insert_series(id, &[1_700_000_000_000, 1_700_000_060_000], &[4.2, 4.3])?;
/// for (ts, v) in db.query_points(id, .., QueryOpts::desc())?.iter() {
///     println!("{ts} {v}");
/// }
/// let days = Group::new(Unit::Day).timezone("Europe/Oslo");
/// for b in db.query_group(id, .., Some(&days), QueryOpts::asc())? {
///     println!("{} {} {}", b.start, b.count, b.avg());
/// }
/// db.close()?;
/// # Ok::<(), tsdb_client::Error>(())
/// ```
///
/// One process may open a directory once: a second [`Db::open`] of it (here or in tsdbd) fails
/// with [`Status::Locked`], unless it is [`Options::read_only`].
pub struct Db {
    db: NonNull<sys::tsdb>,
    path: PathBuf,
    /// The engine keeps the last query's statistics per thread, for whatever handle ran it; kept
    /// here after each query they belong to this Db, as they belong to a connection in the
    /// TCP client.
    last: Mutex<sys::tsdb_query_stats>,
}

// The engine is thread safe for one handle (tsdb.h), and the handle is not tied to a thread.
unsafe impl Send for Db {}
unsafe impl Sync for Db {}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db").field("path", &self.path).finish()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        unsafe { sys::tsdb_close(self.db.as_ptr()) };
    }
}

/// The `TSDB_ABI_VERSION` this crate was written for. A struct can keep its size while its fields move
/// (`tsdb_series_result` did when ids became 64 bits), so the engine's number is compared, not sizes.
const ABI_VERSION: c_int = 10;

fn check_abi(found: c_int) -> Result<()> {
    if found != ABI_VERSION {
        return Err(Error::Protocol(format!(
            "the tsdb engine linked in has ABI version {found}; this tsdb_client was written for {ABI_VERSION} \
             (use the tsdb-sys of the same release)"
        )));
    }
    Ok(())
}

fn check(rc: c_int) -> Result<()> {
    if rc < 0 { Err(Error::Server(Status::from_code(rc))) } else { Ok(()) }
}

/// A slice from a C pointer that may be null when `n` is 0.
///
/// # Safety
/// `p` points at `n` values valid for `'a`.
unsafe fn slice<'a, T>(p: *const T, n: usize) -> &'a [T] {
    if n == 0 { &[] } else { unsafe { std::slice::from_raw_parts(p, n) } }
}

fn c_string(what: &str, s: &str) -> Result<CString> {
    if s.is_empty() {
        return Err(Error::InvalidArgument(format!("{what} is empty")));
    }
    CString::new(s).map_err(|_| Error::InvalidArgument(format!("{what} contains a NUL byte")))
}

/// A string the engine keeps until close, or `NotFound` for NULL.
fn c_str(p: *const c_char) -> Result<String> {
    if p.is_null() {
        return Err(Error::Server(Status::NotFound));
    }
    Ok(unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned())
}

fn check_lengths(series: Option<&[SeriesId]>, ts: &[i64], values: usize) -> Result<()> {
    if ts.len() != values || series.is_some_and(|s| s.len() != ts.len()) {
        return Err(Error::InvalidArgument(format!(
            "column lengths differ: {} timestamps, {values} values{}",
            ts.len(),
            series.map_or(String::new(), |s| format!(", {} series", s.len()))
        )));
    }
    Ok(())
}

/// An id no volume can have: a zero volume field (an id cut to 32 bits) or any of bits 48-63.
fn malformed(id: SeriesId) -> bool {
    id >> 48 != 0 || id >> 32 == 0
}

/// The C options of a query, or `None` for a limit of 0, which asks for nothing (in C, 0 means
/// no limit; the Rust API follows the TCP client).
fn c_opts(o: QueryOpts) -> Option<sys::tsdb_query_opts> {
    let limit = match o.limit {
        Some(0) => return None,
        Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
        None => 0,
    };
    Some(sys::tsdb_query_opts {
        order: (o.order == Order::Desc) as c_int,
        limit,
        flags: if o.approximate { sys::TSDB_QOPT_APPROXIMATE } else { 0 },
        filter: match o.filter {
            None => Default::default(),
            Some(ValueFilter::Float { min, max }) => {
                sys::tsdb_value_filter { kind: sys::TSDB_FILTER_FLOAT, min, max, ..Default::default() }
            }
            Some(ValueFilter::Int { min, max }) => {
                sys::tsdb_value_filter { kind: sys::TSDB_FILTER_INT, imin: min, imax: max, ..Default::default() }
            }
        },
    })
}

/// The C options of a resampling, a limit of 0 as 1 (one time is asked for and dropped).
fn c_resample_opts(o: ResampleOpts) -> sys::tsdb_resample_opts {
    sys::tsdb_resample_opts {
        method: o.method as c_int,
        max_gap_ms: o.max_gap_ms,
        order: (o.order == Order::Desc) as c_int,
        limit: o.limit.map_or(0, |n| usize::try_from(n).unwrap_or(usize::MAX).max(1)),
        flags: if o.approximate { sys::TSDB_QOPT_APPROXIMATE } else { 0 },
    }
}

fn first_last_bucket(b: &sys::tsdb_first_last_bucket) -> FirstLastBucket {
    FirstLastBucket {
        bucket: bucket(&b.b),
        first_ts: b.first_ts,
        last_ts: b.last_ts,
        first: b.first,
        last: b.last,
        ifirst: b.ifirst,
        ilast: b.ilast,
    }
}

fn bucket(b: &sys::tsdb_bucket) -> Bucket {
    Bucket {
        start: b.start,
        count: b.count,
        sum: b.sum,
        min: b.min,
        max: b.max,
        isum: b.isum,
        imin: b.imin,
        imax: b.imax,
    }
}

/// Runs an engine call that returns a malloc'd array, converts its elements and frees it.
fn engine_array<T, U>(f: impl FnOnce(*mut *mut T, *mut usize) -> c_int, conv: impl Fn(&T) -> U) -> Result<Vec<U>> {
    let (mut p, mut n) = (ptr::null_mut(), 0usize);
    let rc = f(&mut p, &mut n);
    let out = if p.is_null() { Vec::new() } else { unsafe { slice(p, n) }.iter().map(conv).collect() };
    unsafe { sys::tsdb_free(p.cast()) };
    check(rc)?;
    Ok(out)
}

fn spread_bucket(b: &sys::tsdb_spread_bucket) -> SpreadBucket {
    SpreadBucket {
        bucket: bucket(&b.b),
        range: b.range,
        var_pop: b.var_pop,
        var_samp: b.var_samp,
        stddev_pop: b.stddev_pop,
        stddev_samp: b.stddev_samp,
    }
}

fn twa_bucket(b: &sys::tsdb_twa_bucket) -> TwaBucket {
    TwaBucket { start: b.start, twa: b.twa, area: b.area, covered_ms: b.covered_ms, count: b.count }
}

/// The C options of a TWA query, or `None` for a limit of 0.
fn c_twa_opts(o: TwaOpts) -> Option<sys::tsdb_twa_opts> {
    let q = c_opts(o.query_opts())?;
    Some(sys::tsdb_twa_opts {
        method: match o.method {
            TwaMethod::Step => sys::TSDB_TWA_STEP,
            TwaMethod::Linear => sys::TSDB_TWA_LINEAR,
        },
        max_gap_ms: o.max_gap_ms,
        order: q.order,
        limit: q.limit,
        no_stats: 0,
        flags: if o.approximate { sys::TSDB_QOPT_APPROXIMATE } else { 0 },
    })
}

/// A [`Group`] as the engine takes it; `g.timezone` points into `_zone`, which lives as long.
struct CGroup {
    _zone: Option<CString>,
    g: Option<sys::tsdb_group>,
    /// In a time zone other than UTC: the `_local` functions of tsdb_calendar.h.
    local: bool,
}

impl CGroup {
    fn new(group: Option<&Group>) -> Result<CGroup> {
        let zone = match group.and_then(|g| g.timezone.as_deref()) {
            Some(z) => {
                Some(CString::new(z).map_err(|_| Error::InvalidArgument("time zone contains a NUL byte".into()))?)
            }
            None => None,
        };
        let g = group.map(|g| sys::tsdb_group {
            unit: g.unit as u8 as c_int,
            count: g.count,
            timezone: zone.as_ref().map_or(ptr::null(), |z| z.as_ptr()),
        });
        let local = zone.as_ref().is_some_and(|z| z.as_bytes() != b"UTC");
        if let Some(z) = zone.as_ref().filter(|_| local) {
            // the _local functions read the zone only when there are rows; over TCP an unknown
            // zone is an error whatever the series holds and whatever the limit
            check_zone(z)?;
        }
        Ok(CGroup { _zone: zone, g, local })
    }

    fn ptr(&self) -> *const sys::tsdb_group {
        self.g.as_ref().map_or(ptr::null(), |g| g as *const sys::tsdb_group)
    }
}

/// Bucket bounds as the TCP client checks them.
fn check_bounds(bounds: &[i64]) -> Result<()> {
    if bounds.is_empty() {
        return Err(Error::InvalidArgument("0 bucket bounds".into()));
    }
    if let Some(i) = bounds.windows(2).position(|w| w[0] >= w[1]) {
        return Err(Error::InvalidArgument(format!("bucket bounds do not increase at index {}", i + 1)));
    }
    Ok(())
}

/// Runs an engine call that returns malloc'd buckets, copies them and frees the array.
fn buckets(f: impl FnOnce(*mut *mut sys::tsdb_bucket, *mut usize) -> c_int) -> Result<Vec<Bucket>> {
    let (mut p, mut n) = (ptr::null_mut(), 0usize);
    let rc = f(&mut p, &mut n);
    let out = if p.is_null() { Vec::new() } else { unsafe { slice(p, n) }.iter().map(bucket).collect() };
    unsafe { sys::tsdb_free(p.cast()) };
    check(rc)?;
    Ok(out)
}

/// [`Status::Invalid`] for a time zone the calendar code does not know.
fn check_zone(zone: &CStr) -> Result<()> {
    let (mut p, mut n) = (ptr::null_mut(), 0usize);
    let rc = unsafe { sys::tsdb_calendar_bounds(zone.as_ptr(), sys::TSDB_DAY, 1, 0, 1, &mut p, &mut n) };
    unsafe { sys::tsdb_free(p.cast()) };
    check(rc)
}

/// The state of one query callback: the Rust closure, and what happened to it.
struct Call<F> {
    f: F,
    panic: Option<Box<dyn Any + Send>>,
    broke: bool,
}

impl<F> Call<F> {
    fn new(f: F) -> Self {
        Call { f, panic: None, broke: false }
    }

    /// Runs the closure; a panic is kept for later and stops the query, like a break.
    fn run(&mut self, body: impl FnOnce(&mut F) -> ControlFlow<()>) -> c_int {
        match catch_unwind(AssertUnwindSafe(|| body(&mut self.f))) {
            Ok(ControlFlow::Continue(())) => 0,
            Ok(ControlFlow::Break(())) => {
                self.broke = true;
                1
            }
            Err(p) => {
                self.panic = Some(p);
                1
            }
        }
    }

    /// The query's result, back in Rust: the closure's panic resumes here.
    fn finish(self, rc: c_int) -> Result<()> {
        if let Some(p) = self.panic {
            resume_unwind(p);
        }
        if rc == sys::TSDB_ERR_STOPPED && self.broke {
            return Ok(());
        }
        check(rc)
    }
}

unsafe extern "C" fn raw_fn<F>(ctx: *mut c_void, ts: *const i64, values: *const f32, n: usize) -> c_int
where
    F: FnMut(&[i64], &[Value]) -> ControlFlow<()>,
{
    let call = unsafe { &mut *ctx.cast::<Call<F>>() };
    let (ts, values) = unsafe { (slice(ts, n), slice(values, n)) };
    call.run(|f| f(ts, values))
}

unsafe extern "C" fn values_fn<F>(ctx: *mut c_void, ts: *const i64, values: *const sys::tsdb_values, n: usize) -> c_int
where
    F: FnMut(&[i64], ChunkRef<'_>) -> ControlFlow<()>,
{
    let call = unsafe { &mut *ctx.cast::<Call<F>>() };
    let ts = unsafe { slice(ts, n) };
    let Some(chunk) = (unsafe { ChunkRef::from_c(&*values, n) }) else {
        call.panic = Some(Box::new(format!("value type {} from the engine", unsafe { (*values).type_ })));
        return 1;
    };
    call.run(|f| f(ts, chunk))
}

unsafe extern "C" fn part_fn(ctx: *mut c_void, info: *const sys::tsdb_part_info) {
    let (out, i) = unsafe { (&mut *ctx.cast::<Vec<PartInfo>>(), &*info) };
    let name =
        if i.name.is_null() { String::new() } else { unsafe { CStr::from_ptr(i.name) }.to_string_lossy().into_owned() };
    out.push(PartInfo {
        name,
        partition: i.partition,
        min_ts: i.min_ts,
        max_ts: i.max_ts,
        rows: i.rows,
        bytes: i.bytes,
        granules: i.granules,
        level: i.level,
        created_s: i.created_s,
        written_s: i.written_s,
        cls: i.cls,
        start_ms: i.start_ms,
        end_ms: i.end_ms,
    });
}

impl Db {
    /// Opens (or creates) the database in directory `path`.
    ///
    /// # Errors
    ///
    /// [`Status::Locked`] if another process or `Db` has it open for writing,
    /// [`Status::Io`] or [`Status::Corrupt`] if it cannot be read; [`Error::Protocol`] if the engine
    /// linked in has another ABI version than this crate was written for (`tsdb_abi_version`).
    pub fn open(path: impl AsRef<Path>, opts: &Options) -> Result<Db> {
        use std::os::unix::ffi::OsStrExt;
        check_abi(unsafe { sys::tsdb_abi_version() })?;
        let path = path.as_ref().to_path_buf();
        let c = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| Error::InvalidArgument("path contains a NUL byte".into()))?;
        let mut db = ptr::null_mut();
        check(unsafe { sys::tsdb_open(c.as_ptr(), &opts.to_c(), &mut db) })?;
        let db = NonNull::new(db).ok_or(Error::Server(Status::Io))?;
        Ok(Db { db, path, last: Mutex::default() })
    }

    /// Closes the database: commits, flushes the memtable and waits for the background work.
    ///
    /// Dropping a `Db` does the same but cannot report an error.
    pub fn close(self) -> Result<()> {
        let db = std::mem::ManuallyDrop::new(self);
        let rc = unsafe { sys::tsdb_close(db.db.as_ptr()) };
        // the path is the only other field; ManuallyDrop would leak it
        drop(unsafe { ptr::read(&db.path) });
        check(rc)
    }

    /// The directory it was opened with.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The C handle, for calls into `tsdb-sys` that this API lacks. It stays valid while the
    /// `Db` lives; do not close it.
    pub fn as_ptr(&self) -> *mut sys::tsdb {
        self.db.as_ptr()
    }

    fn p(&self) -> *mut sys::tsdb {
        self.db.as_ptr()
    }

    /// Name of the SIMD kernels the engine picked for this CPU ("avx512", "avx2" or "scalar"),
    /// followed by the CPU level of the codecs in a portable build.
    pub fn simd_level() -> &'static str {
        unsafe { CStr::from_ptr(sys::tsdb_simd_level()) }.to_str().unwrap_or("?")
    }

    // ------------------------------------------------------------- series

    /// The id of float32 series `name`, created if it does not exist.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty name or one with a NUL byte.
    pub fn series(&self, name: &str) -> Result<SeriesId> {
        let name = c_string("series name", name)?;
        let mut id = 0;
        check(unsafe { sys::tsdb_series(self.p(), name.as_ptr(), &mut id) })?;
        Ok(id)
    }

    /// The id of an existing series; [`Status::NotFound`] if there is none.
    pub fn series_lookup(&self, name: &str) -> Result<SeriesId> {
        let name = c_string("series name", name)?;
        let mut id = 0;
        check(unsafe { sys::tsdb_series_lookup(self.p(), name.as_ptr(), &mut id) })?;
        Ok(id)
    }

    /// Like [`series`](Db::series), creating the series in volume `path` (a directory).
    pub fn series_at(&self, name: &str, path: &str) -> Result<SeriesId> {
        self.series_create(name, ValueType::Float32, Some(path))
    }

    /// The id of series `name` of type `ty`, created (in volume `path`, or the database
    /// directory) if it does not exist. By default (`flags = 0`) duplicate same-millisecond
    /// timestamps are preserved in insertion order. An existing series keeps its type and flags:
    /// asking for another is [`Status::Invalid`].
    pub fn series_create(&self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, 0)
    }

    /// The id of series `name` of type `ty` with `flags` (`0` or [`tsdb_client::SERIES_UNIQUE_TS`]),
    /// created (in volume `path`, or the database directory) if it does not exist.
    pub fn series_create_ex(&self, name: &str, ty: ValueType, path: Option<&str>, flags: u32) -> Result<SeriesId> {
        let name = c_string("series name", name)?;
        let path = path.map(|p| c_string("volume path", p)).transpose()?;
        let mut id = 0;
        check(unsafe {
            sys::tsdb_series_create_ex(
                self.p(),
                name.as_ptr(),
                ty.code() as c_int,
                path.as_ref().map_or(ptr::null(), |p| p.as_ptr()),
                flags,
                &mut id,
            )
        })?;
        Ok(id)
    }

    /// Convenience wrapper for [`series_create_ex`](Db::series_create_ex) with [`tsdb_client::SERIES_UNIQUE_TS`].
    pub fn series_create_unique(&self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, tsdb_client::SERIES_UNIQUE_TS)
    }

    fn lossy_to_sys(l: &LossyConfig) -> sys::tsdb_lossy {
        sys::tsdb_lossy {
            mode: l.mode as sys::tsdb_lossy_mode,
            exp: l.exp,
            band: l.band,
            from_ts: l.from_ts,
            max_gap_ms: l.max_gap_ms,
        }
    }

    fn lossy_from_sys(l: &sys::tsdb_lossy) -> LossyConfig {
        let mode = match l.mode {
            sys::TSDB_LOSSY_STEP10 => LossyMode::Step10,
            sys::TSDB_LOSSY_STEP2 => LossyMode::Step2,
            sys::TSDB_LOSSY_MANTISSA => LossyMode::Mantissa,
            sys::TSDB_LOSSY_BOUND => LossyMode::Bound,
            sys::TSDB_LOSSY_DEADBAND => LossyMode::Deadband,
            sys::TSDB_LOSSY_SWINGDOOR => LossyMode::SwingDoor,
            _ => LossyMode::None,
        };
        LossyConfig { mode, exp: l.exp, band: l.band, from_ts: l.from_ts, max_gap_ms: l.max_gap_ms }
    }

    /// Creates a series with opt-in error-bounded lossy compression (`tsdb_series_create_lossy`).
    /// Standard series creation methods remain 100% lossless (`LossyMode::None`).
    pub fn create_lossy_series(
        &self,
        name: &str,
        ty: ValueType,
        path: Option<&str>,
        flags: u32,
        lossy: &LossyConfig,
    ) -> Result<SeriesId> {
        let name = c_string("series name", name)?;
        let path = path.map(|p| c_string("volume path", p)).transpose()?;
        let cl = Self::lossy_to_sys(lossy);
        let mut id = 0;
        check(unsafe {
            sys::tsdb_series_create_lossy(
                self.p(),
                name.as_ptr(),
                ty.code() as c_int,
                path.as_ref().map_or(ptr::null(), |p| p.as_ptr()),
                flags,
                &cl,
                &mut id,
            )
        })?;
        Ok(id)
    }

    /// Creates a series atomically with a full timestamp-ordered lossy history (`tsdb_series_create_lossy_history`).
    pub fn create_lossy_series_history(
        &self,
        name: &str,
        ty: ValueType,
        path: Option<&str>,
        flags: u32,
        hist: &[LossyConfig],
    ) -> Result<SeriesId> {
        if hist.is_empty() || hist.len() > LOSSY_HISTORY_MAX {
            return Err(Error::Server(Status::Invalid));
        }
        let name = c_string("series name", name)?;
        let path = path.map(|p| c_string("volume path", p)).transpose()?;
        let ch: Vec<sys::tsdb_lossy> = hist.iter().map(Self::lossy_to_sys).collect();
        let mut id = 0;
        check(unsafe {
            sys::tsdb_series_create_lossy_history(
                self.p(),
                name.as_ptr(),
                ty.code() as c_int,
                path.as_ref().map_or(ptr::null(), |p| p.as_ptr()),
                flags,
                ch.as_ptr(),
                ch.len(),
                &mut id,
            )
        })?;
        Ok(id)
    }

    /// Changes an existing float series' lossy setting (`tsdb_series_set_lossy`), returning durable `effective_from_ts`.
    pub fn set_lossy(&self, series: SeriesId, lossy: &LossyConfig) -> Result<i64> {
        let cl = Self::lossy_to_sys(lossy);
        let mut eff = 0i64;
        check(unsafe { sys::tsdb_series_set_lossy(self.p(), series, &cl, &mut eff) })?;
        Ok(eff)
    }

    /// Changes the lossy setting of `series` in list order (`tsdb_series_set_lossy_multi`), returning effective timestamps.
    pub fn set_lossy_multi(&self, series: &[SeriesId], lossy: &LossyConfig) -> Result<Vec<i64>> {
        if series.is_empty() {
            return Ok(Vec::new());
        }
        let cl = Self::lossy_to_sys(lossy);
        let mut out = vec![0i64; series.len()];
        let mut done = 0usize;
        if series.len() <= LOSSY_MULTI_MAX {
            check(unsafe {
                sys::tsdb_series_set_lossy_multi(
                    self.p(),
                    series.as_ptr(),
                    series.len(),
                    &cl,
                    out.as_mut_ptr(),
                    &mut done,
                )
            })?;
            return Ok(out);
        }
        let mut sorted = series.to_vec();
        sorted.sort_unstable();
        if sorted.windows(2).any(|w| w[0] == w[1]) {
            return Err(Error::Server(Status::Invalid));
        }
        let mut total_done = 0usize;
        for (off, chunk) in series.chunks(LOSSY_MULTI_MAX).enumerate() {
            let start = off * LOSSY_MULTI_MAX;
            let mut cdone = 0usize;
            let rc = unsafe {
                sys::tsdb_series_set_lossy_multi(
                    self.p(),
                    chunk.as_ptr(),
                    chunk.len(),
                    &cl,
                    out[start..].as_mut_ptr(),
                    &mut cdone,
                )
            };
            total_done += cdone;
            if rc != 0 {
                if total_done > 0 && rc != sys::TSDB_ERR_IO {
                    return Err(Error::Server(Status::Partial));
                }
                return check(rc).map(|()| out);
            }
        }
        Ok(out)
    }

    /// Active (newest) lossy setting of `series` (`tsdb_series_lossy`).
    pub fn series_lossy(&self, series: SeriesId) -> Result<LossyConfig> {
        let mut out = sys::tsdb_lossy::default();
        check(unsafe { sys::tsdb_series_lossy(self.p(), series, &mut out) })?;
        Ok(Self::lossy_from_sys(&out))
    }

    /// Full timestamp-ordered lossy setting history of `series` (`tsdb_series_lossy_history`).
    pub fn series_lossy_history(&self, series: SeriesId) -> Result<Vec<LossyConfig>> {
        let mut buf = [sys::tsdb_lossy::default(); LOSSY_HISTORY_MAX];
        let mut cnt = 0usize;
        check(unsafe { sys::tsdb_series_lossy_history(self.p(), series, buf.as_mut_ptr(), buf.len(), &mut cnt) })?;
        let n = cnt.min(buf.len());
        Ok(buf[..n].iter().map(Self::lossy_from_sys).collect())
    }

    /// Conservative upper error bound for `series` over `range` (`tsdb_series_lossy_bound`).
    pub fn series_lossy_bound(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<LossyBound> {
        let (start, end) = bounds(&range);
        let mut ma = 0.0f64;
        let mut mr = 0.0f64;
        let mut fl = 0u32;
        check(unsafe { sys::tsdb_series_lossy_bound(self.p(), series, start, end, &mut ma, &mut mr, &mut fl) })?;
        Ok(LossyBound { max_abs_error: ma, max_rel_error: mr, flags: fl })
    }

    /// Adds a rule-based lossy default (`tsdb_lossy_rule_add`).
    /// Pass `volume = tsdb_client::LOSSY_RULE_ALL_VOLUMES` for all volumes (`0` targets the root volume).
    pub fn lossy_rule_add(
        &self,
        volume: u32,
        selector: &LossySelector,
        cfg: &LossyConfig,
        flags: u32,
    ) -> Result<u64> {
        let pat = selector.pattern();
        if pat.len() >= LOSSY_RULE_PAT_MAX {
            return Err(Error::Server(Status::Invalid));
        }
        let cpat = CString::new(pat).map_err(|_| Error::Server(Status::Invalid))?;
        let raw_cfg = Self::lossy_to_sys(cfg);
        let mut rid = 0u64;
        check(unsafe {
            sys::tsdb_lossy_rule_add(
                self.p(),
                volume,
                selector.kind(),
                if pat.is_empty() { ptr::null() } else { cpat.as_ptr() },
                &raw_cfg,
                flags,
                &mut rid,
            )
        })?;
        Ok(rid)
    }

    /// Drops an active lossy rule by id on `volume` (`tsdb_lossy_rule_drop`).
    pub fn lossy_rule_drop(&self, volume: u32, rule_id: u64) -> Result<()> {
        check(unsafe { sys::tsdb_lossy_rule_drop(self.p(), volume, rule_id) })
    }

    /// Lists active lossy rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`) (`tsdb_lossy_rule_list`).
    pub fn lossy_rule_list(&self, volume: u32) -> Result<Vec<LossyRule>> {
        let mut cnt = 0usize;
        check(unsafe { sys::tsdb_lossy_rule_list(self.p(), volume, ptr::null_mut(), 0, &mut cnt) })?;
        if cnt == 0 {
            return Ok(Vec::new());
        }
        let mut buf = vec![sys::tsdb_lossy_rule::default(); cnt];
        let mut got = cnt;
        check(unsafe { sys::tsdb_lossy_rule_list(self.p(), volume, buf.as_mut_ptr(), buf.len(), &mut got) })?;
        let n = got.min(buf.len());
        let mut out = Vec::with_capacity(n);
        for r in &buf[..n] {
            let pat = unsafe { CStr::from_ptr(r.pattern.as_ptr()) }.to_string_lossy().into_owned();
            let selector = LossySelector::from_parts(r.sel_kind, pat).ok_or(Error::Server(Status::Corrupt))?;
            out.push(LossyRule {
                id: r.id,
                volume: r.volume,
                flags: r.flags,
                selector,
                first_id: r.first_id,
                config: Self::lossy_from_sys(&r.cfg),
            });
        }
        Ok(out)
    }

    // --------------------------------------------------------- age summaries

    /// Sets or disables (`summarize_after_ms == 0 && interval_ms == 0`) the age-based summary policy
    /// of `series` (`tsdb_series_set_summary`).
    pub fn series_set_summary(&self, series: SeriesId, policy: &SummaryPolicy) -> Result<()> {
        let raw = sys::tsdb_summary_policy {
            summarize_after_ms: policy.summarize_after_ms,
            interval_ms: policy.interval_ms,
        };
        check(unsafe { sys::tsdb_series_set_summary(self.p(), series, &raw) })
    }

    /// Reads the active age-based summary policy of `series` (`tsdb_series_summary`).
    pub fn series_summary(&self, series: SeriesId) -> Result<SummaryPolicy> {
        let mut raw = sys::tsdb_summary_policy::default();
        check(unsafe { sys::tsdb_series_summary(self.p(), series, &mut raw) })?;
        Ok(SummaryPolicy { summarize_after_ms: raw.summarize_after_ms, interval_ms: raw.interval_ms })
    }

    /// Adds a rule-based age summary policy (`tsdb_summary_rule_add`).
    /// Pass `volume = tsdb_client::LOSSY_RULE_ALL_VOLUMES` for all volumes (`0` targets the root volume).
    pub fn summary_rule_add(
        &self,
        volume: u32,
        selector: &LossySelector,
        policy: &SummaryPolicy,
        flags: u32,
    ) -> Result<u64> {
        let pat = selector.pattern();
        if pat.len() >= LOSSY_RULE_PAT_MAX {
            return Err(Error::Server(Status::Invalid));
        }
        let cpat = CString::new(pat).map_err(|_| Error::Server(Status::Invalid))?;
        let raw = sys::tsdb_summary_policy {
            summarize_after_ms: policy.summarize_after_ms,
            interval_ms: policy.interval_ms,
        };
        let mut rid = 0u64;
        check(unsafe {
            sys::tsdb_summary_rule_add(
                self.p(),
                volume,
                selector.kind(),
                if pat.is_empty() { ptr::null() } else { cpat.as_ptr() },
                &raw,
                flags,
                &mut rid,
            )
        })?;
        Ok(rid)
    }

    /// Drops an active summary rule by id on `volume` (`tsdb_summary_rule_drop`).
    pub fn summary_rule_drop(&self, volume: u32, rule_id: u64) -> Result<()> {
        check(unsafe { sys::tsdb_summary_rule_drop(self.p(), volume, rule_id) })
    }

    /// Lists active summary rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`) (`tsdb_summary_rule_list`).
    pub fn summary_rule_list(&self, volume: u32) -> Result<Vec<SummaryRule>> {
        let mut cnt = 0usize;
        check(unsafe { sys::tsdb_summary_rule_list(self.p(), volume, ptr::null_mut(), 0, &mut cnt) })?;
        if cnt == 0 {
            return Ok(Vec::new());
        }
        let mut buf = vec![sys::tsdb_summary_rule::default(); cnt];
        let mut got = cnt;
        check(unsafe { sys::tsdb_summary_rule_list(self.p(), volume, buf.as_mut_ptr(), buf.len(), &mut got) })?;
        let n = got.min(buf.len());
        let mut out = Vec::with_capacity(n);
        for r in &buf[..n] {
            let pat = unsafe { CStr::from_ptr(r.pattern.as_ptr()) }.to_string_lossy().into_owned();
            let selector = LossySelector::from_parts(r.sel_kind, pat).ok_or(Error::Server(Status::Corrupt))?;
            out.push(SummaryRule {
                id: r.id,
                volume: r.volume,
                flags: r.flags,
                selector,
                first_id: r.first_id,
                policy: SummaryPolicy {
                    summarize_after_ms: r.policy.summarize_after_ms,
                    interval_ms: r.policy.interval_ms,
                },
            });
        }
        Ok(out)
    }

    /// Inserts typed values into one series with explicit write flags (`0` or [`TSDB_WRITE_EXACT`]).
    pub fn insert_series_values_ex<'a>(
        &self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let col = values.into();
        let c = c_values(&col, ts)?;
        check(unsafe { sys::tsdb_insert_series_values_ex(self.p(), series, ts.as_ptr(), &c, ts.len(), write_flags) })
    }

    /// Inserts typed values into many series with explicit write flags (`0` or [`TSDB_WRITE_EXACT`]).
    pub fn insert_values_ex<'a>(
        &self,
        series: &[SeriesId],
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        if series.len() != ts.len() {
            return Err(Error::InvalidArgument(format!("{} series ids for {} timestamps", series.len(), ts.len())));
        }
        let col = values.into();
        let c = c_values(&col, ts)?;
        check(unsafe { sys::tsdb_insert_values_ex(self.p(), series.as_ptr(), ts.as_ptr(), &c, ts.len(), write_flags) })
    }

    /// Replaces `[start, end)` with explicit write flags (`0` or [`TSDB_WRITE_EXACT`]).
    pub fn replace_range_ex<'a>(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let (start, end) = bounds(&range);
        let col = values.into();
        let c = c_values(&col, ts)?;
        check(unsafe {
            sys::tsdb_replace_range_ex(self.p(), series, start, end, ts.as_ptr(), &c, ts.len(), write_flags)
        })
    }

    /// The value type of series `id`; [`Status::NotFound`] if there is none.
    pub fn series_type(&self, id: SeriesId) -> Result<ValueType> {
        let mut ty = 0;
        check(unsafe { sys::tsdb_series_type(self.p(), id, &mut ty) })?;
        u8::try_from(ty).ok().and_then(ValueType::from_code).ok_or(Error::Server(Status::Corrupt))
    }

    /// The immutable series flags (`TSDB_SERIES_*`) of series `id`; [`Status::NotFound`] if there is none.
    pub fn series_flags(&self, id: SeriesId) -> Result<u32> {
        let mut flags = 0;
        check(unsafe { sys::tsdb_series_flags(self.p(), id, &mut flags) })?;
        Ok(flags)
    }

    /// Creates or opens a fast persistent counter series ([`ValueType::Counter`]).
    pub fn counter_create(&self, name: &str, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ValueType::Counter, path, 0)
    }

    /// Adds `delta` to counter `series` at timestamp `ts` (ms since the epoch).
    pub fn counter_add(&self, series: SeriesId, ts: i64, delta: i64) -> Result<()> {
        check(unsafe { sys::tsdb_counter_add(self.p(), series, ts, delta) })
    }

    /// Increments counter `series` by `+1` at timestamp `ts` (ms since the epoch).
    pub fn counter_increment(&self, series: SeriesId, ts: i64) -> Result<()> {
        self.counter_add(series, ts, 1)
    }

    /// Adds a batch of `deltas` to counter `series` at timestamps `ts`.
    pub fn counter_add_batch(&self, series: SeriesId, ts: &[i64], deltas: &[i64]) -> Result<()> {
        if ts.len() != deltas.len() {
            return Err(Error::InvalidArgument(format!(
                "column lengths differ: {} timestamps, {} deltas",
                ts.len(),
                deltas.len()
            )));
        }
        check(unsafe { sys::tsdb_counter_add_batch(self.p(), series, ts.as_ptr(), deltas.as_ptr(), ts.len()) })
    }

    /// Returns the clamped `i64` range total of counter `series` over `range`, or `0` if empty.
    pub fn counter_total(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<i64> {
        let (start, end) = bounds(&range);
        let mut total = 0i64;
        check(unsafe { sys::tsdb_counter_total(self.p(), series, start, end, &mut total) })?;
        Ok(total)
    }

    /// The partition class of the newest rows of series `id`, 0 to 3 (see [`PartInfo::cls`]).
    pub fn series_class(&self, id: SeriesId) -> Result<i32> {
        let mut c = 0;
        check(unsafe { sys::tsdb_series_class(self.p(), id, &mut c) })?;
        Ok(c)
    }

    /// The name of series `id`; [`Status::NotFound`] if there is none.
    pub fn series_name(&self, id: SeriesId) -> Result<String> {
        c_str(unsafe { sys::tsdb_series_name(self.p(), id) })
    }

    /// The volume (directory) series `id` is stored in; [`Status::NotFound`] if there is none.
    pub fn series_path(&self, id: SeriesId) -> Result<String> {
        c_str(unsafe { sys::tsdb_series_path(self.p(), id) })
    }

    /// Number of series. Ids are not dense: list them with [`series_ids`](Db::series_ids), not
    /// `0..series_count()`.
    pub fn series_count(&self) -> u64 {
        unsafe { sys::tsdb_series_count(self.p()) }
    }

    /// The ids of every series: those of one volume in creation order, the volumes one after another
    /// (`tsdb_series_foreach`).
    pub fn series_ids(&self) -> Result<Vec<SeriesId>> {
        unsafe extern "C" fn push(ctx: *mut c_void, id: sys::tsdb_sid) -> c_int {
            unsafe { (*ctx.cast::<Vec<SeriesId>>()).push(id) };
            0
        }
        let mut ids: Vec<SeriesId> = Vec::with_capacity(self.series_count().try_into().unwrap_or(0));
        check(unsafe { sys::tsdb_series_foreach(self.p(), Some(push), (&raw mut ids).cast()) })?;
        Ok(ids)
    }

    /// The directories of the volumes: the database directory first.
    pub fn volumes(&self) -> Vec<String> {
        let n = unsafe { sys::tsdb_volume_count(self.p()) };
        (0..n).filter_map(|i| c_str(unsafe { sys::tsdb_volume_path(self.p(), i) }).ok()).collect()
    }

    /// The code of state `name` for state series `series`, created if needed.
    pub fn state(&self, series: SeriesId, name: &str) -> Result<u32> {
        let name = c_string("state name", name)?;
        let mut code = 0;
        check(unsafe { sys::tsdb_state(self.p(), series, name.as_ptr(), &mut code) })?;
        Ok(code)
    }

    /// The code of an existing state; [`Status::NotFound`] if there is none.
    pub fn state_lookup(&self, series: SeriesId, name: &str) -> Result<u32> {
        let name = c_string("state name", name)?;
        let mut code = 0;
        check(unsafe { sys::tsdb_state_lookup(self.p(), series, name.as_ptr(), &mut code) })?;
        Ok(code)
    }

    /// The name of state `code`; [`Status::NotFound`] for an unknown code.
    pub fn state_name(&self, series: SeriesId, code: u32) -> Result<String> {
        c_str(unsafe { sys::tsdb_state_name(self.p(), series, code) })
    }

    // ------------------------------------------------------------- writing

    /// Inserts rows into float32 series `series`. Returns once they are durable (per
    /// [`Options::fsync`] and [`Options::wal_sync_ms`]) and visible; all or nothing.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the slices differ in length; [`Status::Invalid`] if the
    /// series is not float32.
    pub fn insert_series(&self, series: SeriesId, ts: &[i64], values: &[Value]) -> Result<()> {
        check_lengths(None, ts, values.len())?;
        check(unsafe { sys::tsdb_insert_series(self.p(), series, ts.as_ptr(), values.as_ptr(), ts.len()) })
    }

    /// Inserts rows of several float32 series: row i goes to `series[i]`.
    pub fn insert(&self, series: &[SeriesId], ts: &[i64], values: &[Value]) -> Result<()> {
        check_lengths(Some(series), ts, values.len())?;
        check(unsafe { sys::tsdb_insert(self.p(), series.as_ptr(), ts.as_ptr(), values.as_ptr(), ts.len()) })
    }

    /// Inserts typed values, with nulls, into `series`: a slice of the series' native type
    /// (`&[f64]`, `&[i64]`, ...), a [`Column`] or a [`ColumnRef`]. Nothing is copied.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the lengths differ; [`Status::Invalid`] if the series has
    /// another type.
    pub fn insert_series_values<'a>(
        &self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let col = values.into();
        let c = c_values(&col, ts)?;
        check(unsafe { sys::tsdb_insert_series_values(self.p(), series, ts.as_ptr(), &c, ts.len()) })
    }

    /// Inserts typed values into several series of the column's type: row i goes to `series[i]`.
    pub fn insert_values<'a>(&self, series: &[SeriesId], ts: &[i64], values: impl Into<ColumnRef<'a>>) -> Result<()> {
        let col = values.into();
        check_lengths(Some(series), ts, col.len())?;
        let c = c_values(&col, ts)?;
        check(unsafe { sys::tsdb_insert_values(self.p(), series.as_ptr(), ts.as_ptr(), &c, ts.len()) })
    }

    /// One float32 point through the WAL and memtable: visible at once, durable per
    /// [`Options::wal_sync_ms`].
    pub fn append(&self, series: SeriesId, ts: i64, value: Value) -> Result<()> {
        check(unsafe { sys::tsdb_append(self.p(), series, ts, value) })
    }

    // ------------------------------------------------------------- reading

    /// The rows of float32 `series` in `range`, in `opts` order (nulls read as NaN).
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] if the series is not float32 (use [`query_rows`](Db::query_rows)).
    pub fn query_points(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Points> {
        let mut p = Points::default();
        self.query_raw(series, range, opts, |ts, v| {
            p.ts.extend_from_slice(ts);
            p.values.extend_from_slice(v);
            ControlFlow::Continue(())
        })?;
        Ok(p)
    }

    /// Streams the rows of float32 `series` in `range` to `f`, a chunk at a time, straight from
    /// the engine's buffers. Return [`ControlFlow::Break`] to stop early. A panic in `f` stops
    /// the query and continues once the engine has returned.
    pub fn query_raw<F>(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts, f: F) -> Result<()>
    where
        F: FnMut(&[i64], &[Value]) -> ControlFlow<()>,
    {
        let (start, end) = bounds(&range);
        let Some(o) = c_opts(opts) else { return Ok(()) };
        let mut call = Call::new(f);
        let rc = unsafe {
            sys::tsdb_query_raw_ex(self.p(), series, start, end, &o, Some(raw_fn::<F>), (&raw mut call).cast())
        };
        self.record();
        call.finish(rc)
    }

    /// The rows of `series` (any type, with nulls) in `range`.
    pub fn query_rows(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Rows> {
        let mut rows: Option<Rows> = None;
        self.query_chunks(series, range, opts, |ts, chunk| {
            let r = rows.get_or_insert_with(|| Rows { ts: Vec::new(), values: Column::empty(chunk.value_type()) });
            r.ts.extend_from_slice(ts);
            chunk.append_to(&mut r.values);
            ControlFlow::Continue(())
        })?;
        match rows {
            Some(r) => Ok(r),
            // an unknown series has no rows, typed float32 as tsdbd answers it
            // an id no volume can have is INVALID, as tsdbd answers it (a limit of 0 asks the engine nothing)
            None if malformed(series) => Err(Error::Server(Status::Invalid)),
            None => match self.series_type(series) {
                Err(e) if e.status() == Some(Status::NotFound) => {
                    Ok(Rows { ts: Vec::new(), values: Column::empty(ValueType::Float32) })
                }
                t => Ok(Rows { ts: Vec::new(), values: Column::empty(t?) }),
            },
        }
    }

    /// Streams the rows of `series` (any type) to `f` as a [`Column`] per chunk, like
    /// [`Client::query_values`](tsdb_client::Client::query_values); the column is reused between
    /// chunks and has a validity bitmap only if the chunk has nulls. [`query_chunks`](Db::query_chunks)
    /// avoids the copy into the column.
    pub fn query_values<F>(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        opts: QueryOpts,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[i64], &Column) -> ControlFlow<()>,
    {
        let mut col = Column::empty(ValueType::Float32);
        self.query_chunks(series, range, opts, |ts, chunk| {
            if chunk.is_empty() {
                return ControlFlow::Continue(());
            }
            if col.value_type() == chunk.value_type() {
                col.clear();
            } else {
                col = Column::empty(chunk.value_type());
            }
            chunk.append_to(&mut col);
            f(ts, &col)
        })
    }

    /// Streams the rows of `series` (any type, with nulls) to `f` as they lie in the engine's
    /// buffers: no copy. The fastest way to read; the borrowed chunk cannot outlive the call.
    pub fn query_chunks<F>(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts, f: F) -> Result<()>
    where
        F: FnMut(&[i64], ChunkRef<'_>) -> ControlFlow<()>,
    {
        let (start, end) = bounds(&range);
        let Some(o) = c_opts(opts) else { return Ok(()) };
        let mut call = Call::new(f);
        let rc = unsafe {
            sys::tsdb_query_values(self.p(), series, start, end, &o, Some(values_fn::<F>), (&raw mut call).cast())
        };
        self.record();
        call.finish(rc)
    }

    /// Aggregates `series` over `range` into buckets of `interval_ms`, aligned to the epoch;
    /// 0 gives one bucket. Only non-empty buckets, oldest first.
    pub fn query_agg(&self, series: SeriesId, range: impl RangeBounds<i64>, interval_ms: i64) -> Result<Vec<Bucket>> {
        let (start, end) = bounds(&range);
        let r = buckets(|out, n| unsafe { sys::tsdb_query_agg(self.p(), series, start, end, interval_ms, out, n) });
        self.record();
        r
    }

    /// Aggregates `series` over `range` in calendar buckets: `group` units, in its time zone
    /// (UTC when none; local zones are turned into bucket bounds in-process from the system's
    /// zoneinfo, as the TCP client does), or one bucket for the range when `group` is `None`.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for an unknown time zone, [`Status::TooManyBuckets`] if the range
    /// holds too many buckets.
    pub fn query_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = bounds(&range);
        let cg = CGroup::new(group)?;
        let (gp, local) = (cg.ptr(), cg.local);
        let Some(o) = c_opts(opts) else {
            return Ok(Vec::new());
        };
        let r = buckets(|out, n| unsafe {
            if local {
                sys::tsdb_query_group_local(self.p(), series, start, end, gp, &o, out, n)
            } else {
                sys::tsdb_query_group_ex(self.p(), series, start, end, gp, &o, out, n)
            }
        });
        self.record();
        r
    }

    /// Aggregates `series` over `range` into buckets that begin at `bounds` (UTC ms, strictly
    /// increasing): bucket i covers `[bounds[i], bounds[i + 1])`, the last one everything from
    /// the last bound on.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `bounds` is empty or does not strictly increase.
    pub fn query_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = self::bounds(&range);
        check_bounds(bounds)?;
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = buckets(|out, n| unsafe {
            sys::tsdb_query_bounds(self.p(), series, start, end, bounds.as_ptr(), bounds.len(), &o, out, n)
        });
        self.record();
        r
    }

    /// As [`query_agg`](Db::query_agg), in `opts.order` and at most `opts.limit` buckets.
    pub fn query_agg_ex(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r =
            buckets(|out, n| unsafe { sys::tsdb_query_agg_ex(self.p(), series, start, end, interval_ms, &o, out, n) });
        self.record();
        r
    }

    /// The spread (range, variances, standard deviations) in buckets of `interval_ms`, as
    /// [`Client::query_spread`](tsdb_client::Client::query_spread).
    pub fn query_spread(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe { sys::tsdb_query_spread(self.p(), series, start, end, interval_ms, &o, out, n) },
            spread_bucket,
        );
        self.record();
        r
    }

    /// The spread by calendar periods, as [`query_group`](Db::query_group).
    pub fn query_spread_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = bounds(&range);
        let cg = CGroup::new(group)?;
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                if cg.local {
                    sys::tsdb_query_spread_group_local(self.p(), series, start, end, cg.ptr(), &o, out, n)
                } else {
                    sys::tsdb_query_spread_group(self.p(), series, start, end, cg.ptr(), &o, out, n)
                }
            },
            spread_bucket,
        );
        self.record();
        r
    }

    /// The spread in buckets with the given bounds, as [`query_bounds`](Db::query_bounds).
    pub fn query_spread_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = self::bounds(&range);
        check_bounds(bounds)?;
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                sys::tsdb_query_spread_bounds(self.p(), series, start, end, bounds.as_ptr(), bounds.len(), &o, out, n)
            },
            spread_bucket,
        );
        self.record();
        r
    }

    /// The first and last value in buckets of `interval_ms`, as
    /// [`Client::query_first_last`](tsdb_client::Client::query_first_last).
    pub fn query_first_last(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe { sys::tsdb_query_first_last(self.p(), series, start, end, interval_ms, &o, out, n) },
            first_last_bucket,
        );
        self.record();
        r
    }

    /// The first and last values by calendar periods, as [`query_group`](Db::query_group).
    pub fn query_first_last_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = bounds(&range);
        let cg = CGroup::new(group)?;
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                if cg.local {
                    sys::tsdb_query_first_last_group_local(self.p(), series, start, end, cg.ptr(), &o, out, n)
                } else {
                    sys::tsdb_query_first_last_group(self.p(), series, start, end, cg.ptr(), &o, out, n)
                }
            },
            first_last_bucket,
        );
        self.record();
        r
    }

    /// The first and last values in buckets with the given bounds, as [`query_bounds`](Db::query_bounds).
    pub fn query_first_last_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = self::bounds(&range);
        check_bounds(bounds)?;
        let Some(o) = c_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                sys::tsdb_query_first_last_bounds(
                    self.p(),
                    series,
                    start,
                    end,
                    bounds.as_ptr(),
                    bounds.len(),
                    &o,
                    out,
                    n,
                )
            },
            first_last_bucket,
        );
        self.record();
        r
    }

    /// Time-weighted averages in buckets of `interval_ms` (0: one bucket), as
    /// [`Client::query_twa`](tsdb_client::Client::query_twa).
    pub fn query_twa(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let Some(o) = c_twa_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe { sys::tsdb_query_twa(self.p(), series, start, end, interval_ms, &o, out, n) },
            twa_bucket,
        );
        self.record();
        r
    }

    /// Time-weighted averages by calendar periods (`None`: one bucket), in any time zone.
    pub fn query_twa_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = bounds(&range);
        let cg = CGroup::new(group)?;
        let Some(o) = c_twa_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                if cg.local {
                    sys::tsdb_query_twa_group_local(self.p(), series, start, end, cg.ptr(), &o, out, n)
                } else {
                    sys::tsdb_query_twa_group(self.p(), series, start, end, cg.ptr(), &o, out, n)
                }
            },
            twa_bucket,
        );
        self.record();
        r
    }

    /// Time-weighted averages in buckets with the given bounds.
    pub fn query_twa_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = self::bounds(&range);
        check_bounds(bounds)?;
        let Some(o) = c_twa_opts(opts) else { return Ok(Vec::new()) };
        let r = engine_array(
            |out, n| unsafe {
                sys::tsdb_query_twa_bounds(self.p(), series, start, end, bounds.as_ptr(), bounds.len(), &o, out, n)
            },
            twa_bucket,
        );
        self.record();
        r
    }

    /// LTTB downsampling: at most `threshold` points that keep the shape of the line, newest
    /// first or cut to a limit with `opts`, as [`Client::query_lttb`](tsdb_client::Client::query_lttb).
    pub fn query_lttb(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        threshold: u64,
        opts: QueryOpts,
    ) -> Result<Rows> {
        let (start, end) = bounds(&range);
        // a limit of 0 still asks (for one point, dropped) so that errors match tsdbd's
        let none = opts.limit == Some(0);
        let o = c_opts(if none { QueryOpts { limit: Some(1), ..opts } } else { opts }).expect("a limit above 0");
        let threshold = usize::try_from(threshold).unwrap_or(usize::MAX);
        let mut rows: Option<Rows> = None;
        self.lttb_chunks(series, start, end, threshold, &o, |ts, chunk| {
            let r = rows.get_or_insert_with(|| Rows { ts: Vec::new(), values: Column::empty(chunk.value_type()) });
            if !none {
                r.ts.extend_from_slice(ts);
                chunk.append_to(&mut r.values);
            }
            ControlFlow::Continue(())
        })?;
        match rows {
            Some(r) => Ok(r),
            // an id no volume can have is INVALID, as tsdbd answers it (a limit of 0 asks the engine nothing)
            None if malformed(series) => Err(Error::Server(Status::Invalid)),
            None => match self.series_type(series) {
                Err(e) if e.status() == Some(Status::NotFound) => {
                    Ok(Rows { ts: Vec::new(), values: Column::empty(ValueType::Float32) })
                }
                t => Ok(Rows { ts: Vec::new(), values: Column::empty(t?) }),
            },
        }
    }

    /// The value of `series` at each time of a regular grid, as
    /// [`Client::query_resample`](tsdb_client::Client::query_resample).
    pub fn query_resample(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        step_ms: i64,
        opts: ResampleOpts,
    ) -> Result<Rows> {
        let (start, end) = bounds(&range);
        let o = c_resample_opts(opts);
        let none = opts.limit == Some(0);
        let mut rows: Option<Rows> = None;
        let mut call = Call::new(|ts: &[i64], chunk: ChunkRef<'_>| {
            let r = rows.get_or_insert_with(|| Rows { ts: Vec::new(), values: Column::empty(chunk.value_type()) });
            if !none {
                r.ts.extend_from_slice(ts);
                chunk.append_to(&mut r.values);
            }
            ControlFlow::Continue(())
        });
        let rc = self.resample_call(series, start, end, step_ms, &o, &mut call);
        self.record();
        call.finish(rc)?;
        match rows {
            Some(r) => Ok(r),
            // no time in the range: the type is still the method's
            None if opts.method as c_int >= sys::TSDB_RESAMPLE_LINEAR => {
                Ok(Rows { ts: Vec::new(), values: Column::empty(ValueType::Float64) })
            }
            None => match self.series_type(series) {
                Err(e) if e.status() == Some(Status::NotFound) => {
                    Ok(Rows { ts: Vec::new(), values: Column::empty(ValueType::Float32) })
                }
                t => Ok(Rows { ts: Vec::new(), values: Column::empty(t?) }),
            },
        }
    }

    fn resample_call<F>(
        &self,
        series: SeriesId,
        start: i64,
        end: i64,
        step_ms: i64,
        o: &sys::tsdb_resample_opts,
        call: &mut Call<F>,
    ) -> c_int
    where
        F: FnMut(&[i64], ChunkRef<'_>) -> ControlFlow<()>,
    {
        unsafe {
            sys::tsdb_query_resample(
                self.p(),
                series,
                start,
                end,
                step_ms,
                o,
                Some(values_fn::<F>),
                (call as *mut Call<F>).cast(),
            )
        }
    }

    fn lttb_chunks<F>(
        &self,
        series: SeriesId,
        start: i64,
        end: i64,
        threshold: usize,
        o: &sys::tsdb_query_opts,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(&[i64], ChunkRef<'_>) -> ControlFlow<()>,
    {
        let mut call = Call::new(f);
        let rc = unsafe {
            sys::tsdb_query_lttb_ex(
                self.p(),
                series,
                start,
                end,
                threshold,
                o,
                Some(values_fn::<F>),
                (&raw mut call).cast(),
            )
        };
        self.record();
        call.finish(rc)
    }

    // ------------------------------------------------ deletes and retention

    /// Deletes the rows of a series in `range`, as [`Client::delete_range`](tsdb_client::Client::delete_range).
    pub fn delete_range(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<()> {
        let (start, end) = bounds(&range);
        check(unsafe { sys::tsdb_delete_range(self.p(), series, start, end) })
    }

    /// Replaces the rows of a series in `range` by the given ones, atomically; every `ts` must lie
    /// in the range. As [`Client::replace_range`](tsdb_client::Client::replace_range).
    pub fn replace_range<'a>(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let (start, end) = bounds(&range);
        let col = values.into();
        let c = c_values(&col, ts)?;
        check(unsafe { sys::tsdb_replace_range(self.p(), series, start, end, ts.as_ptr(), &c, ts.len()) })
    }

    /// Sets how long a series keeps its values (0: for ever), durably.
    pub fn set_retention(&self, series: SeriesId, limit_ms: i64) -> Result<()> {
        check(unsafe { sys::tsdb_set_retention(self.p(), series, limit_ms) })
    }

    /// Sets persistent default retention in ms for all existing and future series (0: for ever).
    pub fn set_retention_all(&self, limit_ms: i64) -> Result<()> {
        check(unsafe { sys::tsdb_set_retention_all(self.p(), limit_ms) })
    }

    /// Sets retention in ms for a list of specified series (0: for ever).
    pub fn set_retention_multi(&self, series: &[SeriesId], limit_ms: i64) -> Result<()> {
        check(unsafe { sys::tsdb_set_retention_multi(self.p(), series.as_ptr(), series.len(), limit_ms) })
    }

    /// A series' retention limit in ms (0: none).
    pub fn retention(&self, series: SeriesId) -> Result<i64> {
        let mut v = 0i64;
        check(unsafe { sys::tsdb_get_retention(self.p(), series, &mut v) })?;
        Ok(v)
    }

    /// The persistent default retention limit in ms (0: none).
    pub fn retention_default(&self) -> Result<i64> {
        let mut v = 0i64;
        check(unsafe { sys::tsdb_get_retention_default(self.p(), &mut v) })?;
        Ok(v)
    }

    // ------------------------------------------------------------- maintenance

    /// Makes everything written so far durable, without writing parts.
    pub fn commit(&self) -> Result<()> {
        check(unsafe { sys::tsdb_commit(self.p()) })
    }

    /// Commits, then writes the memtable into parts.
    pub fn flush(&self) -> Result<()> {
        check(unsafe { sys::tsdb_flush(self.p()) })
    }

    /// Merges every partition down to one part.
    pub fn optimize(&self) -> Result<()> {
        check(unsafe { sys::tsdb_optimize(self.p()) })
    }

    /// Drops whole partitions that end at or before `ts`.
    pub fn drop_before(&self, ts: i64) -> Result<()> {
        check(unsafe { sys::tsdb_drop_before(self.p(), ts) })
    }

    /// A read-only database: picks up what the writer published since the last refresh.
    pub fn refresh(&self) -> Result<()> {
        check(unsafe { sys::tsdb_refresh(self.p()) })
    }

    /// Storage statistics.
    pub fn stats(&self) -> Result<Stats> {
        let mut s = sys::tsdb_stats::default();
        check(unsafe { sys::tsdb_get_stats(self.p(), &mut s) })?;
        Ok(Stats {
            parts: s.parts,
            partitions: s.partitions,
            rows: s.rows,
            bytes: s.bytes,
            merges: s.merges,
            merged_rows: s.merged_rows,
            passthrough_granules: s.passthrough_granules,
            memtable_rows: s.memtable_rows,
        })
    }

    /// Takes the statistics of the query this thread just ran on this Db from the engine.
    fn record(&self) {
        let mut s = sys::tsdb_query_stats::default();
        unsafe { sys::tsdb_last_query_stats(&mut s) };
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = s;
    }

    /// What the last query on this Db did (rows covered, decoded, bytes read, time), all zero
    /// before the first. When several threads query one Db, the one that finished last. After a
    /// batch call (`query_points_many`, `query_agg_many`), the totals of its queries, with the
    /// whole batch's wall time as `elapsed_s`.
    pub fn last_query_stats(&self) -> QueryStats {
        let s = *self.last.lock().unwrap_or_else(|e| e.into_inner());
        QueryStats {
            elapsed_s: s.elapsed_s,
            rows: s.rows,
            rows_decoded: s.rows_decoded,
            rows_from_stats: s.rows_from_stats,
            memtable_rows: s.memtable_rows,
            bytes: s.bytes,
            bytes_read: s.bytes_read,
            parts: s.parts,
            granules: s.granules,
            granules_from_stats: s.granules_from_stats,
            result_rows: s.result_rows,
            max_abs_error: s.max_abs_error,
            max_rel_error: s.max_rel_error,
            lossy_flags: s.lossy_flags,
            rows_from_summary: s.rows_from_summary,
            granules_from_summary: s.granules_from_summary,
        }
    }

    /// `None` while healthy; after a storage error that leaves it unknown what reached the
    /// disk, what failed. Writes then fail with [`Status::Io`] until the database is reopened.
    pub fn failed(&self) -> Option<String> {
        let mut msg = [0 as c_char; 512];
        let rc = unsafe { sys::tsdb_failed(self.p(), msg.as_mut_ptr(), msg.len()) };
        (rc != 0).then(|| unsafe { CStr::from_ptr(msg.as_ptr()) }.to_string_lossy().into_owned())
    }

    /// The part files, for inspection.
    pub fn parts(&self) -> Result<Vec<PartInfo>> {
        let mut out: Vec<PartInfo> = Vec::new();
        check(unsafe { sys::tsdb_foreach_part(self.p(), Some(part_fn), (&raw mut out).cast()) })?;
        Ok(out)
    }
}

/// A column as the engine reads it, borrowing the caller's memory. Rust `bool` is a byte that
/// is 0 or 1, the engine's bool layout, so no type is copied.
fn c_values(col: &ColumnRef<'_>, ts: &[i64]) -> Result<sys::tsdb_values> {
    check_lengths(None, ts, col.len())?;
    let valid = match col.valid {
        Some(v) if v.len() != col.len() => {
            return Err(Error::InvalidArgument(format!(
                "validity bitmap of {} bits for {} values",
                v.len(),
                col.len()
            )));
        }
        Some(v) => v.as_bytes().as_ptr(),
        None => ptr::null(),
    };
    let (type_, values): (sys::tsdb_type, *const c_void) = match col.values {
        ValuesRef::Float32(v) => (sys::TSDB_FLOAT32, v.as_ptr().cast()),
        ValuesRef::Float64(v) => (sys::TSDB_FLOAT64, v.as_ptr().cast()),
        ValuesRef::Int64(v) => (sys::TSDB_INT64, v.as_ptr().cast()),
        ValuesRef::Bool(v) => (sys::TSDB_BOOL, v.as_ptr().cast()),
        ValuesRef::State(v) => (sys::TSDB_STATE, v.as_ptr().cast()),
        ValuesRef::Counter(v) => (sys::TSDB_COUNTER, v.as_ptr().cast()),
        _ => return Err(Error::InvalidArgument("a value type this engine does not know".into())),
    };
    Ok(sys::tsdb_values { type_, values, valid })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn another_abi_is_refused() {
        assert!(check_abi(unsafe { sys::tsdb_abi_version() }).is_ok());
        for v in [0, ABI_VERSION + 1] {
            let e = check_abi(v).unwrap_err();
            assert!(matches!(e, Error::Protocol(ref m) if m.contains("ABI version")), "{e}");
        }
    }
}
