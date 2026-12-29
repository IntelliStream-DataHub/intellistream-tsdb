// SPDX-License-Identifier: AGPL-3.0-only
//! `tsdb_embedded.Db`: the engine inside the Python process, over `tsdb_embedded::Db` (the Rust crate
//! intellistream-tsdb-embedded, which compiles the C engine into this extension).
//!
//! The methods mirror `Client`, so code can switch between a tsdbd connection and a local
//! directory by changing the constructor. Arguments are converted while the GIL is held and the
//! engine runs detached from the interpreter. The engine is thread safe, so threads sharing one
//! `Db` run at the same time; the read-write lock only keeps `close()` from freeing the database
//! under a call that is still running.
//!
//! There is no network round trip to hide, so the `*_async` inserts are the plain inserts and
//! `wait()` has nothing to wait for: they exist so code written for `Client` runs unchanged.

use std::path::PathBuf;
use std::sync::{Mutex, RwLock, TryLockError};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};

use ::tsdb_client as tc;
use ::tsdb_embedded as te;

use crate::calls::DbCalls;
use tc::ValueType;
use tsdb_client_python_common::arrays::{
    BucketsMany, SidCol, agg_queries, inserts, many_cols, points_list, range_queries, with_batches,
};

use tsdb_client_python_common::feed::{self, FeedCursor, FeedReq};
use tsdb_client_python_common::{
    Buckets, LossyBound, LossyConfig, LossyRule, QueryStats, Stats, SummaryPolicy, SummaryRule, TwaBuckets, Types,
    buckets, closed, column_to_py, f32_column, float32, group, latest, multi, numpy_module, opts_ex,
    parse_lossy_selector, points_to_py, py_column, range, resample_opts, rows_to_py, seen, series_column, stats,
    to_pyerr, ts_column, ts_to_py, twa_opts_ex, value_type, values_column,
};

fn value_codec(name: &str) -> PyResult<te::ValueCodec> {
    match name {
        "auto" => Ok(te::ValueCodec::Auto),
        "gorilla" => Ok(te::ValueCodec::Gorilla),
        "chimp" => Ok(te::ValueCodec::Chimp),
        _ => Err(PyValueError::new_err(format!("value_codec must be auto, gorilla or chimp, not {name:?}"))),
    }
}

/// A tsdb database opened in this process: no server, no network.
///
/// The methods are those of Client, so code written for one runs with the
/// other. Use it as a context manager (``with Db(path) as db:``) or call
/// close(); one process at a time may open a directory for writing.
/// The engine works with the GIL released, and threads sharing one Db
/// run in parallel.
///
/// Args:
///     path: The database directory; created if missing (its parent must exist).
///     read_only: Open without writing, merging or locking exclusively.
///     follow: Read only, and keep following a writer of the same directory.
///     fsync: fsync parts before publishing them (default True).
///     wal_sync_ms: 0: every small write waits for the WAL fsync (the
///         default); N > 0: the WAL is synced every N ms; -1: no WAL.
///     merge_threads: Background merge threads; 0 disables merges.
///     query_threads: Query threads of the database, shared by all queries
///         (default: every CPU).
///     request_threads: Threads one query or one multi-series call uses at
///         most, its caller included (default: query_threads).
///     partition_classes: Slow series get partitions of 7, 28 or 364 base
///         partitions, chosen from their rate (default True; fixed when the
///         database is created).
///     insert_zstd_level: zstd level of the parts inserts write (default 0:
///         none; merges compress them at zstd_level); -1: zstd_level.
///     stats, stats_sweep_mb_s: statistics of what is stored (-1 off, 0 lazy,
///         1 from the open; the sweeper's MB/s cap), as tsdb_options.
///     latest_cache: bytes of memory for the latest tables of the process
///         (default RAM / 16; 0: no table, the same answers, slower).
///     The other keywords are the engine's tsdb_options fields of the same
///     name; None keeps the engine's default. partition_ms and granule_rows
///     are fixed when the database is created. value_codec is "auto",
///     "gorilla" or "chimp".
///
/// Raises:
///     TsdbError: ERR_LOCKED if another process has the directory open for
///         writing; ERR_IO if it cannot be created.
///     ValueError: Unknown value_codec.
#[pyclass(module = "tsdb_embedded")]
pub(crate) struct Db {
    db: RwLock<Option<te::Db>>,
    path: PathBuf,
    /// What the last query through this Db read. The engine keeps it per thread; kept here it
    /// answers like Client does per connection, whichever thread asks.
    last: Mutex<tc::QueryStats>,
    /// The feed() calls that run; close() holds the lock while it closes.
    feeds: Mutex<usize>,
}

/// A feed() that runs, counted in Db::feeds; made and dropped detached from the GIL, also when the feed panics.
struct Feeding<'a>(&'a Mutex<usize>);

impl<'a> Feeding<'a> {
    fn new(feeds: &'a Mutex<usize>) -> Feeding<'a> {
        *feeds.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        Feeding(feeds)
    }
}

impl Drop for Feeding<'_> {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
    }
}

impl Drop for Db {
    /// A Db that is collected without close(): closing flushes the memtable and waits for merges,
    /// which must not stall every other Python thread. CPython's file objects close their file
    /// descriptor the same way, with the GIL released inside dealloc.
    fn drop(&mut self) {
        if let Some(db) = self.db.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            Python::attach(|py| py.detach(move || drop(db)));
        }
    }
}

impl Db {
    /// Runs `f` on the open database with the GIL released.
    fn with<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        T: Send,
        F: FnOnce(&te::Db) -> tc::Result<T> + Send,
    {
        py.detach(|| self.with_detached(f)).map_err(|e| to_pyerr(py, e))
    }

    /// For value_filter().
    fn types(&self, py: Python<'_>, ids: &[u64]) -> PyResult<Types> {
        self.with(py, |d| ids.iter().map(|&id| seen(d.series_type(id))).collect())
    }

    /// `with` for a caller that is detached from the GIL already.
    fn with_detached<T, F>(&self, f: F) -> tc::Result<T>
    where
        F: FnOnce(&te::Db) -> tc::Result<T>,
    {
        f(self.db.read().unwrap_or_else(|e| e.into_inner()).as_ref().ok_or_else(closed)?)
    }

    /// Runs the query `f` like `with`, and keeps its statistics for last_query_stats().
    fn query<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        T: Send,
        F: FnOnce(&te::Db) -> tc::Result<T> + Send,
    {
        self.with(py, |d| {
            let r = f(d);
            *self.last.lock().unwrap_or_else(|e| e.into_inner()) = d.last_query_stats();
            r
        })
    }

    /// Runs a multi-series call (query_*_multi()) in this process.
    fn multi(&self, py: Python<'_>, q: multi::Req) -> PyResult<Py<multi::Many>> {
        let p = self.query(py, |d| multi::run(multi::Target::Other(&DbCalls(d)), &q))?;
        multi::finish(py, q, p)
    }

    /// Typed inserts: into `one` series, or into `many` (a column of series ids).
    fn insert_typed(
        &self,
        py: Python<'_>,
        one: Option<u64>,
        many: Option<&Bound<'_, PyAny>>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let many = many.map(series_column).transpose()?;
        let ty = match (value_type, one.or_else(|| many.as_ref().and_then(SidCol::first))) {
            (Some(t), _) => self::value_type(t)?,
            (None, Some(id)) => self.with(py, |d| d.series_type(id))?,
            (None, None) => ValueType::Float32,
        };
        let col = values_column(values, ty)?;
        self.with(py, |d| {
            let (ts, col, many) = (ts.snap(), col.snap(), many.as_ref().map(SidCol::snap));
            match (&many, one) {
                (Some(s), _) => d.insert_values(s, &ts, &col),
                (None, Some(id)) => d.insert_series_values(id, &ts, &col),
                (None, None) => unreachable!("one of the two is given"),
            }
        })
    }
}

#[pymethods]
impl Db {
    #[new]
    #[pyo3(signature = (path, *, read_only = false, follow = false, fsync = None, wal_sync_ms = None,
                        merge_threads = None, query_threads = None, partition_ms = None, granule_rows = None,
                        zstd_level = None, value_codec = None, buffer_rows = None, flush_interval_ms = None,
                        wal_max_batch_rows = None, max_part_bytes = None, refresh_ms = None, merge_idle_s = None,
                        obsolete_part_lifetime_s = None, verify_checksums = None, retention_merge_s = None,
                        request_threads = None, partition_classes = None, pin_index = None,
                        insert_zstd_level = None, stats = None, stats_sweep_mb_s = None, latest_cache = None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        read_only: bool,
        follow: bool,
        fsync: Option<bool>,
        wal_sync_ms: Option<i32>,
        merge_threads: Option<i32>,
        query_threads: Option<i32>,
        partition_ms: Option<i64>,
        granule_rows: Option<u32>,
        zstd_level: Option<i32>,
        value_codec: Option<&str>,
        buffer_rows: Option<usize>,
        flush_interval_ms: Option<i32>,
        wal_max_batch_rows: Option<usize>,
        max_part_bytes: Option<u64>,
        refresh_ms: Option<i32>,
        merge_idle_s: Option<i32>,
        obsolete_part_lifetime_s: Option<i32>,
        verify_checksums: Option<bool>,
        retention_merge_s: Option<i32>,
        request_threads: Option<i32>,
        partition_classes: Option<bool>,
        pin_index: Option<bool>,
        insert_zstd_level: Option<i32>,
        stats: Option<i32>,
        stats_sweep_mb_s: Option<i32>,
        latest_cache: Option<usize>,
    ) -> PyResult<Self> {
        let d = te::Options::default();
        let o = te::Options {
            read_only,
            follow,
            fsync: fsync.unwrap_or(d.fsync),
            wal_sync_ms: wal_sync_ms.unwrap_or(d.wal_sync_ms),
            merge_threads: merge_threads.unwrap_or(d.merge_threads),
            query_threads: query_threads.unwrap_or(d.query_threads),
            partition_ms: partition_ms.unwrap_or(d.partition_ms),
            granule_rows: granule_rows.unwrap_or(d.granule_rows),
            zstd_level: zstd_level.unwrap_or(d.zstd_level),
            value_codec: value_codec.map(self::value_codec).transpose()?.unwrap_or(d.value_codec),
            buffer_rows: buffer_rows.unwrap_or(d.buffer_rows),
            flush_interval_ms: flush_interval_ms.unwrap_or(d.flush_interval_ms),
            wal_max_batch_rows: wal_max_batch_rows.unwrap_or(d.wal_max_batch_rows),
            max_part_bytes: max_part_bytes.unwrap_or(d.max_part_bytes),
            refresh_ms: refresh_ms.unwrap_or(d.refresh_ms),
            merge_idle_s: merge_idle_s.unwrap_or(d.merge_idle_s),
            obsolete_part_lifetime_s: obsolete_part_lifetime_s.unwrap_or(d.obsolete_part_lifetime_s),
            verify_checksums: verify_checksums.unwrap_or(d.verify_checksums),
            pin_index: pin_index.unwrap_or(d.pin_index),
            retention_merge_s: retention_merge_s.unwrap_or(d.retention_merge_s),
            create_volumes: d.create_volumes,
            request_threads: request_threads.unwrap_or(d.request_threads),
            partition_classes: partition_classes.unwrap_or(d.partition_classes),
            insert_zstd_level: insert_zstd_level.unwrap_or(d.insert_zstd_level),
            stats: stats.unwrap_or(d.stats),
            stats_sweep_mb_s: stats_sweep_mb_s.unwrap_or(d.stats_sweep_mb_s),
            latest_cache: latest_cache.unwrap_or(d.latest_cache),
        };
        let db = py.detach(|| te::Db::open(&path, &o)).map_err(|e| to_pyerr(py, e))?;
        Ok(Db { db: RwLock::new(Some(db)), path, last: Mutex::default(), feeds: Mutex::new(0) })
    }

    /// Flushes the memtable and closes the database.
    ///
    /// Waits for calls other threads are making on it. Closing twice is
    /// fine; any later call raises TsdbError (ERR_IO).
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let feeds = self.feeds.lock().unwrap_or_else(|e| e.into_inner());
            if *feeds > 0 {
                return Err(tc::Error::InvalidArgument("feed() is running on this Db: stop it first".into()));
            }
            self.db.write().unwrap_or_else(|e| e.into_inner()).take().map_or(Ok(()), te::Db::close)
        })
        .map_err(|e| to_pyerr(py, e))
    }

    /// Returns the database itself, to use in a with statement.
    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Closes the database at the end of a with block.
    #[pyo3(signature = (_exc_type, _exc, _tb))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    fn __repr__(&self) -> String {
        // never waits: the GIL is held here, and only a close() that waits for the other calls is in the way
        let state = match self.db.try_read() {
            Ok(g) if g.is_some() => "open",
            Err(TryLockError::WouldBlock) => "closing",
            _ => "closed",
        };
        format!("<tsdb_embedded.Db {} {state}>", self.path.display())
    }

    /// The database directory.
    #[getter]
    fn path(&self) -> PathBuf {
        self.path.clone()
    }

    /// Returns the SIMD kernels the engine picked for this CPU, such as "avx2".
    #[staticmethod]
    fn simd_level() -> &'static str {
        te::Db::simd_level()
    }

    /// Returns the id of a series, creating it (as float32) if needed.
    ///
    /// Raises:
    ///     TsdbError: ERR_NOTFOUND if create is False and there is no such series.
    #[pyo3(signature = (name, create = true))]
    fn series(&self, py: Python<'_>, name: &str, create: bool) -> PyResult<u64> {
        self.with(py, |d| if create { d.series(name) } else { d.series_lookup(name) })
    }

    /// Returns the id of a series, creating it (as float32) in a volume if needed.
    fn series_at(&self, py: Python<'_>, name: &str, path: &str) -> PyResult<u64> {
        self.with(py, |d| d.series_at(name, path))
    }

    /// Returns the id of a series of a given value type, creating it if needed.
    ///
    /// Args:
    ///     name: The series name.
    ///     value_type: "float32", "float64", "int64", "bool", "state" or "counter".
    ///     path: Optional volume directory; None means the database directory.
    ///     unique_ts: If True, enforce unique timestamps (last-write-wins).
    ///         Default False allows duplicate same-millisecond timestamps.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID if the series exists with another type or flags.
    ///     ValueError: Unknown value_type.
    #[pyo3(signature = (name, value_type = "float32", path = None, unique_ts = false))]
    fn series_create(
        &self,
        py: Python<'_>,
        name: &str,
        value_type: &str,
        path: Option<&str>,
        unique_ts: bool,
    ) -> PyResult<u64> {
        let ty = self::value_type(value_type)?;
        let flags = if unique_ts { tc::SERIES_UNIQUE_TS } else { 0 };
        self.with(py, |d| d.series_create_ex(name, ty, path, flags))
    }

    /// Returns the value type of a series: "float32", "float64", "int64", "bool", "state" or "counter".
    fn series_type(&self, py: Python<'_>, id: u64) -> PyResult<&'static str> {
        self.with(py, |d| d.series_type(id)).map(ValueType::name)
    }

    /// Returns the immutable series flags bitmask (see SERIES_UNIQUE_TS).
    fn series_flags(&self, py: Python<'_>, id: u64) -> PyResult<u32> {
        self.with(py, |d| d.series_flags(id))
    }

    /// Creates or opens a fast persistent counter series ("counter").
    #[pyo3(signature = (name, path = None))]
    fn counter_create(&self, py: Python<'_>, name: &str, path: Option<&str>) -> PyResult<u64> {
        self.with(py, |d| d.counter_create(name, path))
    }

    /// Adds `delta` (default 1) to counter `series` at timestamp `ts` (ms since the epoch).
    #[pyo3(signature = (series, ts, delta = 1))]
    fn counter_add(&self, py: Python<'_>, series: u64, ts: i64, delta: i64) -> PyResult<()> {
        self.with(py, |d| d.counter_add(series, ts, delta))
    }

    /// Increments counter `series` by +1 at timestamp `ts` (ms since the epoch).
    fn counter_increment(&self, py: Python<'_>, series: u64, ts: i64) -> PyResult<()> {
        self.with(py, |d| d.counter_increment(series, ts))
    }

    /// Adds a batch of `deltas` to counter `series` at timestamps `ts`.
    fn counter_add_batch(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        deltas: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let deltas = ts_column(deltas)?;
        self.with(py, |d| d.counter_add_batch(series, &ts.snap(), &deltas.snap()))
    }

    /// Returns the clamped int64 range total of counter `series` in `[start, end)`, or 0 if empty.
    #[pyo3(signature = (series, start = None, end = None))]
    fn counter_total(&self, py: Python<'_>, series: u64, start: Option<i64>, end: Option<i64>) -> PyResult<i64> {
        self.with(py, |d| d.counter_total(series, range(start, end)))
    }

    /// Returns the name of a series.
    fn series_name(&self, py: Python<'_>, id: u64) -> PyResult<String> {
        self.with(py, |d| d.series_name(id))
    }

    /// Returns the volume (directory) a series is stored in.
    fn series_path(&self, py: Python<'_>, id: u64) -> PyResult<String> {
        self.with(py, |d| d.series_path(id))
    }

    /// Returns the number of series. Ids are not 0 .. series_count() - 1: list them with series_ids().
    fn series_count(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |d| Ok(d.series_count()))
    }

    /// Returns the ids of every series: those of one volume in creation order, the volumes one after another.
    fn series_ids(&self, py: Python<'_>) -> PyResult<Vec<u64>> {
        self.with(py, |d| d.series_ids())
    }

    /// Returns the directories of the volumes, the database directory first.
    fn volumes(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.with(py, |d| Ok(d.volumes()))
    }

    /// Returns the code of a state name, creating it if needed.
    fn state(&self, py: Python<'_>, series: u64, name: &str) -> PyResult<u32> {
        self.with(py, |d| d.state(series, name))
    }

    /// Returns the code of an existing state name (ERR_NOTFOUND if it has none).
    fn state_lookup(&self, py: Python<'_>, series: u64, name: &str) -> PyResult<u32> {
        self.with(py, |d| d.state_lookup(series, name))
    }

    /// Returns the name of a state code (ERR_NOTFOUND for an unknown code).
    fn state_name(&self, py: Python<'_>, series: u64, code: u32) -> PyResult<String> {
        self.with(py, |d| d.state_name(series, code))
    }

    /// Returns the names of many state codes; None and masked entries give None.
    fn state_names(&self, py: Python<'_>, series: u64, codes: &Bound<'_, PyAny>) -> PyResult<Vec<Option<String>>> {
        let col = py_column(codes, ValueType::State)?;
        self.with(py, |d| {
            col.iter::<u32>()
                .expect("a state column")
                .map(|code| code.map(|k| d.state_name(series, k)).transpose())
                .collect()
        })
    }

    /// Inserts float32 rows into one series.
    ///
    /// Writing a timestamp that already has a value adds a second row; in a series
    /// made with unique_ts=True it replaces the value: the last write wins.
    ///
    /// Args:
    ///     series: The series id.
    ///     ts: Timestamps, ms since the epoch: a list of ints or an int64 array.
    ///     values: One float per timestamp: a list or a float32/float64 array.
    fn insert_series(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let (ts, values) = (ts_column(ts)?, f32_column(values)?);
        self.with(py, |d| d.insert_series(series, &ts.snap(), &values.snap()))
    }

    /// Inserts float32 rows into many series, all or nothing.
    fn insert(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let (series, ts, values) = (series_column(series)?, ts_column(ts)?, f32_column(values)?);
        self.with(py, |d| d.insert(&series.snap(), &ts.snap(), &values.snap()))
    }

    /// The same as insert_series(): an embedded insert has no round trip to hide.
    fn insert_series_async(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.insert_series(py, series, ts, values)
    }

    /// The same as insert().
    fn insert_async(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.insert(py, series, ts, values)
    }

    /// Inserts values of any type, with nulls, into one series.
    ///
    /// Args:
    ///     series: The series id.
    ///     ts: Timestamps, ms since the epoch.
    ///     values: A list with None for nulls, a numpy array, or a numpy
    ///         masked array (masked = null).
    ///     value_type: The series' type; None looks it up.
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert_series_values(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        self.insert_typed(py, Some(series), None, ts, values, value_type)
    }

    /// Inserts values of any type into many series of that type, all or nothing.
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert_values(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        self.insert_typed(py, None, Some(series), ts, values, value_type)
    }

    /// The same as insert_series_values().
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert_series_values_async(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        self.insert_typed(py, Some(series), None, ts, values, value_type)
    }

    /// The same as insert_values().
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert_values_async(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        self.insert_typed(py, None, Some(series), ts, values, value_type)
    }

    /// Nothing to wait for: embedded inserts are done when they return.
    fn wait(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |_| Ok(()))
    }

    /// Always 0: embedded inserts are done when they return.
    #[getter]
    fn pending(&self, py: Python<'_>) -> PyResult<usize> {
        self.with(py, |_| Ok(0))
    }

    /// Returns the float32 rows of a series as (timestamps, values).
    ///
    /// Args:
    ///     start, end: The half-open range [start, end) in ms; None is unbounded.
    ///     order: "asc" or "desc".
    ///     limit: At most this many rows; None is all.
    ///     filter: Only rows whose value lies in (min, max), both inclusive and
    ///         None for no bound, or equals one value; nulls and NaN never match.
    ///         ints compare exactly (one beyond int64 as a double), a float makes both doubles.
    ///     numpy: True for numpy arrays, False for lists, None for numpy if
    ///         it can be imported.
    #[pyo3(signature = (series, start = None, end = None, *, order = "asc", limit = None, filter = None, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_raw<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let o = opts_ex(order, limit, false, filter, float32)?;
        let p = self.query(py, |d| d.query_points(series, range(start, end), o))?;
        points_to_py(py, p, numpy)
    }

    /// The same as query_raw().
    #[pyo3(signature = (series, start = None, end = None, *, order = "asc", limit = None, filter = None, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_points<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        self.query_raw(py, series, start, end, order, limit, filter, numpy)
    }

    /// Returns the rows of a series of any type as (timestamps, values).
    ///
    /// values is a numpy masked array (masked = null) of the series' type,
    /// or a list with None for nulls; the arguments are those of query_raw().
    #[pyo3(signature = (series, start = None, end = None, *, order = "asc", limit = None, filter = None, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_values<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let rows = self.query(py, |d| d.query_rows(series, range(start, end), o))?;
        let np = numpy_module(py, numpy)?;
        PyTuple::new(py, [ts_to_py(py, np, rows.ts)?, column_to_py(py, np, rows.values)?])
    }

    /// Aggregates a series: one bucket per interval_ms, or one for the whole
    /// range when interval_ms is 0, as Buckets (a sequence of Bucket with
    /// numpy columns), oldest first or newest first with order="desc", at
    /// most limit of them. Empty buckets are left out.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = 0, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_agg(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        interval_ms: i64,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        self.query(py, |d| d.query_agg_ex(series, range(start, end), interval_ms, o).map(buckets))
    }

    /// Aggregates a series by calendar units, as Client.query_group() does.
    ///
    /// Args:
    ///     unit: "second", "minute", "hour", "day", "week", "month",
    ///         "quarter" or "year"; None is one bucket for the whole range.
    ///     count: Units per bucket.
    ///     timezone: A zone name or tzinfo; None is UTC.
    #[pyo3(signature = (series, start = None, end = None, *, unit = None, count = 1, timezone = None,
                        order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_group(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let group = group(unit, count, timezone)?;
        self.query(py, |d| d.query_group(series, range(start, end), group.as_ref(), o).map(buckets))
    }

    /// Aggregates a series into buckets between ascending bounds (ms).
    #[pyo3(signature = (series, bounds, start = None, end = None, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_bounds(
        &self,
        py: Python<'_>,
        series: u64,
        bounds: &Bound<'_, PyAny>,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let bounds = ts_column(bounds)?;
        self.query(py, |d| d.query_bounds(series, range(start, end), &bounds.snap(), o).map(buckets))
    }

    /// Count, sum, min and max like query_agg(), and the spread of the values
    /// in each bucket: range (max - min), population and sample variance and
    /// standard deviation.
    ///
    /// Takes the arguments of query_agg(). The variance is computed from the
    /// granule statistics where whole granules fall in a bucket, so it costs
    /// about what query_agg() does.
    ///
    /// Returns:
    ///     Buckets with the columns range, var_pop, var_samp, stddev_pop and
    ///     stddev_samp beside the usual ones (and Bucket objects with those
    ///     fields). Variances are NaN for a bucket of nulls only, the sample
    ///     ones also for a single value.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID for a negative interval.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = 0, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_spread(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        interval_ms: i64,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        self.query(py, |d| d.query_spread(series, range(start, end), interval_ms, o).map(Buckets::from))
    }

    /// The spread by calendar periods: query_group() with the columns of
    /// query_spread(). Takes the arguments of query_group().
    #[pyo3(signature = (series, start = None, end = None, *, unit = None, count = 1, timezone = None,
                        order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_spread_group(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let group = group(unit, count, timezone)?;
        self.query(py, |d| d.query_spread_group(series, range(start, end), group.as_ref(), o).map(Buckets::from))
    }

    /// The spread in buckets that start at the given times: query_bounds()
    /// with the columns of query_spread(). Takes the arguments of query_bounds().
    #[pyo3(signature = (series, bounds, start = None, end = None, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_spread_bounds(
        &self,
        py: Python<'_>,
        series: u64,
        bounds: &Bound<'_, PyAny>,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let bounds = ts_column(bounds)?;
        self.query(py, |d| d.query_spread_bounds(series, range(start, end), &bounds.snap(), o).map(Buckets::from))
    }

    /// Count, sum, min and max like query_agg(), and the first and the last
    /// known value of each bucket with their times: open, high, low and close
    /// of a candle, or a counter's change (last - first).
    ///
    /// Takes the arguments of query_agg(). Nulls are skipped. Whole granules
    /// answer from their metadata, so it costs about what query_agg() does.
    ///
    /// Returns:
    ///     Buckets with the columns first_ts, last_ts, first, last, ifirst,
    ///     ilast (the exact values of int64, counter, bool and state series),
    ///     delta (last - first) and exact_delta beside the usual ones (and
    ///     Bucket objects with those fields). In a bucket of nulls only,
    ///     first and last are NaN.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID for a negative interval, or a server before
    ///         protocol version 18.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = 0, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_first_last(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        interval_ms: i64,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        self.query(py, |d| d.query_first_last(series, range(start, end), interval_ms, o).map(Buckets::from))
    }

    /// The first and last values by calendar periods: query_group() with the
    /// columns of query_first_last(). Takes the arguments of query_group().
    #[pyo3(signature = (series, start = None, end = None, *, unit = None, count = 1, timezone = None,
                        order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_first_last_group(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let group = group(unit, count, timezone)?;
        self.query(py, |d| d.query_first_last_group(series, range(start, end), group.as_ref(), o).map(Buckets::from))
    }

    /// The first and last values in buckets that start at the given times:
    /// query_bounds() with the columns of query_first_last().
    #[pyo3(signature = (series, bounds, start = None, end = None, *, order = "asc", limit = None, filter = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_first_last_bounds(
        &self,
        py: Python<'_>,
        series: u64,
        bounds: &Bound<'_, PyAny>,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        approximate: bool,
    ) -> PyResult<Buckets> {
        let o = opts_ex(order, limit, approximate, filter, || self.types(py, &[series]))?;
        let bounds = ts_column(bounds)?;
        self.query(py, |d| d.query_first_last_bounds(series, range(start, end), &bounds.snap(), o).map(Buckets::from))
    }

    /// Time-weighted averages: each reading weighted by how long it held.
    ///
    /// A reading made once an hour counts as much as an hour of readings made
    /// every second. Use it for values sampled irregularly or on change.
    ///
    /// Args:
    ///     series: The series id.
    ///     start: First timestamp to include (ms); None for no lower limit.
    ///     end: Timestamp to stop before (ms); None for no upper limit.
    ///     interval_ms: Bucket length in ms; 0 gives one bucket for the range.
    ///     method: "step" (a value holds until the next reading) or "linear"
    ///         (a straight line between readings).
    ///     max_gap_ms: A gap between readings longer than this covers nothing
    ///         (the value is stale there); 0 for no limit.
    ///     order: "asc" (oldest first) or "desc" (newest first).
    ///     limit: At most this many buckets; None for all, 0 for none.
    ///
    /// Returns:
    ///     TwaBuckets: a sequence of TwaBucket with numpy columns start,
    ///     twa, area, covered_ms and counts.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID for a negative interval.
    ///     ValueError: Unknown method or order.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = 0, *, method = "step", max_gap_ms = 0,
                        order = "asc", limit = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_twa(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        interval_ms: i64,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        approximate: bool,
    ) -> PyResult<TwaBuckets> {
        let o = twa_opts_ex(method, max_gap_ms, order, limit, approximate)?;
        self.query(py, |d| d.query_twa(series, range(start, end), interval_ms, o).map(TwaBuckets::from))
    }

    /// Time-weighted averages by calendar periods (days in a time zone, ...).
    /// Takes the arguments of query_group() and method and max_gap_ms of query_twa().
    #[pyo3(signature = (series, start = None, end = None, *, unit = None, count = 1, timezone = None,
                        method = "step", max_gap_ms = 0, order = "asc", limit = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_twa_group(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        approximate: bool,
    ) -> PyResult<TwaBuckets> {
        let o = twa_opts_ex(method, max_gap_ms, order, limit, approximate)?;
        let group = group(unit, count, timezone)?;
        self.query(py, |d| d.query_twa_group(series, range(start, end), group.as_ref(), o).map(TwaBuckets::from))
    }

    /// Time-weighted averages in buckets that start at the given times.
    /// Takes the arguments of query_bounds() and method and max_gap_ms of query_twa().
    #[pyo3(signature = (series, bounds, start = None, end = None, *, method = "step", max_gap_ms = 0,
                        order = "asc", limit = None, approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_twa_bounds(
        &self,
        py: Python<'_>,
        series: u64,
        bounds: &Bound<'_, PyAny>,
        start: Option<i64>,
        end: Option<i64>,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        approximate: bool,
    ) -> PyResult<TwaBuckets> {
        let o = twa_opts_ex(method, max_gap_ms, order, limit, approximate)?;
        let bounds = ts_column(bounds)?;
        self.query(py, |d| d.query_twa_bounds(series, range(start, end), &bounds.snap(), o).map(TwaBuckets::from))
    }

    /// Downsamples a series for a chart: at most threshold rows that keep the
    /// shape of the line (Largest-Triangle-Three-Buckets).
    ///
    /// The first and last rows are always kept; a range of threshold rows or
    /// fewer comes back whole.
    ///
    /// Args:
    ///     series: The series id.
    ///     threshold: How many rows to keep at most, at least 3.
    ///     start: First timestamp to include (ms); None for no lower limit.
    ///     end: Timestamp to stop before (ms); None for no upper limit.
    ///     order: "asc" (oldest first) or "desc" (newest first): the same
    ///         rows, in that order.
    ///     limit: At most this many of the chosen rows; None for all.
    ///     filter: Only rows whose value lies in (min, max), both inclusive and
    ///         None for no bound, or equals one value; nulls and NaN never match.
    ///         ints compare exactly (one beyond int64 as a double), a float makes both doubles.
    ///     numpy: As for query_values().
    ///
    /// Returns:
    ///     (timestamps, values), as query_values() returns them.
    ///
    #[pyo3(signature = (series, threshold, start = None, end = None, *, order = "asc", limit = None, filter = None, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_lttb<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        threshold: u64,
        start: Option<i64>,
        end: Option<i64>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let rows = self.query(py, |d| d.query_lttb(series, range(start, end), threshold, o))?;
        rows_to_py(py, rows, numpy)
    }

    /// The values of a series on a regular grid: one for each time start,
    /// start + step_ms, ... below end, made from the readings around it. It
    /// rebuilds a regular series from one stored on change (deadband,
    /// swinging door) and puts series of different rates on one time axis.
    ///
    /// Args:
    ///     series: The series id.
    ///     start, end: The range (ms); both are needed.
    ///     step_ms: The distance between the times (0: for start alone).
    ///     method: "previous" (the last reading holds), "nearest" (the
    ///         earlier of two equally near), "linear" (the line between the
    ///         readings on either side), "pchip" (a smooth curve that never
    ///         leaves the range of the two readings around it) or "akima" (a
    ///         smooth curve that follows bends more closely and may
    ///         overshoot).
    ///     max_gap_ms: Null where the readings are more than this far apart
    ///         ("previous" and "nearest": the reading from the time); 0 for
    ///         any distance.
    ///     order: "asc" (oldest first) or "desc" (newest first).
    ///     limit: At most this many times, nulls included; None for all.
    ///     approximate: Allow the answer over summarized old data.
    ///     numpy: As for query_values().
    ///
    /// Returns:
    ///     (timestamps, values), as query_values() returns them, with every
    ///     time of the grid: null before the first reading, after the last one
    ///     (except "previous" and "nearest") and beside a null reading. The
    ///     series' own type for "previous" and "nearest", else float64.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID for a negative step, for "linear", "pchip"
    ///         and "akima" on a bool or state series, and on a server before
    ///         protocol version 18; ERR_TOO_MANY_BUCKETS above 4 Mi times.
    #[pyo3(signature = (series, start, end, step_ms, *, method = "previous", max_gap_ms = 0, order = "asc", limit = None, approximate = false, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_resample<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        start: i64,
        end: i64,
        step_ms: i64,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        approximate: bool,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let o = resample_opts(method, max_gap_ms, order, limit, approximate)?;
        let rows = self.query(py, |d| d.query_resample(series, start..end, step_ms, o))?;
        rows_to_py(py, rows, numpy)
    }

    /// Deletes the rows of a series with start <= ts < end; None is unbounded.
    /// A row inserted after the call returned is kept.
    #[pyo3(signature = (series, start, end))]
    fn delete_range(&self, py: Python<'_>, series: u64, start: Option<i64>, end: Option<i64>) -> PyResult<()> {
        self.with(py, |d| d.delete_range(series, range(start, end)))
    }

    /// Replaces the rows of a series with start <= ts < end by ts and values,
    /// atomically, as Client.replace_range() does. No rows make it a delete.
    ///
    /// Raises:
    ///     TsdbError: ERR_INVALID for a timestamp outside the range or a
    ///         value_type other than the series'.
    #[pyo3(signature = (series, start, end, ts, values, *, value_type = None))]
    #[allow(clippy::too_many_arguments)]
    fn replace_range(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let ty = match value_type {
            Some(t) => self::value_type(t)?,
            None => self.with(py, |d| d.series_type(series))?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |d| d.replace_range(series, range(start, end), &ts.snap(), &col.snap()))
    }

    /// Sets how long a series keeps its rows, in ms; 0 keeps them for ever.
    /// Rows older than the clock minus limit_ms disappear from queries at
    /// once and from disk as merges get to them.
    fn set_retention(&self, py: Python<'_>, series: u64, limit_ms: i64) -> PyResult<()> {
        self.with(py, |d| d.set_retention(series, limit_ms))
    }

    /// Sets persistent default retention in ms for all existing and future series; 0 keeps them for ever.
    fn set_retention_all(&self, py: Python<'_>, limit_ms: i64) -> PyResult<()> {
        self.with(py, |d| d.set_retention_all(limit_ms))
    }

    /// Sets retention in ms for a list of specified series; 0 keeps them for ever.
    fn set_retention_multi(&self, py: Python<'_>, series: Vec<u64>, limit_ms: i64) -> PyResult<()> {
        self.with(py, |d| d.set_retention_multi(&series, limit_ms))
    }

    /// Returns the retention limit of a series in ms, 0 for none.
    fn retention(&self, py: Python<'_>, series: u64) -> PyResult<i64> {
        self.with(py, |d| d.retention(series))
    }

    /// Returns the persistent default retention limit in ms, 0 for none.
    fn retention_default(&self, py: Python<'_>) -> PyResult<i64> {
        self.with(py, |d| d.retention_default())
    }

    /// Creates a series with opt-in error-bounded lossy compression. Standard creation remains lossless.
    #[pyo3(signature = (name, value_type, lossy, path=None, unique_ts=false))]
    fn create_lossy_series(
        &self,
        py: Python<'_>,
        name: &str,
        value_type: &str,
        lossy: &LossyConfig,
        path: Option<&str>,
        unique_ts: bool,
    ) -> PyResult<u64> {
        let ty = self::value_type(value_type)?;
        let flags = if unique_ts { tc::SERIES_UNIQUE_TS } else { 0 };
        let cfg = lossy.inner;
        self.with(py, |d| d.create_lossy_series(name, ty, path, flags, &cfg))
    }

    /// Creates a series atomically with a full timestamp-ordered lossy history.
    #[pyo3(signature = (name, value_type, history, path=None, unique_ts=false))]
    fn create_lossy_series_history(
        &self,
        py: Python<'_>,
        name: &str,
        value_type: &str,
        history: Vec<PyRef<'_, LossyConfig>>,
        path: Option<&str>,
        unique_ts: bool,
    ) -> PyResult<u64> {
        let ty = self::value_type(value_type)?;
        let flags = if unique_ts { tc::SERIES_UNIQUE_TS } else { 0 };
        let hist: Vec<tc::LossyConfig> = history.iter().map(|h| h.inner).collect();
        self.with(py, |d| d.create_lossy_series_history(name, ty, path, flags, &hist))
    }

    /// Changes an existing float series' lossy setting. Returns durable effective_from_ts.
    fn set_lossy(&self, py: Python<'_>, series: u64, lossy: &LossyConfig) -> PyResult<i64> {
        let cfg = lossy.inner;
        self.with(py, |d| d.set_lossy(series, &cfg))
    }

    /// Changes the lossy setting of multiple series in list order.
    fn set_lossy_multi(&self, py: Python<'_>, series: Vec<u64>, lossy: &LossyConfig) -> PyResult<Vec<i64>> {
        let cfg = lossy.inner;
        self.with(py, |d| d.set_lossy_multi(&series, &cfg))
    }

    /// Returns the active (newest) lossy configuration of a series.
    fn series_lossy(&self, py: Python<'_>, series: u64) -> PyResult<LossyConfig> {
        self.with(py, |d| d.series_lossy(series)).map(LossyConfig::from)
    }

    /// Returns the full timestamp-ordered lossy setting history of a series.
    fn series_lossy_history(&self, py: Python<'_>, series: u64) -> PyResult<Vec<LossyConfig>> {
        self.with(py, |d| d.series_lossy_history(series))
            .map(|v| v.into_iter().map(LossyConfig::from).collect())
    }

    /// Returns the conservative upper error bound for `series` over `[start, end)`.
    fn series_lossy_bound(&self, py: Python<'_>, series: u64, start: i64, end: i64) -> PyResult<LossyBound> {
        self.with(py, |d| d.series_lossy_bound(series, start..end))
            .map(LossyBound::from)
    }

    /// Adds a rule-based lossy default (`all`, `prefix:...`, `name:...`, `glob:...`).
    #[pyo3(signature = (selector, config, *, volume=tc::LOSSY_RULE_ALL_VOLUMES, existing=false))]
    fn lossy_rule_add(
        &self,
        py: Python<'_>,
        selector: &str,
        config: &LossyConfig,
        volume: u32,
        existing: bool,
    ) -> PyResult<u64> {
        let sel = parse_lossy_selector(selector)?;
        let cfg = config.inner;
        let flags = if existing { tc::LOSSY_RULE_EXISTING } else { 0 };
        self.with(py, |d| d.lossy_rule_add(volume, &sel, &cfg, flags))
    }

    /// Drops an active lossy rule by id on `volume`.
    #[pyo3(signature = (rule_id, *, volume=0))]
    fn lossy_rule_drop(&self, py: Python<'_>, rule_id: u64, volume: u32) -> PyResult<()> {
        self.with(py, |d| d.lossy_rule_drop(volume, rule_id))
    }

    /// Lists active lossy rules on `volume` (default: all volumes).
    #[pyo3(signature = (volume=tc::LOSSY_RULE_ALL_VOLUMES))]
    fn lossy_rule_list(&self, py: Python<'_>, volume: u32) -> PyResult<Vec<LossyRule>> {
        self.with(py, |d| d.lossy_rule_list(volume))
            .map(|v| v.into_iter().map(LossyRule::from).collect())
    }

    /// Sets or disables the age-based summary policy of `series`.
    fn series_set_summary(&self, py: Python<'_>, series: u64, policy: &SummaryPolicy) -> PyResult<()> {
        let p = policy.inner;
        self.with(py, |d| d.series_set_summary(series, &p))
    }

    /// Returns the active age-based summary policy of `series`.
    fn series_summary(&self, py: Python<'_>, series: u64) -> PyResult<SummaryPolicy> {
        self.with(py, |d| d.series_summary(series)).map(SummaryPolicy::from)
    }

    /// Adds a rule-based age summary policy (`all`, `prefix:...`, `name:...`, or `glob:...`).
    #[pyo3(signature = (selector, policy, *, volume=tc::LOSSY_RULE_ALL_VOLUMES, existing=false))]
    fn summary_rule_add(
        &self,
        py: Python<'_>,
        selector: &str,
        policy: &SummaryPolicy,
        volume: u32,
        existing: bool,
    ) -> PyResult<u64> {
        let sel = parse_lossy_selector(selector)?;
        let p = policy.inner;
        let flags = if existing { tc::LOSSY_RULE_EXISTING } else { 0 };
        self.with(py, |d| d.summary_rule_add(volume, &sel, &p, flags))
    }

    /// Drops an active summary rule by id on `volume`.
    #[pyo3(signature = (rule_id, *, volume=0))]
    fn summary_rule_drop(&self, py: Python<'_>, rule_id: u64, volume: u32) -> PyResult<()> {
        self.with(py, |d| d.summary_rule_drop(volume, rule_id))
    }

    /// Lists active summary rules on `volume` (default: all volumes).
    #[pyo3(signature = (volume=tc::LOSSY_RULE_ALL_VOLUMES))]
    fn summary_rule_list(&self, py: Python<'_>, volume: u32) -> PyResult<Vec<SummaryRule>> {
        self.with(py, |d| d.summary_rule_list(volume))
            .map(|v| v.into_iter().map(SummaryRule::from).collect())
    }

    /// Inserts typed values into one series bypassing lossy rounding (TSDB_WRITE_EXACT).
    #[pyo3(signature = (series, ts, values, value_type=None))]
    fn insert_series_exact(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let ty = match value_type {
            Some(name) => self::value_type(name)?,
            None => self.with(py, |d| d.series_type(series))?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |d| d.insert_series_values_ex(series, &ts.snap(), &col.snap(), tc::WRITE_EXACT))
    }

    /// Replaces `[start, end)` bypassing lossy rounding (TSDB_WRITE_EXACT).
    #[pyo3(signature = (series, start, end, ts, values, value_type=None))]
    fn replace_range_exact(
        &self,
        py: Python<'_>,
        series: u64,
        start: i64,
        end: i64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let ty = match value_type {
            Some(name) => self::value_type(name)?,
            None => self.with(py, |d| d.series_type(series))?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |d| {
            d.replace_range_ex(series, start..end, &ts.snap(), &col.snap(), tc::WRITE_EXACT)
        })
    }

    /// Runs many raw float32 queries at once, in parallel on every CPU.
    ///
    /// One call answers a query per entry of series, with the GIL released
    /// for all of them: a single Python thread uses every core, and the
    /// interpreter is crossed once per call rather than once per query.
    ///
    /// Args:
    ///     series: Series ids: a list or a numpy array (uint64 or int64), one per query.
    ///     start, end: None (unbounded), one timestamp for every query, or a
    ///         list or int64 array with one per query; [start, end) in ms.
    ///     order: "asc" or "desc".
    ///     limit: At most this many rows per query; None is all.
    ///
    /// Returns:
    ///     A list with (timestamps, values) of each query, in query order: an
    ///     int64 and a float32 numpy array, as query_raw() returns them.
    ///     Needs numpy (ImportError without it).
    ///
    /// Afterwards last_query_stats() holds the totals of the batch's queries,
    /// with the whole batch's time as elapsed_s; so does query_agg_many().
    ///
    /// Raises:
    ///     TsdbError: The lowest failing query's error; its index attribute is
    ///         that query's position, and every query below it succeeded.
    #[pyo3(signature = (series, start = None, end = None, *, order = "asc", limit = None, filter = None))]
    fn query_raw_many<'py>(
        &self,
        py: Python<'py>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let o = opts_ex(order, limit, false, filter, float32)?;
        let q = range_queries(series, start, end)?;
        let p = self.query(py, |d| d.query_points_many(&q, o))?;
        points_list(py, p)
    }

    /// Runs many aggregate queries at once, in parallel on every CPU.
    ///
    /// Args:
    ///     series: Series ids, one per query (a list, or a uint64 or int64 array).
    ///     start, end: As in query_raw_many().
    ///     interval_ms: Bucket length in ms: one for every query, or a list or
    ///         int64 array of one per query; 0 (the default) is one bucket for
    ///         the query's range.
    ///
    /// Returns:
    ///     BucketsMany: result[i] is the Buckets of query i; result.buckets
    ///     holds every bucket (numpy columns) and result.offsets where each
    ///     query's begin. Without numpy, columns and offsets are lists.
    ///
    /// Raises:
    ///     TsdbError: The lowest failing query's error; its index attribute is
    ///         that query's position, and every query below it succeeded.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = None))]
    fn query_agg_many(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        interval_ms: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<BucketsMany> {
        let q = agg_queries(series, start, end, interval_ms)?;
        let b = self.query(py, |d| d.query_agg_many(&q).map(many_cols))?;
        BucketsMany::new(py, b)
    }

    /// Runs many inserts at once, in parallel on every CPU.
    ///
    /// Each insert is all or nothing on its own. Inserts that share a series
    /// run one after another in list order, so where two write the same row,
    /// the later one in the list wins, as if they ran one at a time.
    ///
    /// Args:
    ///     batches: A list of (series, ts, values) tuples: series is one id or
    ///         a column of ids (one per row), ts int64 timestamps, values one
    ///         per timestamp. numpy arrays are copied once, without the GIL.
    ///     value_type: The type of every batch's values; None takes each
    ///         batch's from its series (the first row's for a column of ids),
    ///         as insert_series_values() does, converting the values to it
    ///         (float64 into a float32 series, a list into an int64 series).
    ///
    /// Raises:
    ///     TsdbError: The lowest failing insert's error; its index attribute is
    ///         that insert's position. Every insert below it was committed;
    ///         later ones may have been. Errors found before anything is
    ///         inserted name their entry too ("batch entry 3: ...", index 3),
    ///         and then nothing was: arguments that do not convert (TypeError,
    ///         ValueError), and without value_type a series that does not
    ///         exist (its type is looked up first).
    #[pyo3(signature = (batches, *, value_type = None))]
    fn insert_many(&self, py: Python<'_>, batches: &Bound<'_, PyAny>, value_type: Option<&str>) -> PyResult<()> {
        let b = inserts(batches, value_type.map(tsdb_client_python_common::value_type).transpose()?, |ids| {
            self.with(py, |d| Ok(ids.iter().map(|&id| d.series_type(id)).collect()))
        })?;
        self.with(py, |d| with_batches(&b, |b| d.insert_many(b)))
    }

    /// Makes every insert so far durable (syncs the WAL).
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |d| d.commit())
    }

    /// Writes the memtable into parts.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |d| d.flush())
    }

    /// Flushes, then merges every partition down to as few parts as it can.
    fn optimize(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |d| d.optimize())
    }

    /// Drops whole partitions that end at or before ts.
    fn drop_before(&self, py: Python<'_>, ts: i64) -> PyResult<()> {
        self.with(py, |d| d.drop_before(ts))
    }

    /// A read-only database: picks up what the writer published since the last refresh.
    fn refresh(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |d| d.refresh())
    }

    /// Returns the storage statistics.
    fn stats(&self, py: Python<'_>) -> PyResult<Stats> {
        self.with(py, |d| d.stats()).map(Stats::from)
    }

    /// Returns what the last query through this Db read (all zero before the first).
    ///
    /// After a batch call (query_raw_many, query_agg_many) the totals of its
    /// queries, with the whole batch's time as elapsed_s. With several
    /// threads querying, the query (or batch) that finished last.
    fn last_query_stats(&self, py: Python<'_>) -> PyResult<QueryStats> {
        self.with(py, |_| Ok(*self.last.lock().unwrap_or_else(|e| e.into_inner()))).map(QueryStats::from)
    }

    /// None while healthy; after a storage error that leaves it unknown what
    /// reached the disk, what failed (writes then fail until reopened).
    fn failed(&self, py: Python<'_>) -> PyResult<Option<String>> {
        self.with(py, |d| Ok(d.failed()))
    }

    /// As Client.series_stats(), in this process: the numbers computed from the granule index and the memtables.
    #[pyo3(signature = (series, *, resident = false, errors = "raise"))]
    fn series_stats<'py>(&self, py: Python<'py>, series: &Bound<'py, PyAny>, resident: bool, errors: &str) -> PyResult<Bound<'py, PyList>> {
        let q = stats::SeriesReq::new(series, resident, errors)?;
        let a = self.query(py, |d| q.run(&DbCalls(d)))?;
        q.finish(py, a)
    }

    /// As Client.tenant_stats(), in this process, for a user who may see everything: the caller counters are None.
    #[pyo3(signature = (prefixes = None, *, volumes = false, hot = 0, caller = false))]
    fn tenant_stats<'py>(&self, py: Python<'py>, prefixes: Option<Vec<String>>, volumes: bool, hot: u16, caller: bool) -> PyResult<Bound<'py, PyDict>> {
        let q = stats::TenantReq::new(prefixes, volumes, hot, caller)?;
        let t = self.query(py, |d| q.run(&DbCalls(d)))?;
        q.finish(py, t)
    }

    /// Sets the tenant list: a series belongs to the tenant with the longest prefix its name starts
    /// with, else to "(none)". Empty strings and duplicates are dropped.
    fn set_tenants(&self, py: Python<'_>, prefixes: Vec<String>) -> PyResult<()> {
        self.query(py, |d| {
            let v: Vec<&str> = prefixes.iter().map(String::as_str).collect();
            d.set_tenants(&v)
        })
    }

    /// Waits until the statistics sweeper has handled the parts listed before the call, for at most
    /// timeout_ms.
    ///
    /// Raises:
    ///     TsdbError: Time ran out (UNAVAILABLE).
    #[pyo3(signature = (timeout_ms = 30000))]
    fn stats_settle(&self, py: Python<'_>, timeout_ms: i32) -> PyResult<()> {
        self.query(py, |d| d.stats_settle(timeout_ms))
    }

    /// As Client.latest(), in this process.
    #[pyo3(signature = (series, end = None, *, with_nulls = false, threads = 0, errors = "raise", numpy = None))]
    fn latest(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        end: Option<&Bound<'_, PyAny>>,
        with_nulls: bool,
        threads: u16,
        errors: &str,
        numpy: Option<bool>,
    ) -> PyResult<Py<latest::LatestMany>> {
        let q = latest::LatestReq::new(series, false, end, with_nulls, threads, errors, numpy)?;
        let a = self.query(py, |d| q.run(&DbCalls(d)))?;
        q.finish(py, a)
    }

    /// As Client.latest_by_name(), in this process.
    #[pyo3(signature = (names, end = None, *, with_nulls = false, threads = 0, errors = "raise", numpy = None))]
    fn latest_by_name(
        &self,
        py: Python<'_>,
        names: &Bound<'_, PyAny>,
        end: Option<&Bound<'_, PyAny>>,
        with_nulls: bool,
        threads: u16,
        errors: &str,
        numpy: Option<bool>,
    ) -> PyResult<Py<latest::LatestMany>> {
        let q = latest::LatestReq::new(names, true, end, with_nulls, threads, errors, numpy)?;
        let a = self.query(py, |d| q.run(&DbCalls(d)))?;
        q.finish(py, a)
    }

    /// As Client.query_values_multi(), in this process.
    #[pyo3(signature = (series, start = None, end = None, *, order = "asc", limit = None, filter = None, threads = 0, max_rows = 0, errors = "raise", numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_values_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        numpy: Option<bool>,
    ) -> PyResult<Py<multi::Many>> {
        self.multi(
            py,
            multi::Req::new(multi::Kind::Values, series, start, end, order, limit, threads, max_rows, errors)?
                .filter(filter, |ids| self.types(py, ids))?
                .numpy(numpy),
        )
    }

    /// As Client.query_lttb_multi(), in this process.
    #[pyo3(signature = (series, threshold, start = None, end = None, *, order = "asc", limit = None, filter = None, threads = 0, max_rows = 0, errors = "raise", numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_lttb_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        threshold: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        numpy: Option<bool>,
    ) -> PyResult<Py<multi::Many>> {
        self.multi(
            py,
            multi::Req::new(multi::Kind::Lttb, series, start, end, order, limit, threads, max_rows, errors)?
                .filter(filter, |ids| self.types(py, ids))?
                .threshold(threshold)
                .numpy(numpy),
        )
    }

    /// Follows the change feed: calls ``callback(event)`` with every write of the
    /// selected series, in the order that decides last-write-wins within a volume,
    /// once a crash can no longer take the write back.
    ///
    /// Blocks until the callback returns False (or raises). The other calls
    /// of this Db work meanwhile, but close() raises ERR_INVALID: stop the feed first.
    /// The feed has to be on (feed_enable()).
    ///
    /// Store the last ``event.cursor`` of every volume, those of "position" events too (not of
    /// "end" events), with what the events were applied to, and pass them all in ``cursors`` to
    /// go on after a restart. What follows a stored position comes again, with the same numbers.
    /// That does no harm to a series with unique timestamps; for the others (see
    /// ``event.series_flags``) store the position in the same transaction as the rows.
    ///
    /// Events of kind "position" say how far everything has come: one per volume first of all,
    /// then about once a second those of the volumes that moved, and every volume's when
    /// nothing came for a second: a callback can stop there.
    ///
    /// Args:
    ///     callback: Called with a FeedEvent; return False to stop, anything else goes on.
    ///     series: The series ids wanted; None for those of ``select``.
    ///     select: Names wanted: "all", "prefix:P", "name:N" or "glob:G"; with neither,
    ///         every series.
    ///     volumes: The volumes to read; None for all, also those added later.
    ///     cursors: FeedCursor positions to go on from, at most one per volume. A volume
    ///         without one starts at now when there are none at all, else at its oldest event,
    ///         because it was not read yet.
    ///     from_oldest: Every volume without a cursor starts at the oldest event still kept.
    ///     numpy: As for query_values().
    ///
    /// Raises:
    ///     ValueError: ``series``, ``select`` or ``volumes`` is empty (leave it out for all).
    ///     TsdbError: Once every volume ended, the last one's status: ERR_FEED_GONE (events
    ///         after the position were removed already) and ERR_FEED_RESET (the position is
    ///         of another history) both mean: copy the volume again; ERR_INVALID without a
    ///         feed.
    #[pyo3(signature = (callback, *, series = None, select = None, volumes = None, cursors = None, from_oldest = false, replica_ok = false, slot = None, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn feed(
        &self,
        py: Python<'_>,
        callback: &Bound<'_, PyAny>,
        series: Option<&Bound<'_, PyAny>>,
        select: Option<Vec<String>>,
        volumes: Option<Vec<u32>>,
        cursors: Option<Vec<FeedCursor>>,
        from_oldest: bool,
        replica_ok: bool,
        slot: Option<String>,
        numpy: Option<bool>,
    ) -> PyResult<()> {
        let mut q = FeedReq::new(callback, series, select, volumes, cursors, from_oldest, replica_ok, numpy)?;
        let r = py.detach(|| {
            // counted before the database is borrowed: close() refuses from here on, so it never waits for a feed whose
            // callback may be what calls it
            let _feeding = Feeding::new(&self.feeds);
            self.with_detached(|d| match slot.as_deref() {
                Some(s) => q.run(|o, f| d.feed_slot(s, o, f)),
                None => q.run(|o, f| d.feed(o, f)),
            })
        });
        q.finish(r.map_err(|e| to_pyerr(py, e)))
    }

    /// The change feed of every volume: a list of dicts with ``volume``, ``on``, ``feed_id``,
    /// ``floor_event`` (every event up to it was removed), ``last_event`` (the newest on
    /// disk: how far behind a consumer is), ``retention_s``, ``min_free_pct``, ``max_bytes``,
    /// ``retained_segments`` and ``retained_bytes``.
    fn feed_info<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let v = self.with(py, te::Db::feed_info)?;
        feed::info_list(py, &v)
    }

    /// Creates (or with ``reset=True``, resets) a durable change-feed slot (F4).
    #[pyo3(signature = (name, *, owner = None, volumes = None, max_age_s = 0, max_bytes = 0, reset = false, from_oldest = false))]
    #[allow(clippy::too_many_arguments)]
    fn feed_slot_create(
        &self,
        py: Python<'_>,
        name: &str,
        owner: Option<&str>,
        volumes: Option<Vec<u32>>,
        max_age_s: i64,
        max_bytes: u64,
        reset: bool,
        from_oldest: bool,
    ) -> PyResult<Vec<FeedCursor>> {
        if !reset && matches!(volumes.as_deref(), Some([])) {
            return Err(PyValueError::new_err("volumes must not be empty (None is all volumes)"));
        }
        let flags = (if volumes.is_none() { tc::FEED_SLOT_ALL_VOLUMES } else { 0 })
            | (if reset { tc::FEED_SLOT_RESET } else { 0 })
            | (if from_oldest { tc::FEED_SLOT_FROM_OLDEST } else { 0 });
        let spec = tc::FeedSlotSpec { name, owner, volumes: volumes.as_deref(), max_age_s, max_bytes };
        let v = self.with(py, |d| d.feed_slot_create(&spec, flags))?;
        Ok(v.into_iter().map(FeedCursor::from_inner).collect())
    }

    /// Advances durable change-feed slot ``name`` on ``cursors`` (F4).
    #[pyo3(signature = (name, cursors, *, resynced = false))]
    fn feed_advance(&self, py: Python<'_>, name: &str, cursors: Vec<FeedCursor>, resynced: bool) -> PyResult<()> {
        let raw: Vec<tc::FeedCursor> = cursors.into_iter().map(FeedCursor::into_inner).collect();
        let flags = if resynced { tc::FEED_SLOT_RESYNCED } else { 0 };
        self.with(py, |d| d.feed_slot_advance(name, &raw, flags))
    }

    /// Drops durable change-feed slot ``name`` (F4).
    fn feed_slot_drop(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        self.with(py, |d| d.feed_slot_drop(name))
    }

    /// Lists all durable change-feed slots (F4).
    fn feed_slot_list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let v = self.with(py, te::Db::feed_slot_list)?;
        feed::slot_list(py, &v)
    }

    /// Turns the change feed on for this database, for good: the log of every write is kept,
    /// and a release without the feed no longer opens the database. Calling it again changes
    /// the limits.
    ///
    /// Args:
    ///     retention_s: How long events are kept, seconds; 0 for the default, 24 hours.
    ///     max_bytes: How many bytes are kept per volume; 0 for the default, 64 GiB.
    ///     min_free_pct: Below this share of free disk space the oldest events go whatever
    ///         their age; 0 for the default, 10.
    #[pyo3(signature = (*, retention_s = 0, max_bytes = 0, min_free_pct = 0))]
    fn feed_enable(&self, py: Python<'_>, retention_s: u32, max_bytes: u64, min_free_pct: u32) -> PyResult<()> {
        self.with(py, |d| d.feed_enable(te::FeedKeep { retention_s, max_bytes, min_free_pct }))
    }

    /// Turns the change feed off and deletes what it kept.
    fn feed_disable(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, te::Db::feed_disable)
    }

    /// As Client.query_resample_multi(), in this process.
    #[pyo3(signature = (series, start, end, step_ms, *, method = "previous", max_gap_ms = 0, order = "asc", limit = None, threads = 0, max_rows = 0, errors = "raise", approximate = false, numpy = None))]
    #[allow(clippy::too_many_arguments)]
    fn query_resample_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: &Bound<'_, PyAny>,
        end: &Bound<'_, PyAny>,
        step_ms: i64,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        approximate: bool,
        numpy: Option<bool>,
    ) -> PyResult<Py<multi::Many>> {
        self.multi(
            py,
            multi::Req::new(
                multi::Kind::Resample,
                series,
                Some(start),
                Some(end),
                order,
                limit,
                threads,
                max_rows,
                errors,
            )?
            .resample(step_ms, method, max_gap_ms, approximate)?
            .numpy(numpy),
        )
    }

    /// As Client.query_buckets_multi(), in this process.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = None, *, unit = None, count = 1,
                        timezone = None, bounds = None, order = "asc", limit = None, filter = None, threads = 0, max_rows = 0, errors = "raise", approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_buckets_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        interval_ms: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        approximate: bool,
    ) -> PyResult<Py<multi::Many>> {
        let q = multi::Req::new(multi::Kind::Buckets, series, start, end, order, limit, threads, max_rows, errors)?
            .filter(filter, |ids| self.types(py, ids))?
            .approximate(approximate);
        self.multi(py, q.buckets(interval_ms, unit, count, timezone, bounds)?)
    }

    /// As Client.query_spread_multi(), in this process.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = None, *, unit = None, count = 1,
                        timezone = None, bounds = None, order = "asc", limit = None, filter = None, threads = 0, max_rows = 0, errors = "raise", approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_spread_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        interval_ms: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        approximate: bool,
    ) -> PyResult<Py<multi::Many>> {
        let q = multi::Req::new(multi::Kind::Spread, series, start, end, order, limit, threads, max_rows, errors)?
            .filter(filter, |ids| self.types(py, ids))?
            .approximate(approximate);
        self.multi(py, q.buckets(interval_ms, unit, count, timezone, bounds)?)
    }

    /// As Client.query_first_last_multi(), in this process.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = None, *, unit = None, count = 1,
                        timezone = None, bounds = None, order = "asc", limit = None, filter = None, threads = 0, max_rows = 0, errors = "raise", approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_first_last_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        interval_ms: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        order: &str,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        approximate: bool,
    ) -> PyResult<Py<multi::Many>> {
        let q = multi::Req::new(multi::Kind::FirstLast, series, start, end, order, limit, threads, max_rows, errors)?
            .filter(filter, |ids| self.types(py, ids))?
            .approximate(approximate);
        self.multi(py, q.buckets(interval_ms, unit, count, timezone, bounds)?)
    }

    /// As Client.query_twa_multi(), in this process.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = None, *, unit = None, count = 1,
                        timezone = None, bounds = None, method = "step", max_gap_ms = 0, order = "asc", limit = None, threads = 0, max_rows = 0, errors = "raise", approximate = false))]
    #[allow(clippy::too_many_arguments)]
    fn query_twa_multi(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        interval_ms: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        method: &str,
        max_gap_ms: i64,
        order: &str,
        limit: Option<u64>,
        threads: u16,
        max_rows: u64,
        errors: &str,
        approximate: bool,
    ) -> PyResult<Py<multi::Many>> {
        let q = multi::Req::new(multi::Kind::Twa, series, start, end, order, limit, threads, max_rows, errors)?
            .approximate(approximate);
        self.multi(py, q.buckets(interval_ms, unit, count, timezone, bounds)?.twa(method, max_gap_ms)?)
    }
}
