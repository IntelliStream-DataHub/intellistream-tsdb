// SPDX-License-Identifier: Apache-2.0
//! `tsdb_client.ClusterClient`: cluster-aware smart-routing client with background topology refresh,
//! per-node connection pooling, automatic reconnect, and TLS/mTLS/SNI support.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::RwLock;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};

use ::tsdb_client as tc;
use tc::{ColumnRef, ValueType};

use crate::{
    Buckets, LossyBound, LossyConfig, LossyRule, SeriesFilter, SummaryPolicy, SummaryRule, TwaBuckets, Types, buckets,
    closed, column_to_py, connect_options_full, float32, group, need, numpy_module, opts_ex, parse_duration_ms,
    parse_filter_config, parse_lossy_selector, parse_timestamp_ms, points_to_py, range, resample_opts, retry_budget,
    rows_to_py, seconds, seen, series_column, to_pyerr, topology_dict, ts_column, ts_to_py, twa_opts,
    validate_window_args, value_type, values_column,
};

/// Thread-safe, cluster-aware smart-routing client with background topology refresh and automatic reconnect.
///
/// Routes requests directly to each volume's owning leader using cached `TOPOLOGY` state and per-node
/// connection pools. Refreshes topology in the background periodically (`topology_refresh_s`) and reactively
/// on any `MOVED`, `UNAVAILABLE`, or disconnect. Releases the GIL during all network operations.
#[pyclass(module = "tsdb_client")]
pub(crate) struct ClusterClient {
    cluster: RwLock<Option<tc::ClusterClient>>,
    seeds: String,
    types: RwLock<HashMap<u64, ValueType>>,
}

impl ClusterClient {
    fn with<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        T: Send,
        F: FnOnce(&tc::ClusterClient) -> tc::Result<T> + Send,
    {
        py.detach(|| f(self.cluster.read().unwrap_or_else(|e| e.into_inner()).as_ref().ok_or_else(closed)?))
            .map_err(|e| to_pyerr(py, e))
    }

    fn cached_type(&self, py: Python<'_>, id: u64) -> PyResult<ValueType> {
        self.with(py, |c| self.type_on(c, id))
    }

    fn type_on(&self, c: &tc::ClusterClient, id: u64) -> tc::Result<ValueType> {
        if let Some(&t) = self.types.read().unwrap_or_else(|e| e.into_inner()).get(&id) {
            return Ok(t);
        }
        let t = c.series_type(id)?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, t);
        Ok(t)
    }

    /// For value_filter().
    fn types(&self, py: Python<'_>, ids: &[u64]) -> PyResult<Types> {
        self.with(py, |c| ids.iter().map(|&id| seen(self.type_on(c, id))).collect())
    }
}

#[pymethods]
impl ClusterClient {
    #[new]
    #[pyo3(signature = (
        nodes,
        *,
        connections_per_node = 4,
        topology_refresh_s = 30.0,
        timeout = None,
        user = None,
        password = None,
        password_file = None,
        require_auth = false,
        retry = 30.0,
        compression = tc::DEFAULT_COMPRESSION,
        tls = false,
        ca_file = None,
        ca_pem = None,
        cert_file = None,
        key_file = None,
        cert_pem = None,
        key_pem = None,
        sni_host = None,
        tls_verify = true,
        tls_insecure = false,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        nodes: &str,
        connections_per_node: usize,
        topology_refresh_s: f64,
        timeout: Option<f64>,
        user: Option<String>,
        password: Option<String>,
        password_file: Option<PathBuf>,
        require_auth: bool,
        retry: f64,
        compression: i32,
        tls: bool,
        ca_file: Option<PathBuf>,
        ca_pem: Option<Vec<u8>>,
        cert_file: Option<PathBuf>,
        key_file: Option<PathBuf>,
        cert_pem: Option<Vec<u8>>,
        key_pem: Option<Vec<u8>>,
        sni_host: Option<String>,
        tls_verify: bool,
        tls_insecure: bool,
    ) -> PyResult<Self> {
        if connections_per_node == 0 {
            return Err(PyValueError::new_err("connections_per_node must be at least 1"));
        }
        let refresh = if topology_refresh_s == 0.0 {
            Duration::ZERO
        } else {
            seconds(Some(topology_refresh_s))
                .map_err(|_| PyValueError::new_err("topology_refresh_s must be >= 0 and finite"))?
                .unwrap_or(Duration::ZERO)
        };
        let retry = retry_budget(retry)?;
        let conn_opts = connect_options_full(
            timeout,
            user,
            password,
            password_file,
            require_auth,
            tls,
            ca_file,
            ca_pem,
            cert_file,
            key_file,
            cert_pem,
            key_pem,
            sni_host,
            tls_verify,
            tls_insecure,
            true,
            None,
            None,
            None,
        )?;
        let copts = tc::ClusterOptions::new()
            .connect(conn_opts)
            .connections_per_node(connections_per_node)
            .topology_refresh(refresh)
            .compression(compression)
            .retry(retry);
        let seeds = nodes.to_string();
        let cluster = py.detach(|| tc::ClusterClient::connect(&seeds, copts)).map_err(|e| match e {
            tc::Error::InvalidArgument(m) => PyValueError::new_err(m),
            e => to_pyerr(py, e),
        })?;
        Ok(ClusterClient {
            cluster: RwLock::new(Some(cluster)),
            seeds,
            types: RwLock::default(),
        })
    }

    /// Stops the background topology refresh thread and closes all pooled connections.
    fn close(&self, py: Python<'_>) {
        py.detach(|| {
            if let Some(c) = self.cluster.write().unwrap_or_else(|e| e.into_inner()).take() {
                c.close();
            }
        });
    }

    /// Returns the cluster client itself, to use in a with statement.
    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Closes the cluster client at the end of a with block.
    #[pyo3(signature = (*_args))]
    fn __exit__(&self, py: Python<'_>, _args: &Bound<'_, PyTuple>) -> bool {
        self.close(py);
        false
    }

    fn __repr__(&self) -> String {
        format!("ClusterClient({:?})", self.seeds)
    }

    /// Returns the cached cluster topology dict without issuing a network request.
    fn topology<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let t = self.with(py, |c| Ok(c.topology()))?;
        topology_dict(py, &t)
    }

    /// Forces an immediate topology refresh from the cluster and returns the updated topology dict.
    fn refresh_topology<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let t = self.with(py, tc::ClusterClient::refresh_topology)?;
        topology_dict(py, &t)
    }

    /// Current cached topology generation number.
    #[getter]
    fn topology_generation(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |c| Ok(c.topology_generation()))
    }

    /// Number of completed topology refreshes since connect (initial + periodic + reactive).
    #[getter]
    fn refresh_count(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |c| Ok(c.refresh_count()))
    }

    /// Returns the cached leader node address for `series`, or None if unknown.
    fn route_for_series(&self, py: Python<'_>, series: u64) -> PyResult<Option<String>> {
        self.with(py, |c| Ok(c.route_for_series(series)))
    }

    /// Returns the cached leader node address for `volume`, or None if unknown.
    fn route_for_volume(&self, py: Python<'_>, volume: u16) -> PyResult<Option<String>> {
        self.with(py, |c| Ok(c.route_for_volume(volume)))
    }

    /// Creates or looks up a float32 series.
    fn series(&self, py: Python<'_>, name: &str) -> PyResult<u64> {
        let id = self.with(py, |c| c.series(name))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ValueType::Float32);
        Ok(id)
    }

    /// Looks up an existing series by name.
    fn series_lookup(&self, py: Python<'_>, name: &str) -> PyResult<u64> {
        self.with(py, |c| c.series_lookup(name))
    }

    /// Creates or looks up a float32 series in volume `path`, routed directly to its leader.
    fn series_at(&self, py: Python<'_>, name: &str, path: &str) -> PyResult<u64> {
        let id = self.with(py, |c| c.series_at(name, path))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ValueType::Float32);
        Ok(id)
    }

    /// Creates or looks up a typed series, routed directly to its volume leader if `path` is known.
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
        let id = self.with(py, |c| c.series_create_ex(name, ty, path, flags))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ty);
        Ok(id)
    }

    /// Returns the name of `series`, routed directly to its volume leader.
    fn series_name(&self, py: Python<'_>, series: u64) -> PyResult<String> {
        self.with(py, |c| c.series_name(series))
    }

    /// Returns the value type name of `series`.
    fn series_type(&self, py: Python<'_>, series: u64) -> PyResult<&'static str> {
        Ok(self.cached_type(py, series)?.name())
    }

    /// Returns the immutable series flags of `series`, routed directly to its volume leader.
    fn series_flags(&self, py: Python<'_>, series: u64) -> PyResult<u32> {
        self.with(py, |c| c.series_flags(series))
    }

    /// Lists series matching `prefix` on a cluster node.
    #[pyo3(signature = (prefix = "", limit = 0, cursor = 0))]
    fn series_list<'py>(
        &self,
        py: Python<'py>,
        prefix: &str,
        limit: u32,
        cursor: u64,
    ) -> PyResult<Bound<'py, PyDict>> {
        let page = self.with(py, |c| c.series_list(prefix, limit, cursor))?;
        crate::series_list_dict(py, &page)
    }

    /// Creates or opens a fast persistent counter series ("counter").
    #[pyo3(signature = (name, path = None))]
    fn counter_create(&self, py: Python<'_>, name: &str, path: Option<&str>) -> PyResult<u64> {
        let id = self.with(py, |c| c.counter_create(name, path))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ValueType::Counter);
        Ok(id)
    }

    /// Adds `delta` (default 1) to counter `series` at timestamp `ts`, routed to its volume leader.
    #[pyo3(signature = (series, ts, delta = 1))]
    fn counter_add(&self, py: Python<'_>, series: u64, ts: i64, delta: i64) -> PyResult<()> {
        self.with(py, |c| c.counter_add(series, ts, delta))
    }

    /// Increments counter `series` by +1 at timestamp `ts`, routed to its volume leader.
    fn counter_increment(&self, py: Python<'_>, series: u64, ts: i64) -> PyResult<()> {
        self.with(py, |c| c.counter_increment(series, ts))
    }

    /// Adds a batch of `deltas` to counter `series` at timestamps `ts`, routed to its volume leader.
    fn counter_add_batch(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        deltas: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let deltas = ts_column(deltas)?;
        self.with(py, |c| c.counter_add_batch(series, &ts.snap(), &deltas.snap()))
    }

    /// Returns the clamped int64 range total of counter `series` in `[start, end)`, or 0 if empty.
    #[pyo3(signature = (series, start = None, end = None))]
    fn counter_total(&self, py: Python<'_>, series: u64, start: Option<i64>, end: Option<i64>) -> PyResult<i64> {
        self.with(py, |c| c.counter_total(series, range(start, end)))
    }

    /// Inserts rows into one series, routed directly to its volume leader.
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert_series(
        &self,
        py: Python<'_>,
        series: u64,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let ty = match value_type {
            Some(t) => self::value_type(t)?,
            None => self.cached_type(py, series)?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |c| {
            let (ts, col) = (ts.snap(), col.snap());
            c.insert_series_values(series, &ts, ColumnRef::from(&col))
        })
    }

    /// Inserts rows into many series, automatically grouping multi-volume rows by volume leader (not atomic across volumes).
    #[pyo3(signature = (series, ts, values, *, value_type = None))]
    fn insert(
        &self,
        py: Python<'_>,
        series: &Bound<'_, PyAny>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let sids = series_column(series)?;
        let ty = match (value_type, sids.first()) {
            (Some(t), _) => self::value_type(t)?,
            (None, Some(id)) => self.cached_type(py, id)?,
            (None, None) => ValueType::Float32,
        };
        let col = values_column(values, ty)?;
        self.with(py, |c| {
            let (ts, col, sids) = (ts.snap(), col.snap(), sids.snap());
            c.insert_values(&sids, &ts, ColumnRef::from(&col))
        })
    }

    /// Queries float32 rows directly from `series`'s volume leader.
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
        let p = self.with(py, |c| c.query_points(series, range(start, end), o))?;
        points_to_py(py, p, numpy)
    }

    /// Queries typed rows (with nulls) directly from `series`'s volume leader.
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
        let rows = self.with(py, |c| c.query_rows(series, range(start, end), o))?;
        let np = numpy_module(py, numpy)?;
        PyTuple::new(py, [ts_to_py(py, np, rows.ts)?, column_to_py(py, np, rows.values)?])
    }

    /// Queries aggregated buckets directly from `series`'s volume leader.
    #[pyo3(signature = (series, start = None, end = None, interval_ms = 0))]
    fn query_agg(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<i64>,
        end: Option<i64>,
        interval_ms: i64,
    ) -> PyResult<Buckets> {
        self.with(py, |c| c.query_agg(series, range(start, end), interval_ms).map(buckets))
    }

    /// Readable time-weighted average query routed directly to `series`'s volume leader.
    #[pyo3(signature = (
        series,
        *,
        start = None,
        end = None,
        every = None,
        unit = None,
        count = 1,
        timezone = None,
        bounds = None,
        interpolation = "step",
        max_gap = None,
        newest_first = false,
        limit = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn time_weighted_average(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        every: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        interpolation: &str,
        max_gap: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
    ) -> PyResult<TwaBuckets> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        validate_window_args(every, unit, count, timezone, bounds)?;
        let gap_ms = parse_duration_ms(max_gap, "max_gap")?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = twa_opts(interpolation, gap_ms, order, limit)?;
        let r = range(start_ms, end_ms);
        if let Some(b) = bounds {
            let b = ts_column(b)?;
            return self.with(py, |c| c.query_twa_bounds(series, r, &b.snap(), o).map(TwaBuckets::from));
        }
        if unit.is_some() {
            let g = group(unit, count, timezone)?;
            return self.with(py, |c| c.query_twa_group(series, r, g.as_ref(), o).map(TwaBuckets::from));
        }
        let interval_ms = parse_duration_ms(every, "every")?;
        self.with(py, |c| c.query_twa(series, r, interval_ms, o).map(TwaBuckets::from))
    }

    /// Readable aggregate query routed directly to `series`'s volume leader.
    #[pyo3(signature = (
        series,
        *,
        start = None,
        end = None,
        every = None,
        unit = None,
        count = 1,
        timezone = None,
        bounds = None,
        newest_first = false,
        limit = None,
        filter = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn aggregate(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        every: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Buckets> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        validate_window_args(every, unit, count, timezone, bounds)?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let r = range(start_ms, end_ms);
        if let Some(b) = bounds {
            let b = ts_column(b)?;
            return self.with(py, |c| c.query_bounds(series, r, &b.snap(), o).map(buckets));
        }
        if unit.is_some() {
            let g = group(unit, count, timezone)?;
            return self.with(py, |c| c.query_group(series, r, g.as_ref(), o).map(buckets));
        }
        let interval_ms = parse_duration_ms(every, "every")?;
        self.with(py, |c| c.query_agg_ex(series, r, interval_ms, o).map(buckets))
    }

    /// Readable spread query routed directly to `series`'s volume leader.
    #[pyo3(signature = (
        series,
        *,
        start = None,
        end = None,
        every = None,
        unit = None,
        count = 1,
        timezone = None,
        bounds = None,
        newest_first = false,
        limit = None,
        filter = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn spread(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        every: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Buckets> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        validate_window_args(every, unit, count, timezone, bounds)?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let r = range(start_ms, end_ms);
        if let Some(b) = bounds {
            let b = ts_column(b)?;
            return self.with(py, |c| c.query_spread_bounds(series, r, &b.snap(), o).map(Buckets::from));
        }
        if unit.is_some() {
            let g = group(unit, count, timezone)?;
            return self.with(py, |c| c.query_spread_group(series, r, g.as_ref(), o).map(Buckets::from));
        }
        let interval_ms = parse_duration_ms(every, "every")?;
        self.with(py, |c| c.query_spread(series, r, interval_ms, o).map(Buckets::from))
    }

    /// Readable first and last values per bucket (candles, a counter's change):
    /// see query_first_last(). Accepts ``datetime``/``timedelta`` or ms.
    #[pyo3(signature = (
        series,
        *,
        start = None,
        end = None,
        every = None,
        unit = None,
        count = 1,
        timezone = None,
        bounds = None,
        newest_first = false,
        limit = None,
        filter = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn first_last(
        &self,
        py: Python<'_>,
        series: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        every: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
        count: u32,
        timezone: Option<&Bound<'_, PyAny>>,
        bounds: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Buckets> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        validate_window_args(every, unit, count, timezone, bounds)?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let r = range(start_ms, end_ms);
        if let Some(b) = bounds {
            let b = ts_column(b)?;
            return self.with(py, |c| c.query_first_last_bounds(series, r, &b.snap(), o).map(Buckets::from));
        }
        if unit.is_some() {
            let g = group(unit, count, timezone)?;
            return self.with(py, |c| c.query_first_last_group(series, r, g.as_ref(), o).map(Buckets::from));
        }
        let interval_ms = parse_duration_ms(every, "every")?;
        self.with(py, |c| c.query_first_last(series, r, interval_ms, o).map(Buckets::from))
    }

    /// Readable LTTB downsampling query routed directly to `series`'s volume leader.
    #[pyo3(signature = (
        series,
        *,
        max_points = 1000,
        start = None,
        end = None,
        newest_first = false,
        limit = None,
        filter = None,
        numpy = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn downsample<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        max_points: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let rows = self.with(py, |c| c.query_lttb(series, range(start_ms, end_ms), max_points, o))?;
        rows_to_py(py, rows, numpy)
    }

    /// Readable resampling onto a regular grid (see query_resample()), accepting
    /// ``datetime``/``timedelta`` or ms: ``every`` is the distance between the rows.
    #[pyo3(signature = (
        series,
        *,
        every,
        start,
        end,
        method = "previous",
        max_gap = None,
        newest_first = false,
        limit = None,
        numpy = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn resample<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        every: &Bound<'_, PyAny>,
        start: &Bound<'_, PyAny>,
        end: &Bound<'_, PyAny>,
        method: &str,
        max_gap: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let start_ms = need(parse_timestamp_ms(Some(start), "start")?, "start")?;
        let end_ms = need(parse_timestamp_ms(Some(end), "end")?, "end")?;
        let step_ms = parse_duration_ms(Some(every), "every")?;
        let gap_ms = parse_duration_ms(max_gap, "max_gap")?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = resample_opts(method, gap_ms, order, limit, false)?;
        let rows = self.with(py, |c| c.query_resample(series, start_ms..end_ms, step_ms, o))?;
        rows_to_py(py, rows, numpy)
    }

    /// Readable raw points query routed directly to `series`'s volume leader.
    #[pyo3(signature = (
        series,
        *,
        start = None,
        end = None,
        newest_first = false,
        limit = None,
        filter = None,
        typed = true,
        numpy = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn points<'py>(
        &self,
        py: Python<'py>,
        series: u64,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        newest_first: bool,
        limit: Option<u64>,
        filter: Option<&Bound<'_, PyAny>>,
        typed: bool,
        numpy: Option<bool>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let start_ms = parse_timestamp_ms(start, "start")?;
        let end_ms = parse_timestamp_ms(end, "end")?;
        let order = if newest_first { "desc" } else { "asc" };
        let o = opts_ex(order, limit, false, filter, || self.types(py, &[series]))?;
        let r = range(start_ms, end_ms);
        if typed {
            let rows = self.with(py, |c| c.query_rows(series, r, o))?;
            rows_to_py(py, rows, numpy)
        } else {
            let p = self.with(py, |c| c.query_points(series, r, o))?;
            points_to_py(py, p, numpy)
        }
    }

    /// Deletes `[start, end)` from `series`, routed directly to its volume leader.
    #[pyo3(signature = (series, start = None, end = None))]
    fn delete_range(&self, py: Python<'_>, series: u64, start: Option<i64>, end: Option<i64>) -> PyResult<()> {
        self.with(py, |c| c.delete_range(series, range(start, end)))
    }

    /// Sets retention on `series`, routed directly to its volume leader.
    fn set_retention(&self, py: Python<'_>, series: u64, limit_ms: i64) -> PyResult<()> {
        self.with(py, |c| c.set_retention(series, limit_ms))
    }

    /// Sets persistent default retention for all existing and future series across the cluster.
    fn set_retention_all(&self, py: Python<'_>, limit_ms: i64) -> PyResult<()> {
        self.with(py, |c| c.set_retention_all(limit_ms))
    }

    /// Sets retention on a list of specified series, grouped by volume.
    fn set_retention_multi(&self, py: Python<'_>, series: Vec<u64>, limit_ms: i64) -> PyResult<()> {
        self.with(py, |c| c.set_retention_multi(&series, limit_ms))
    }

    /// Gets retention on `series`, routed directly to its volume leader.
    fn retention(&self, py: Python<'_>, series: u64) -> PyResult<i64> {
        self.with(py, |c| c.retention(series))
    }

    /// Creates a series with opt-in lossy compression, routed to `path`'s leader (protocol 17).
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
        let id = self.with(py, |c| c.create_lossy_series(name, ty, path, flags, &cfg))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ty);
        Ok(id)
    }

    /// Creates a series atomically with a full timestamp-ordered lossy history, routed to `path`'s leader (protocol 17).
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
        let id = self.with(py, |c| c.create_lossy_series_history(name, ty, path, flags, &hist))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ty);
        Ok(id)
    }

    /// Changes an existing float series' lossy setting, routed to its volume leader (protocol 17).
    fn set_lossy(&self, py: Python<'_>, series: u64, lossy: &LossyConfig) -> PyResult<i64> {
        let cfg = lossy.inner;
        self.with(py, |c| c.set_lossy(series, &cfg))
    }

    /// Creates a float32/float64 series declaring a client-side deadband or swinging-door filter,
    /// routed to `path`'s leader (protocol 17).
    #[pyo3(signature = (name, value_type, filter, path=None, unique_ts=false))]
    fn create_series_filtered(
        &self,
        py: Python<'_>,
        name: &str,
        value_type: &str,
        filter: &LossyConfig,
        path: Option<&str>,
        unique_ts: bool,
    ) -> PyResult<u64> {
        let ty = self::value_type(value_type)?;
        let flags = if unique_ts { tc::SERIES_UNIQUE_TS } else { 0 };
        let cfg = parse_filter_config(filter)?;
        let id = self.with(py, |c| c.create_series_filtered(name, ty, path, flags, &cfg))?;
        self.types.write().unwrap_or_else(|e| e.into_inner()).insert(id, ty);
        Ok(id)
    }

    /// Declares a client-side deadband or swinging-door filter on an existing float series,
    /// routed to its volume leader (protocol 17). Returns durable effective_from_ts.
    fn declare_filter(&self, py: Python<'_>, series: u64, config: &LossyConfig) -> PyResult<i64> {
        let cfg = parse_filter_config(config)?;
        self.with(py, |c| c.declare_filter(series, &cfg))
    }

    /// Filters a float32/float64 sequence through `filter` (optionally flushing the pending
    /// swinging-door sample at the end) and inserts the kept rows into `series`. Returns the row count sent.
    #[pyo3(signature = (series, filter, ts, values, *, value_type = None, flush = false))]
    fn insert_series_filtered(
        &self,
        py: Python<'_>,
        series: u64,
        filter: &SeriesFilter,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: Option<&str>,
        flush: bool,
    ) -> PyResult<usize> {
        let ts = ts_column(ts)?;
        let ty = match value_type {
            Some(t) => self::value_type(t)?,
            None => self.cached_type(py, series)?,
        };
        let col = values_column(values, ty)?;
        let (ts_snap, col_snap) = (ts.snap(), col.snap());
        filter
            .with_staged(py, |staged| {
                let (out_ts, out_col) = staged.filter_column(&ts_snap, ColumnRef::from(&col_snap), flush)?;
                if !out_ts.is_empty() {
                    let g = self.cluster.read().unwrap_or_else(|e| e.into_inner());
                    let c = g.as_ref().ok_or_else(closed)?;
                    c.insert_series_values(series, &out_ts, &out_col)?;
                }
                Ok(out_ts.len())
            })
            .map_err(|e| to_pyerr(py, e))
    }

    /// Changes the lossy setting of multiple series across cluster volumes (protocol 17, W14).
    fn set_lossy_multi(&self, py: Python<'_>, series: Vec<u64>, lossy: &LossyConfig) -> PyResult<Vec<i64>> {
        let cfg = lossy.inner;
        self.with(py, |c| c.set_lossy_multi(&series, &cfg))
    }

    /// Gets the active lossy configuration of `series` (protocol 17).
    fn series_lossy(&self, py: Python<'_>, series: u64) -> PyResult<LossyConfig> {
        self.with(py, |c| c.series_lossy(series)).map(LossyConfig::from)
    }

    /// Gets the full lossy setting history of `series` (protocol 17).
    fn series_lossy_history(&self, py: Python<'_>, series: u64) -> PyResult<Vec<LossyConfig>> {
        self.with(py, |c| c.series_lossy_history(series))
            .map(|v| v.into_iter().map(LossyConfig::from).collect())
    }

    /// Gets the conservative error bound for `series` over `[start, end)` (protocol 17).
    fn series_lossy_bound(&self, py: Python<'_>, series: u64, start: i64, end: i64) -> PyResult<LossyBound> {
        self.with(py, |c| c.series_lossy_bound(series, start..end))
            .map(LossyBound::from)
    }

    /// Adds a rule-based lossy default (protocol 17).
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
        self.with(py, |c| c.lossy_rule_add(volume, &sel, &cfg, flags))
    }

    /// Drops an active lossy rule by id on `volume` (protocol 17).
    #[pyo3(signature = (rule_id, *, volume=0))]
    fn lossy_rule_drop(&self, py: Python<'_>, rule_id: u64, volume: u32) -> PyResult<()> {
        self.with(py, |c| c.lossy_rule_drop(volume, rule_id))
    }

    /// Lists active lossy rules on `volume` (default: all volumes) (protocol 17).
    #[pyo3(signature = (volume=tc::LOSSY_RULE_ALL_VOLUMES))]
    fn lossy_rule_list(&self, py: Python<'_>, volume: u32) -> PyResult<Vec<LossyRule>> {
        self.with(py, |c| c.lossy_rule_list(volume))
            .map(|v| v.into_iter().map(LossyRule::from).collect())
    }

    /// Sets or disables the age-based summary policy of `series`, routed to its volume leader (protocol 17).
    fn series_set_summary(&self, py: Python<'_>, series: u64, policy: &SummaryPolicy) -> PyResult<()> {
        let p = policy.inner;
        self.with(py, |c| c.series_set_summary(series, &p))
    }

    /// Returns the active age-based summary policy of `series`, routed to its volume leader (protocol 17).
    fn series_summary(&self, py: Python<'_>, series: u64) -> PyResult<SummaryPolicy> {
        self.with(py, |c| c.series_summary(series)).map(SummaryPolicy::from)
    }

    /// Adds a rule-based age summary policy (`all`, `prefix:...`, `name:...`, or `glob:...`) (protocol 17).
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
        self.with(py, |c| c.summary_rule_add(volume, &sel, &p, flags))
    }

    /// Drops an active summary rule by id on `volume` (protocol 17).
    #[pyo3(signature = (rule_id, *, volume=0))]
    fn summary_rule_drop(&self, py: Python<'_>, rule_id: u64, volume: u32) -> PyResult<()> {
        self.with(py, |c| c.summary_rule_drop(volume, rule_id))
    }

    /// Lists active summary rules on `volume` (default: all volumes) (protocol 17).
    #[pyo3(signature = (volume=tc::LOSSY_RULE_ALL_VOLUMES))]
    fn summary_rule_list(&self, py: Python<'_>, volume: u32) -> PyResult<Vec<SummaryRule>> {
        self.with(py, |c| c.summary_rule_list(volume))
            .map(|v| v.into_iter().map(SummaryRule::from).collect())
    }

    /// Inserts typed values into one series bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17).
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
            None => self.cached_type(py, series)?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |c| c.insert_series_values_ex(series, &ts.snap(), &col.snap(), tc::WRITE_EXACT))
    }

    /// Replaces `[start, end)` bypassing lossy rounding (TSDB_WRITE_EXACT, protocol 17).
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
            None => self.cached_type(py, series)?,
        };
        let col = values_column(values, ty)?;
        self.with(py, |c| {
            c.replace_range_ex(series, start..end, &ts.snap(), &col.snap(), tc::WRITE_EXACT)
        })
    }
}
