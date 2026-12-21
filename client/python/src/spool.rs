// SPDX-License-Identifier: Apache-2.0
//! `tsdb_client.Spool`: opt-in store-and-forward offline write queue backed by a bounded in-memory ring
//! and a CRC32C-framed local disk spool directory.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use ::tsdb_client as tc;
use tc::ColumnRef;

use crate::{
    LossyConfig, closed, connect_options_full, parse_filter_config, retry_budget, seconds, to_pyerr, ts_column,
    value_type, values_column,
};

/// Opt-in store-and-forward offline write queue (`spool`) backed by a bounded in-memory ring and a
/// CRC32C-framed local disk spool directory.
///
/// Writes append without blocking on the network and spill in FIFO order to `spool_dir`, then drain in order
/// on reconnect (resolving series names on every fresh connection without relying on stale session state).
/// Releases the GIL during all disk/blocking/network operations.
#[pyclass(module = "tsdb_client")]
pub(crate) struct Spool {
    spool: Mutex<Option<Arc<tc::Spool>>>,
    nodes: String,
    spool_dir: PathBuf,
}

impl Spool {
    fn get_spool(&self) -> tc::Result<Arc<tc::Spool>> {
        self.spool.lock().unwrap_or_else(|e| e.into_inner()).as_ref().map(Arc::clone).ok_or_else(closed)
    }

    fn with<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        T: Send,
        F: FnOnce(&tc::Spool) -> tc::Result<T> + Send,
    {
        let sp = self.get_spool().map_err(|e| to_pyerr(py, e))?;
        py.detach(move || f(&sp)).map_err(|e| to_pyerr(py, e))
    }
}

#[pymethods]
impl Spool {
    #[new]
    #[pyo3(signature = (
        nodes,
        spool_dir,
        *,
        max_bytes = tc::DEFAULT_SPOOL_MAX_BYTES,
        mem_bytes = None,
        segment_bytes = None,
        full_policy = "drop_oldest",
        fsync = false,
        initial_backoff_s = 0.1,
        max_backoff_s = 10.0,
        retry = 2.0,
        compression = tc::DEFAULT_COMPRESSION,
        timeout = None,
        user = None,
        password = None,
        password_file = None,
        require_auth = false,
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
        spool_dir: PathBuf,
        max_bytes: u64,
        mem_bytes: Option<u64>,
        segment_bytes: Option<u64>,
        full_policy: &str,
        fsync: bool,
        initial_backoff_s: f64,
        max_backoff_s: f64,
        retry: f64,
        compression: i32,
        timeout: Option<f64>,
        user: Option<String>,
        password: Option<String>,
        password_file: Option<PathBuf>,
        require_auth: bool,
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
        if max_bytes == 0 {
            return Err(PyValueError::new_err("max_bytes must be > 0"));
        }
        let policy = match full_policy {
            "drop_oldest" => tc::FullPolicy::DropOldest,
            "block" => tc::FullPolicy::Block,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown full_policy {other:?} (expected 'drop_oldest' or 'block')"
                )));
            }
        };
        let init_bo = seconds(Some(initial_backoff_s))
            .map_err(|_| PyValueError::new_err("initial_backoff_s must be positive and finite"))?
            .unwrap();
        let max_bo = seconds(Some(max_backoff_s))
            .map_err(|_| PyValueError::new_err("max_backoff_s must be positive and finite"))?
            .unwrap();
        let retry_dur = retry_budget(retry)?;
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
            false,
            None,
            None,
            None,
        )?;

        let mut opts = tc::SpoolOptions::new(&spool_dir)
            .max_bytes(max_bytes)
            .full_policy(policy)
            .fsync(fsync)
            .initial_backoff(init_bo)
            .max_backoff(max_bo)
            .retry_budget(retry_dur)
            .compression(compression)
            .connect(conn_opts);
        if let Some(m) = mem_bytes {
            opts = opts.mem_bytes(m);
        }
        if let Some(s) = segment_bytes {
            opts = opts.segment_bytes(s);
        }

        let nodes_owned = nodes.to_owned();
        let sp = py.detach(|| tc::Spool::open(&nodes_owned, opts)).map_err(|e| to_pyerr(py, e))?;
        Ok(Spool { spool: Mutex::new(Some(Arc::new(sp))), nodes: nodes_owned, spool_dir })
    }

    /// Configures (or clears with None) a client-side deadband or swinging-door filter for `series`.
    ///
    /// Filter state and declarations live in memory per Spool instance; pending swinging-door points
    /// are held in memory until flush() or close() (so fsync=True with mem_bytes=0 only guarantees
    /// emitted points are crash-durable). Declaring on the server requires the retention right and
    /// protocol >= 17; if declaration fails, the error is recorded in stats()["last_error"] without
    /// discarding rows. Clearing with None retains the last declaration for queued frames.
    fn set_filter(&self, py: Python<'_>, series: &str, config: Option<&LossyConfig>) -> PyResult<()> {
        let cfg = config.map(parse_filter_config).transpose()?;
        let series_owned = series.to_owned();
        self.with(py, |sp| sp.set_filter(&series_owned, cfg))
    }

    /// Enqueues rows for `series` into the spool without blocking on the network.
    #[pyo3(signature = (series, ts, values, *, value_type = "float32", path = None))]
    fn write(
        &self,
        py: Python<'_>,
        series: &str,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        value_type: &str,
        path: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let ty = self::value_type(value_type)?;
        let col = values_column(values, ty)?;
        let series_owned = series.to_owned();
        let path_owned = path.map(str::to_owned);
        self.with(py, |sp| {
            let (ts, col) = (ts.snap(), col.snap());
            sp.write_values_at(&series_owned, path_owned.as_deref(), &ts, ColumnRef::from(&col))
        })
    }

    /// Enqueues counter deltas ("counter") for `series` into the spool without blocking on the network.
    #[pyo3(signature = (series, ts, deltas, *, path = None))]
    fn write_counter(
        &self,
        py: Python<'_>,
        series: &str,
        ts: &Bound<'_, PyAny>,
        deltas: &Bound<'_, PyAny>,
        path: Option<&str>,
    ) -> PyResult<()> {
        let ts = ts_column(ts)?;
        let deltas = ts_column(deltas)?;
        let series_owned = series.to_owned();
        let path_owned = path.map(str::to_owned);
        self.with(py, |sp| {
            let (ts, deltas) = (ts.snap(), deltas.snap());
            if path_owned.is_none() {
                sp.write_counter(&series_owned, &ts, &deltas)
            } else {
                if deltas.contains(&i64::MIN) {
                    return Err(tc::Error::InvalidArgument(
                        "counter delta cannot be i64::MIN (reserved for null)".into(),
                    ));
                }
                sp.write_values_at(&series_owned, path_owned.as_deref(), &ts, ColumnRef::counters(&deltas))
            }
        })
    }

    /// Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).
    ///
    /// On success the acknowledged records are behind a durable cursor: a power loss does not send them again. A
    /// flush that meets a close raises TsdbError (stopped); the close writes the cursor.
    #[pyo3(signature = (timeout = None))]
    fn flush(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        let dur: Option<Duration> = seconds(timeout)?;
        self.with(py, |sp| sp.flush(dur))
    }

    /// Returns a snapshot dict of the spool's queue depth, counters, and connection state.
    ///
    /// "failed" is True once a write or fsync of the spool's files failed: the spool then refuses writes and
    /// acknowledges nothing more until it is reopened (a retried fsync proves nothing).
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let st = self.with(py, |sp| Ok(sp.stats()))?;
        let d = PyDict::new(py);
        d.set_item("queued_records", st.queued_records)?;
        d.set_item("queued_bytes", st.queued_bytes)?;
        d.set_item("mem_bytes", st.mem_bytes)?;
        d.set_item("disk_bytes", st.disk_bytes)?;
        d.set_item("disk_segments", st.disk_segments)?;
        d.set_item("drained_records", st.drained_records)?;
        d.set_item("drained_bytes", st.drained_bytes)?;
        d.set_item("dropped_records", st.dropped_records)?;
        d.set_item("dropped_bytes", st.dropped_bytes)?;
        d.set_item("rejected_records", st.rejected_records)?;
        d.set_item("corrupt_frames", st.corrupt_frames)?;
        d.set_item("reconnects", st.reconnects)?;
        d.set_item("connected", st.connected)?;
        d.set_item("last_error_code", st.last_error_code)?;
        d.set_item("failed", st.failed)?;
        d.set_item("last_error", st.last_error)?;
        Ok(d)
    }

    /// Stops accepting new writes, spills any in-memory ring records to disk with fsync, and stops the drainer.
    ///
    /// Raises:
    ///     TsdbError: A write or fsync of the spool failed, before or during the close (ERR_IO): records still
    ///         queued may not be on disk.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let sp = self.spool.lock().unwrap_or_else(|e| e.into_inner()).take();
        py.detach(move || if let Some(sp) = sp { sp.close() } else { Ok(()) }).map_err(|e| to_pyerr(py, e))
    }

    /// Returns the spool itself, to use in a with statement.
    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Closes the spool at the end of a with block.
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
        let open = self.spool.lock().unwrap_or_else(|e| e.into_inner()).is_some();
        format!(
            "Spool(nodes={:?}, spool_dir={:?}, {})",
            self.nodes,
            self.spool_dir.display(),
            if open { "open" } else { "closed" }
        )
    }
}
