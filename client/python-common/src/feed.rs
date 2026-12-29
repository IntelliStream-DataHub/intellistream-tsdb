// SPDX-License-Identifier: Apache-2.0
//! The change feed of Client and Db (`feed()`, `feed_info()`; docs/design-cdc.md): the event and position classes, and
//! the callback that hands the Rust reader's events to Python.

use std::ops::ControlFlow;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

use ::tsdb_client as tc;

use crate::arrays::use_numpy;
use crate::{column_to_py, series_column, ts_to_py};

/// A position in one volume's change feed: every event of ``volume`` up to ``event`` is behind it.
///
/// Store all of it (``bytes(cursor)``, 24 bytes that every client reads back with ``from_bytes()``) with what the
/// events were applied to, the last one of each volume.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, eq, hash, module = "tsdb_client", from_py_object))]
#[cfg_attr(feature = "embedded", pyclass(frozen, eq, hash, module = "tsdb_embedded", from_py_object))]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct FeedCursor(pub tc::FeedCursor);

impl FeedCursor {
    pub fn from_inner(c: tc::FeedCursor) -> Self {
        Self(c)
    }

    pub fn into_inner(self) -> tc::FeedCursor {
        self.0
    }
}

#[pymethods]
impl FeedCursor {
    #[new]
    fn new(feed_id: u64, event: u64, check: u32, volume: u32) -> FeedCursor {
        FeedCursor(tc::FeedCursor { feed_id, event, check, volume })
    }

    /// The position that ``bytes(cursor)`` wrote.
    #[staticmethod]
    fn from_bytes(data: &[u8]) -> PyResult<FeedCursor> {
        let b = data.try_into().map_err(|_| PyValueError::new_err("a feed position has 24 bytes"))?;
        Ok(FeedCursor(tc::FeedCursor::from_bytes(b)))
    }

    fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.0.to_bytes())
    }

    fn __getnewargs__(&self) -> (u64, u64, u32, u32) {
        (self.0.feed_id, self.0.event, self.0.check, self.0.volume)
    }

    /// The history the numbers belong to; a position of another one ends in ERR_FEED_RESET.
    #[getter]
    fn feed_id(&self) -> u64 {
        self.0.feed_id
    }

    /// The last event behind the position.
    #[getter]
    fn event(&self) -> u64 {
        self.0.event
    }

    /// The check of the record that holds ``event`` (0: none).
    #[getter]
    fn check(&self) -> u32 {
        self.0.check
    }

    /// The volume.
    #[getter]
    fn volume(&self) -> u32 {
        self.0.volume
    }

    fn __repr__(&self) -> String {
        let c = &self.0;
        format!("FeedCursor(feed_id={}, event={}, check={}, volume={})", c.feed_id, c.event, c.check, c.volume)
    }
}

/// One event of the change feed, given to the callback of ``feed()``.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct FeedEvent {
    /// What happened: "rows", "delete", "retention", "drop", "position" or "end".
    #[pyo3(get)]
    kind: &'static str,
    /// The write behind "rows" and "delete": "wal", "bulk", "replace" or "delete"; else None.
    #[pyo3(get)]
    origin: Option<&'static str>,
    /// The position right behind this event.
    ///
    /// Do not store that of an "end" event: it says nothing new, and a volume that could not be read at all has none
    /// (feed_id 0, which feed() refuses).
    #[pyo3(get)]
    cursor: FeedCursor,
    /// Whether the large insert or replace this event belongs to is complete with it (small writes always are).
    ///
    /// A "position" or "end" event can come in the middle of one: then it is not.
    #[pyo3(get)]
    complete: bool,
    /// The server's clock when the write was logged, ms.
    #[pyo3(get)]
    commit_ms: i64,
    /// The series id, 0 when the event is of no single series.
    #[pyo3(get)]
    series: u64,
    /// The series' name, "" when the event is of no single series.
    #[pyo3(get)]
    name: String,
    /// The series' flags, as series_flags(): SERIES_UNIQUE_TS or 0; 0 when the event is of no single series.
    ///
    /// They say how a copy applies rows. With SERIES_UNIQUE_TS a row replaces the one of its time, and applying an
    /// event twice changes nothing. Without it a time may hold several rows, so add them; the rows of a "counter"
    /// series are deltas that add up. Those two must be applied once.
    #[pyo3(get)]
    series_flags: u32,
    /// Protocol 19 durable slot event flags (`FEED_END_SLOT_INVALID`, `FEED_END_SLOT_MISSING`, `FEED_EV_SLOT_RESYNCING`).
    #[pyo3(get)]
    slot_flags: u32,
    /// "rows": the series' value type; else None.
    #[pyo3(get)]
    value_type: Option<&'static str>,
    /// "rows": the timestamps, as query_values() returns them; else None. A time may repeat (see series_flags).
    #[pyo3(get)]
    ts: Option<Py<PyAny>>,
    /// "rows": the values, as query_values() returns them; else None.
    #[pyo3(get)]
    values: Option<Py<PyAny>>,
    /// "delete": the first time deleted; else None.
    #[pyo3(get)]
    start: Option<i64>,
    /// "delete": the first time kept; "drop": partitions wholly before it are gone; else None.
    #[pyo3(get)]
    end: Option<i64>,
    /// "retention": the new limit in ms, 0 for none; else None.
    #[pyo3(get)]
    limit_ms: Option<i64>,
    /// "end": the ERR_* code this volume's feed ended with; else 0.
    #[pyo3(get)]
    status: i32,
}

#[pymethods]
impl FeedEvent {
    fn __repr__(&self) -> String {
        format!("<FeedEvent {} {:?} {}>", self.kind, self.name, self.cursor.__repr__())
    }
}

fn origin(o: tc::FeedOrigin) -> &'static str {
    match o {
        tc::FeedOrigin::Wal => "wal",
        tc::FeedOrigin::Bulk => "bulk",
        tc::FeedOrigin::Replace => "replace",
        tc::FeedOrigin::Delete => "delete",
        _ => "other",
    }
}

impl FeedEvent {
    fn new(py: Python<'_>, np: bool, ev: &tc::FeedEvent<'_>) -> PyResult<Option<FeedEvent>> {
        let mut e = FeedEvent {
            kind: "",
            origin: None,
            cursor: FeedCursor(ev.cursor),
            complete: ev.completes_group(),
            commit_ms: ev.commit_ms,
            series: ev.series,
            name: ev.name.to_owned(),
            series_flags: ev.series_flags,
            slot_flags: ev.slot_flags,
            value_type: None,
            ts: None,
            values: None,
            start: None,
            end: None,
            limit_ms: None,
            status: 0,
        };
        match ev.change {
            tc::FeedChange::Rows { origin: o, ts, values } => {
                e.kind = "rows";
                e.origin = Some(origin(o));
                e.value_type = Some(values.value_type().name());
                e.ts = Some(ts_to_py(py, np, ts.to_vec())?.unbind());
                e.values = Some(column_to_py(py, np, values.clone())?.unbind());
            }
            tc::FeedChange::Delete { origin: o, start, end } => {
                e.kind = "delete";
                e.origin = Some(origin(o));
                (e.start, e.end) = (Some(start), Some(end));
            }
            tc::FeedChange::Retention { limit_ms } => {
                e.kind = "retention";
                e.limit_ms = Some(limit_ms);
            }
            tc::FeedChange::Drop { end } => {
                e.kind = "drop";
                e.end = Some(end);
            }
            tc::FeedChange::Position => e.kind = "position",
            tc::FeedChange::End(s) => {
                e.kind = "end";
                e.status = s.code();
            }
            _ => return Ok(None),
        }
        Ok(Some(e))
    }
}

/// What a feed() call asks for, and the callback.
pub struct FeedReq {
    ids: Option<Vec<u64>>,
    selectors: Option<Vec<tc::Selector>>,
    volumes: Option<Vec<u32>>,
    cursors: Vec<tc::FeedCursor>,
    from_oldest: bool,
    replica_ok: bool,
    np: bool,
    f: Py<PyAny>,
    raised: Option<PyErr>,
}

impl FeedReq {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        callback: &Bound<'_, PyAny>,
        series: Option<&Bound<'_, PyAny>>,
        select: Option<Vec<String>>,
        volumes: Option<Vec<u32>>,
        cursors: Option<Vec<FeedCursor>>,
        from_oldest: bool,
        replica_ok: bool,
        numpy: Option<bool>,
    ) -> PyResult<FeedReq> {
        if !callback.is_callable() {
            return Err(PyValueError::new_err("callback must be callable"));
        }
        let parse = |s: &String| s.parse().map_err(|e: tc::Error| PyValueError::new_err(e.to_string()));
        let selectors = select.map(|v| v.iter().map(parse).collect::<PyResult<Vec<tc::Selector>>>()).transpose()?;
        let ids = series.map(|s| Ok::<_, PyErr>(series_column(s)?.snap().into_owned())).transpose()?;
        // what an empty list asks for is nothing, not everything
        for (empty, name) in [
            (ids.as_ref().is_some_and(Vec::is_empty), "series"),
            (selectors.as_ref().is_some_and(Vec::is_empty), "select"),
            (volumes.as_ref().is_some_and(Vec::is_empty), "volumes"),
        ] {
            if empty {
                return Err(PyValueError::new_err(format!("{name} must not be empty (leave it out for all)")));
            }
        }
        Ok(FeedReq {
            ids,
            selectors,
            volumes,
            cursors: cursors.unwrap_or_default().into_iter().map(|c| c.0).collect(),
            from_oldest,
            replica_ok,
            np: use_numpy(callback.py(), numpy)?,
            f: callback.clone().unbind(),
            raised: None,
        })
    }

    /// Runs `feed` (a Client's or a Db's, detached from the GIL) with a callback that calls the Python one.
    pub fn run<F>(&mut self, feed: F) -> tc::Result<()>
    where
        F: FnOnce(&tc::FeedOpts<'_>, &mut dyn FnMut(&tc::FeedEvent<'_>) -> ControlFlow<()>) -> tc::Result<()>,
    {
        let (np, f, raised) = (self.np, &self.f, &mut self.raised);
        let opts = tc::FeedOpts {
            ids: self.ids.as_deref(),
            selectors: self.selectors.as_deref(),
            volumes: self.volumes.as_deref(),
            cursors: &self.cursors,
            from_oldest: self.from_oldest,
            replica_ok: self.replica_ok,
        };
        feed(&opts, &mut |ev| {
            let go = Python::attach(|py| {
                py.check_signals()?; // Ctrl-C: at the latest with the next position
                let Some(e) = FeedEvent::new(py, np, ev)? else { return Ok(true) };
                let r = f.bind(py).call1((e,))?;
                Ok::<bool, PyErr>(!r.is(pyo3::types::PyBool::new(py, false)))
            });
            match go {
                Ok(true) => ControlFlow::Continue(()),
                Ok(false) => ControlFlow::Break(()),
                Err(e) => {
                    *raised = Some(e);
                    ControlFlow::Break(())
                }
            }
        })
    }

    /// What the callback raised, before the outcome of the call.
    pub fn finish(self, r: PyResult<()>) -> PyResult<()> {
        match self.raised {
            Some(e) => Err(e),
            None => r,
        }
    }
}

/// feed_info() as Python data: a dict per volume.
pub fn info_list<'py>(py: Python<'py>, v: &[tc::FeedInfo]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for i in v {
        let d = PyDict::new(py);
        d.set_item("volume", i.volume)?;
        d.set_item("on", i.on)?;
        d.set_item("feed_id", i.feed_id)?;
        d.set_item("floor_event", i.floor_event)?;
        d.set_item("last_event", i.last_event)?;
        d.set_item("retention_s", i.retention_s)?;
        d.set_item("min_free_pct", i.min_free_pct)?;
        d.set_item("max_bytes", i.max_bytes)?;
        d.set_item("retained_segments", i.retained_segments)?;
        d.set_item("retained_bytes", i.retained_bytes)?;
        out.append(d)?;
    }
    Ok(out)
}

/// feed_slot_list() as Python data: a dict per slot.
pub fn slot_list<'py>(py: Python<'py>, v: &[tc::FeedSlotInfo]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for s in v {
        let d = PyDict::new(py);
        d.set_item("name", &s.name)?;
        d.set_item("owner", &s.owner)?;
        d.set_item("slot_id", s.slot_id)?;
        d.set_item("state", s.state)?;
        d.set_item("flags", s.flags)?;
        d.set_item("inv_reason", s.inv_reason)?;
        d.set_item("max_age_s", s.max_age_s)?;
        d.set_item("max_bytes", s.max_bytes)?;
        let vols = PyList::empty(py);
        for vi in &s.volumes {
            let vd = PyDict::new(py);
            vd.set_item("volume", vi.volume)?;
            vd.set_item("state", vi.state)?;
            vd.set_item("inv_reason", vi.inv_reason)?;
            vd.set_item("check", vi.check)?;
            vd.set_item("feed_id", vi.feed_id)?;
            vd.set_item("event", vi.event)?;
            vd.set_item("lag_events", vi.lag_events)?;
            vd.set_item("lag_ms", vi.lag_ms)?;
            vd.set_item("held_bytes", vi.held_bytes)?;
            vols.append(vd)?;
        }
        d.set_item("volumes", vols)?;
        out.append(d)?;
    }
    Ok(out)
}
