// SPDX-License-Identifier: Apache-2.0
//! The part of the Python bindings that `tsdb_client` (the network client, Apache-2.0) and `tsdb_embedded` (the
//! embedded engine, AGPL-3.0-only) share: converting columns and results between Python and the Rust client's
//! types, the multi-series and latest calls, and the result classes. No `#[pymodule]` lives here, so linking
//! this crate into an extension adds no `PyInit_*` symbol to it.
//!
//! Exceptions are imported from `tsdb_client` at the first error (`import_exception!`), never defined here: the
//! embedded extension raises the very classes the network client defines, so one `except tsdb_client.TsdbError`
//! catches both. The result classes are compiled into each extension and carry the extension's module name
//! (feature `embedded`: `tsdb_embedded`); they are distinct types, equal in what they offer.

use std::io;
use std::ops::Bound as Range;

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyAttributeError, PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyTuple};

use ::tsdb_client as tc;
use tc::{Column, ValueType, Values};

pub mod arrays;
pub mod feed;
pub mod latest;
pub mod multi;
pub mod stats;

pub use arrays::{Buckets, Col, SidCol, TwaBuckets, values_column, vec_to_py};

pyo3::import_exception!(tsdb_client, TsdbError);
pyo3::import_exception!(tsdb_client, TsdbUnavailable);
pyo3::import_exception!(tsdb_client, TsdbMoved);
pyo3::import_exception!(tsdb_client, TsdbPartial);
pyo3::import_exception!(tsdb_client, TsdbDropped);

pub fn to_pyerr(py: Python<'_>, e: tc::Error) -> PyErr {
    to_pyerr_info(py, e, None)
}

/// The error as its exception class: UNAVAILABLE, MOVED, PARTIAL and DROPPED have their own, with the body of the
/// reply (`info`, the client's last_error) as attributes.
pub fn to_pyerr_info(py: Python<'_>, e: tc::Error, info: Option<&tc::ErrorInfo>) -> PyErr {
    let status = e.status();
    let msg = e.to_string();
    let err = match status {
        Some(tc::Status::Unavailable) => TsdbUnavailable::new_err(msg),
        Some(tc::Status::Moved) => TsdbMoved::new_err(msg),
        Some(tc::Status::Partial) => TsdbPartial::new_err(msg),
        Some(tc::Status::Dropped) => TsdbDropped::new_err(msg),
        _ => TsdbError::new_err(msg),
    };
    let v = err.value(py);
    let attrs = || -> PyResult<()> {
        v.setattr("code", e.code())?;
        v.setattr("index", e.batch_index())?;
        v.setattr("result", py.None())?;
        let own = info.filter(|i| Some(i.status) == status.map(tc::Status::code));
        let empty = tc::ErrorInfo::default();
        let i = own.unwrap_or(&empty);
        match status {
            Some(tc::Status::Unavailable) => {
                v.setattr("has_body", own.is_some_and(|i| i.has_body))?;
                v.setattr("retry_after", f64::from(i.retry_after_ms()) / 1000.0)?;
                let l = PyList::empty(py);
                for u in &i.unavailable {
                    let d = PyDict::new(py);
                    d.set_item("volume", u.vol)?;
                    d.set_item("reason", u.reason)?;
                    d.set_item("epoch", u.epoch)?;
                    d.set_item("since_ms", u.since_ms)?;
                    d.set_item("retry_after", f64::from(u.retry_after_ms) / 1000.0)?;
                    d.set_item("outage_id", u.outage_id)?;
                    l.append(d)?;
                }
                v.setattr("entries", l)?;
            }
            Some(tc::Status::Moved) => {
                let l = PyList::empty(py);
                for m in &i.moved {
                    let d = PyDict::new(py);
                    d.set_item("volume", m.vol)?;
                    d.set_item("epoch", m.epoch)?;
                    d.set_item("node_id", m.node_id)?;
                    d.set_item("addr", &m.addr)?;
                    l.append(d)?;
                }
                v.setattr("moved", l)?;
            }
            Some(tc::Status::Partial) => {
                let vols: Vec<(u16, i16)> = i.volumes.iter().map(|v| (v.vol, v.status)).collect();
                v.setattr("volumes", vols)?;
                v.setattr("rows", i.rows)?;
                let rows: Vec<usize> = (0..i.rows as usize).filter(|&r| i.row_not_applied(r)).collect();
                v.setattr("not_applied", rows)?;
            }
            Some(tc::Status::Dropped) => {
                v.setattr("volume", i.dropped_vol)?;
                v.setattr("before_ms", i.dropped_before)?;
            }
            _ => {}
        }
        Ok(())
    };
    match attrs() {
        Ok(()) => err,
        Err(set) => set,
    }
}

pub fn closed() -> tc::Error {
    tc::Error::Io(io::Error::new(io::ErrorKind::NotConnected, "the client is closed"))
}

pub fn value_type(name: &str) -> PyResult<ValueType> {
    name.parse().map_err(|_| {
        PyValueError::new_err(format!("value type must be float32, float64, int64, bool, state or counter, not {name:?}"))
    })
}

// ---------------------------------------------------------------- inputs

pub fn ts_column(obj: &Bound<'_, PyAny>) -> PyResult<Col<i64>> {
    Ok(match Col::buffer(obj)? {
        Some(c) => c,
        None => Col::Owned(obj.extract()?),
    })
}

/// Series ids: a uint64 buffer, an int64 buffer (numpy's default integer; a negative id raises ValueError), or a
/// sequence of ints (a negative one, or one of 2**64 or more, raises OverflowError). A 32-bit integer buffer
/// raises TypeError: every id is at least 2**32, so such a column holds truncated ids, and taking them would only
/// turn a type mistake into INVALID answers.
pub fn series_column(obj: &Bound<'_, PyAny>) -> PyResult<SidCol> {
    if let Some(c) = Col::<u64>::buffer(obj)? {
        return Ok(c);
    }
    if arrays::native::<u32>(obj).is_some() || arrays::native::<i32>(obj).is_some() {
        return Err(PyTypeError::new_err(
            "series ids are 64-bit (every id is at least 2**32): use a uint64 or int64 array, not a 32-bit one",
        ));
    }
    if let Some(c) = Col::<i64>::buffer(obj)? {
        // copied now, with the GIL held, so the check holds for the values the call uses (see arrays.rs)
        let v = c.snap();
        if let Some(&bad) = v.iter().find(|&&x| x < 0) {
            return Err(PyValueError::new_err(format!("a series id is never negative: {bad}")));
        }
        return Ok(Col::Owned(v.iter().map(|&x| x as u64).collect()));
    }
    Ok(Col::Owned(obj.extract()?))
}

/// float32 values of the version 1 calls: float32 or float64 buffers, or a sequence.
pub fn f32_column(obj: &Bound<'_, PyAny>) -> PyResult<Col<f32>> {
    if let Some(c) = Col::buffer(obj)? {
        return Ok(c);
    }
    if let Some(b) = arrays::native::<f64>(obj) {
        return Ok(Col::Owned(b.to_vec(obj.py())?.into_iter().map(|v| v as f32).collect()));
    }
    Ok(Col::Owned(obj.extract::<Vec<f64>>()?.into_iter().map(|v| v as f32).collect()))
}

/// A numpy bool array as `Vec<bool>` (the buffer protocol has no bool element
/// in PyO3, so it is viewed as bytes); `None` for anything else.
pub fn numpy_bools(obj: &Bound<'_, PyAny>) -> PyResult<Option<Vec<bool>>> {
    if !obj.hasattr("dtype")? || obj.getattr("dtype")?.getattr("kind")?.extract::<String>()? != "b" {
        return Ok(None);
    }
    let bytes = obj.call_method1("view", ("u1",))?;
    Ok(Some(PyBuffer::<u8>::get(&bytes)?.to_vec(obj.py())?.into_iter().map(|b| b != 0).collect()))
}

/// A sequence with `None` for nulls.
pub fn seq_column<T: tc::Native>(
    obj: &Bound<'_, PyAny>,
    get: impl Fn(&Bound<'_, PyAny>) -> PyResult<T>,
) -> PyResult<Column> {
    let (mut v, mut valid) = (Vec::with_capacity(obj.len().unwrap_or(0)), tc::Bitmap::default());
    for item in obj.try_iter()? {
        let item = item?;
        let known = !item.is_none();
        v.push(if known { get(&item)? } else { T::default() });
        valid.push(known);
    }
    let mut col = Column::new(v);
    col.valid = (valid.null_count() > 0).then_some(valid);
    Ok(col)
}

/// Converts typed values: a buffer of the type (or a compatible one), a
/// numpy masked array, or a sequence with `None` for nulls.
pub fn py_column(obj: &Bound<'_, PyAny>, ty: ValueType) -> PyResult<Column> {
    let py = obj.py();
    if obj.hasattr("mask")? && obj.hasattr("data")? {
        let ma = py.import("numpy")?.getattr("ma")?;
        if ma.call_method1("isMaskedArray", (obj,))?.is_truthy()? {
            let mut col = plain_column(&obj.getattr("data")?, ty)?;
            let nulls = numpy_bools(&ma.call_method1("getmaskarray", (obj,))?)?.unwrap_or_default();
            if nulls.len() != col.len() {
                return Err(PyValueError::new_err("the mask and the data differ in length"));
            }
            if nulls.contains(&true) {
                col.valid = Some(nulls.into_iter().map(|null| !null).collect());
            }
            return Ok(col);
        }
    }
    plain_column(obj, ty)
}

pub fn plain_column(obj: &Bound<'_, PyAny>, ty: ValueType) -> PyResult<Column> {
    let py = obj.py();
    Ok(match ty {
        ValueType::Float32 => match arrays::native::<f32>(obj) {
            Some(b) => Column::new(b.to_vec(py)?),
            None => match arrays::native::<f64>(obj) {
                Some(b) => Column::new(b.to_vec(py)?.into_iter().map(|v| v as f32).collect()),
                None => seq_column(obj, |x| Ok(x.extract::<f64>()? as f32))?,
            },
        },
        ValueType::Float64 => match arrays::native::<f64>(obj) {
            Some(b) => Column::new(b.to_vec(py)?),
            None => match arrays::native::<f32>(obj) {
                Some(b) => Column::new(b.to_vec(py)?.into_iter().map(f64::from).collect()),
                None => seq_column(obj, |x| x.extract::<f64>())?,
            },
        },
        ValueType::Int64 => match arrays::native::<i64>(obj) {
            Some(b) => Column::new(b.to_vec(py)?),
            None => match arrays::native::<i32>(obj) {
                Some(b) => Column::new(b.to_vec(py)?.into_iter().map(i64::from).collect()),
                None => seq_column(obj, |x| x.extract::<i64>())?,
            },
        },
        ValueType::Bool => match numpy_bools(obj)? {
            Some(v) => Column::new(v),
            None => seq_column(obj, |x| x.extract::<bool>())?,
        },
        ValueType::State => match arrays::native::<u32>(obj) {
            Some(b) => Column::new(b.to_vec(py)?),
            None => seq_column(obj, |x| x.extract::<u32>())?,
        },
        ValueType::Counter => {
            let col = match arrays::native::<i64>(obj) {
                Some(b) => Column::counters(b.to_vec(py)?),
                None => match arrays::native::<i32>(obj) {
                    Some(b) => Column::counters(b.to_vec(py)?.into_iter().map(i64::from).collect()),
                    None => {
                        let c = seq_column(obj, |x| x.extract::<i64>())?;
                        let Values::Int64(v) = c.values else { unreachable!() };
                        Column { values: Values::Counter(v), valid: c.valid }
                    }
                },
            };
            col
        }
        t => return Err(PyValueError::new_err(format!("value type {t} is not supported by this binding"))),
    })
}

// --------------------------------------------------------------- outputs
//
// numpy arrays take over the vectors the query filled with the GIL released
// (no copy); lists hold Python ints, floats and bools.

/// Whether to answer with numpy: required (`Some(true)`), refused (`Some(false)`) or if importable.
pub fn numpy_module(py: Python<'_>, numpy: Option<bool>) -> PyResult<bool> {
    arrays::use_numpy(py, numpy)
}

pub fn ts_to_py(py: Python<'_>, np: bool, ts: Vec<i64>) -> PyResult<Bound<'_, PyAny>> {
    vec_to_py(py, np, ts)
}

/// `(timestamps, values)` of a float32 query, as numpy arrays or lists.
pub fn points_to_py(py: Python<'_>, p: tc::Points, numpy: Option<bool>) -> PyResult<Bound<'_, PyTuple>> {
    let np = numpy_module(py, numpy)?;
    PyTuple::new(py, [ts_to_py(py, np, p.ts)?, vec_to_py(py, np, p.values)?])
}

/// A typed column: a numpy masked array (dtype per type, masked = null) or a list with `None`.
pub fn column_to_py(py: Python<'_>, np: bool, col: Column) -> PyResult<Bound<'_, PyAny>> {
    if !np {
        let list = match &col.values {
            Values::Float32(_) => PyList::new(py, col.to_options::<f32>().unwrap_or_default())?,
            Values::Float64(_) => PyList::new(py, col.to_options::<f64>().unwrap_or_default())?,
            Values::Int64(_) => PyList::new(py, col.to_options::<i64>().unwrap_or_default())?,
            Values::Bool(_) => PyList::new(py, col.to_options::<bool>().unwrap_or_default())?,
            Values::State(_) => PyList::new(py, col.to_options::<u32>().unwrap_or_default())?,
            Values::Counter(_) => PyList::new(py, col.to_counter_options().unwrap_or_default())?,
            _ => return Err(PyValueError::new_err("a value type this binding does not support")),
        };
        return Ok(list.into_any());
    }
    let mask = match &col.valid {
        Some(valid) => vec_to_py(py, true, valid.iter().map(|known| !known).collect::<Vec<bool>>())?,
        None => false.into_pyobject(py)?.to_owned().into_any(),
    };
    let data = match col.values {
        Values::Float32(v) => vec_to_py(py, true, v)?,
        Values::Float64(v) => vec_to_py(py, true, v)?,
        Values::Int64(v) => vec_to_py(py, true, v)?,
        Values::Bool(v) => vec_to_py(py, true, v)?,
        Values::State(v) => vec_to_py(py, true, v)?,
        Values::Counter(v) => vec_to_py(py, true, v)?,
        _ => return Err(PyValueError::new_err("a value type this binding does not support")),
    };
    arrays::numpy(py)?.getattr("ma")?.call_method1("MaskedArray", (data, mask))
}

// ------------------------------------------------------------- arguments

pub fn range(start: Option<i64>, end: Option<i64>) -> (Range<i64>, Range<i64>) {
    (start.map_or(Range::Unbounded, Range::Included), end.map_or(Range::Unbounded, Range::Excluded))
}

/// The type of each series of a query, None for one that the user cannot see.
pub type Types = Vec<Option<ValueType>>;

/// A looked up type for `Types`: an unknown or denied series has its answer from the query, any other error is one of
/// the call, whose filter depends on the type.
pub fn seen(r: tc::Result<ValueType>) -> tc::Result<Option<ValueType>> {
    match r {
        Err(tc::Error::Server(tc::Status::NotFound | tc::Status::Denied)) => Ok(None),
        r => r.map(Some),
    }
}

/// The series of a call that reads float32 only.
pub fn float32() -> PyResult<Types> {
    Ok(vec![Some(ValueType::Float32)])
}

pub fn opts(order: &str, limit: Option<u64>) -> PyResult<tc::QueryOpts> {
    opts_ex(order, limit, false, None, float32)
}

pub fn opts_ex(
    order: &str,
    limit: Option<u64>,
    approximate: bool,
    filter: Option<&Bound<'_, PyAny>>,
    types: impl FnOnce() -> PyResult<Types>,
) -> PyResult<tc::QueryOpts> {
    let order = match order {
        "asc" => tc::Order::Asc,
        "desc" => tc::Order::Desc,
        o => return Err(PyValueError::new_err(format!("order must be 'asc' or 'desc', not {o:?}"))),
    };
    let filter = value_filter(filter, types)?;
    Ok(tc::QueryOpts { order, limit, approximate, filter })
}

/// One end of a value filter.
enum End {
    None,
    Int(i64),
    /// A Python int that no int64 holds, as the nearest double (an infinity beyond those).
    Big(f64),
    Float(f64),
}

impl End {
    fn of(o: &Bound<'_, PyAny>) -> PyResult<End> {
        if o.is_none() {
            return Ok(End::None);
        }
        // numpy's integers are no Python int but have __index__, as its floats have __float__
        match o.extract::<i64>() {
            Ok(v) => Ok(End::Int(v)),
            Err(e) if e.is_instance_of::<PyOverflowError>(o.py()) => {
                let far = if o.lt(0)? { f64::NEG_INFINITY } else { f64::INFINITY };
                Ok(End::Big(o.extract::<f64>().unwrap_or(far)))
            }
            Err(_) => o.extract::<f64>().map(End::Float),
        }
    }

    fn double(&self, none: f64) -> f64 {
        match *self {
            End::None => none,
            End::Int(v) => v as f64,
            End::Big(v) | End::Float(v) => v,
        }
    }
}

/// The `filter` argument of the queries: `(min, max)` with None for no bound, or one value to equal. Python ints and
/// bools (with None) compare as int64, exact beyond 2^53; a float on either side makes it a comparison of doubles.
///
/// An int beyond int64's range is compared as a double, which is exact against an int64 as well: a range that lies
/// wholly out there matches no int64. Only beside an int that no double holds do the two not fit one filter, and then
/// the series decides, which is what `types` is asked for: an int64 has nothing out there, so the far int is no bound,
/// and for a float series the near one is the next double inside the range.
pub fn value_filter<F>(obj: Option<&Bound<'_, PyAny>>, types: F) -> PyResult<Option<tc::ValueFilter>>
where
    F: FnOnce() -> PyResult<Types>,
{
    let Some(obj) = obj.filter(|o| !o.is_none()) else { return Ok(None) };
    let (lo, hi) = match obj.cast::<PyTuple>() {
        Ok(t) if t.len() == 2 => (t.get_item(0)?, t.get_item(1)?),
        Ok(_) => return Err(PyValueError::new_err("filter must be (min, max), None for no bound, or one value")),
        Err(_) => (obj.clone(), obj.clone()),
    };
    let (min, max) = (End::of(&lo)?, End::of(&hi)?);
    let floats = || {
        let mut f = types()?.into_iter().flatten().map(|t| matches!(t, ValueType::Float32 | ValueType::Float64));
        let first = f.next().unwrap_or(false);
        if f.any(|x| x != first) {
            return Err(PyValueError::new_err(
                "this filter means different things to float and to integer series: ask for them in two calls, or \
                 leave out the bound that no int64 holds",
            ));
        }
        Ok(first)
    };
    use tc::ValueFilter::{Float, Int};
    Ok(Some(match (&min, &max) {
        (End::None, End::None) => return Err(PyValueError::new_err("filter needs a min or a max")),
        (End::Int(a), End::Int(b)) => Int { min: *a, max: *b },
        (End::Int(a), End::None) => Int { min: *a, max: i64::MAX },
        (End::None, End::Int(b)) => Int { min: i64::MIN, max: *b },
        // Python compares exactly; as doubles the two could be equal. The engine refuses this as any min > max
        (End::Big(_), End::Int(_) | End::Big(_)) | (End::Int(_), End::Big(_)) if lo.gt(&hi)? => Int { min: 1, max: 0 },
        (End::Int(a), End::Big(b)) if above(*a) != below(*a) => match floats()? {
            true => Float { min: above(*a), max: *b },
            false => Int { min: *a, max: i64::MAX },
        },
        (End::Big(a), End::Int(b)) if above(*b) != below(*b) => match floats()? {
            true => Float { min: *a, max: below(*b) },
            false => Int { min: i64::MIN, max: *b },
        },
        _ => Float { min: min.double(f64::NEG_INFINITY), max: max.double(f64::INFINITY) },
    }))
}

/// The smallest double that is not below `v`; the same as below() when a double holds `v`.
fn above(v: i64) -> f64 {
    let d = v as f64; // the nearest
    if (d as i128) < i128::from(v) { d.next_up() } else { d }
}

fn below(v: i64) -> f64 {
    let d = v as f64;
    if d as i128 > i128::from(v) { d.next_down() } else { d }
}

/// The options of the resample queries.
pub fn resample_opts(
    method: &str,
    max_gap_ms: i64,
    order: &str,
    limit: Option<u64>,
    approximate: bool,
) -> PyResult<tc::ResampleOpts> {
    let method = match method {
        "previous" => tc::ResampleMethod::Previous,
        "nearest" => tc::ResampleMethod::Nearest,
        "linear" => tc::ResampleMethod::Linear,
        "pchip" => tc::ResampleMethod::Pchip,
        "akima" => tc::ResampleMethod::Akima,
        m => {
            return Err(PyValueError::new_err(format!(
                "method must be 'previous', 'nearest', 'linear', 'pchip' or 'akima', not {m:?}"
            )));
        }
    };
    let o = opts(order, limit)?;
    Ok(tc::ResampleOpts { method, max_gap_ms, order: o.order, limit: o.limit, approximate })
}

/// An argument that may not be None.
pub fn need<T>(v: Option<T>, name: &str) -> PyResult<T> {
    v.ok_or_else(|| PyValueError::new_err(format!("{name} is required")))
}

pub fn twa_opts(method: &str, max_gap_ms: i64, order: &str, limit: Option<u64>) -> PyResult<tc::TwaOpts> {
    twa_opts_ex(method, max_gap_ms, order, limit, false)
}

pub fn twa_opts_ex(
    method: &str,
    max_gap_ms: i64,
    order: &str,
    limit: Option<u64>,
    approximate: bool,
) -> PyResult<tc::TwaOpts> {
    let method = match method {
        "step" => tc::TwaMethod::Step,
        "linear" => tc::TwaMethod::Linear,
        m => return Err(PyValueError::new_err(format!("method must be 'step' or 'linear', not {m:?}"))),
    };
    let o = opts_ex(order, limit, approximate, None, float32)?;
    Ok(tc::TwaOpts { method, max_gap_ms, order: o.order, limit: o.limit, approximate: o.approximate })
}

/// The calendar grouping of query_group() and friends: None for one bucket over the range.
pub fn group(unit: Option<&str>, count: u32, timezone: Option<&Bound<'_, PyAny>>) -> PyResult<Option<tc::Group>> {
    let timezone = timezone.map(zone_name).transpose()?;
    Ok(unit.map(self::unit).transpose()?.map(|u| tc::Group { unit: u, count, timezone }))
}

pub fn rows_to_py<'py>(py: Python<'py>, rows: tc::Rows, numpy: Option<bool>) -> PyResult<Bound<'py, PyTuple>> {
    let np = numpy_module(py, numpy)?;
    PyTuple::new(py, [ts_to_py(py, np, rows.ts)?, column_to_py(py, np, rows.values)?])
}

pub fn unit(name: &str) -> PyResult<tc::Unit> {
    Ok(match name {
        "second" => tc::Unit::Second,
        "minute" => tc::Unit::Minute,
        "hour" => tc::Unit::Hour,
        "day" => tc::Unit::Day,
        "week" => tc::Unit::Week,
        "month" => tc::Unit::Month,
        "quarter" => tc::Unit::Quarter,
        "year" => tc::Unit::Year,
        u => {
            return Err(PyValueError::new_err(format!(
                "unit must be second, minute, hour, day, week, month, quarter or year, not {u:?}"
            )));
        }
    })
}

/// A time zone argument: a name, or a `zoneinfo.ZoneInfo` (its `key`).
pub fn zone_name(obj: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(s) = obj.extract::<String>() {
        return Ok(s);
    }
    if let Ok(key) = obj.getattr("key")
        && let Ok(s) = key.extract::<String>()
    {
        return Ok(s);
    }
    Err(PyTypeError::new_err("timezone must be a str or a zoneinfo.ZoneInfo with a key"))
}

// --------------------------------------------------------------- results

/// One aggregate bucket, as returned by query_agg, query_group and query_bounds.
///
/// Aggregates skip nulls. Buckets without rows are not returned; a bucket
/// whose rows are all null is returned with count 0. Two buckets are equal
/// when all their fields are (floats compared bit for bit).
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct Bucket {
    start: i64,
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    isum: i64,
    imin: i64,
    imax: i64,
    /// range, var_pop, var_samp, stddev_pop, stddev_samp: only in the results of the spread queries
    spread: Option<[f64; 5]>,
    /// only in the results of the first and last queries
    ends: Option<Ends>,
}

/// The first and the last known value of a bucket, with their times and exact forms.
#[derive(Debug, Clone, Copy)]
pub struct Ends {
    ts: [i64; 2],
    v: [f64; 2],
    iv: [i64; 2],
}

impl Ends {
    fn bits(&self) -> ([i64; 2], [u64; 2], [i64; 2]) {
        (self.ts, self.v.map(f64::to_bits), self.iv)
    }
}

impl Bucket {
    fn spread(&self, i: usize, name: &str) -> PyResult<f64> {
        self.spread.map(|s| s[i]).ok_or_else(|| {
            PyAttributeError::new_err(format!("{name}: only the buckets of the query_spread*() calls have it"))
        })
    }

    fn ends(&self, name: &str) -> PyResult<&Ends> {
        self.ends.as_ref().ok_or_else(|| {
            PyAttributeError::new_err(format!("{name}: only the buckets of the query_first_last*() calls have it"))
        })
    }
}

#[pymethods]
impl Bucket {
    /// Start of the bucket, ms since the epoch (UTC). For a single bucket
    /// over the whole range, the start of the range.
    #[getter]
    fn start(&self) -> i64 {
        self.start
    }

    /// Number of known (not null) values in the bucket.
    #[getter]
    fn count(&self) -> u64 {
        self.count
    }

    /// Sum of the values, as a float. A NaN sum, min or max is always the quiet NaN
    /// 0x7ff8000000000000, whatever NaNs were stored, so results compare bit for bit.
    #[getter]
    fn sum(&self) -> f64 {
        self.sum
    }

    /// Smallest value (NaN if there is none).
    #[getter]
    fn min(&self) -> f64 {
        self.min
    }

    /// Largest value (NaN if there is none).
    #[getter]
    fn max(&self) -> f64 {
        self.max
    }

    /// Exact sum for int64 and bool series (true counts 1); saturates at the
    /// int64 limits.
    #[getter]
    fn isum(&self) -> i64 {
        self.isum
    }

    /// Exact smallest value for int64 and bool series.
    #[getter]
    fn imin(&self) -> i64 {
        self.imin
    }

    /// Exact largest value for int64 and bool series.
    #[getter]
    fn imax(&self) -> i64 {
        self.imax
    }

    /// The mean, sum / count (0 for an empty bucket).
    #[getter]
    fn avg(&self) -> f64 {
        if self.count == 0 { 0.0 } else { self.sum / self.count as f64 }
    }

    /// max - min (spread queries only; AttributeError otherwise).
    #[getter]
    fn range(&self) -> PyResult<f64> {
        self.spread(0, "range")
    }

    /// Population variance (spread queries only). NaN when count is 0.
    #[getter]
    fn var_pop(&self) -> PyResult<f64> {
        self.spread(1, "var_pop")
    }

    /// Sample variance (spread queries only). NaN when count is below 2.
    #[getter]
    fn var_samp(&self) -> PyResult<f64> {
        self.spread(2, "var_samp")
    }

    /// Population standard deviation (spread queries only).
    #[getter]
    fn stddev_pop(&self) -> PyResult<f64> {
        self.spread(3, "stddev_pop")
    }

    /// Sample standard deviation (spread queries only).
    #[getter]
    fn stddev_samp(&self) -> PyResult<f64> {
        self.spread(4, "stddev_samp")
    }

    /// Time of the first known value, ms (first and last queries only; AttributeError otherwise).
    #[getter]
    fn first_ts(&self) -> PyResult<i64> {
        Ok(self.ends("first_ts")?.ts[0])
    }

    /// Time of the last known value, ms (first and last queries only).
    #[getter]
    fn last_ts(&self) -> PyResult<i64> {
        Ok(self.ends("last_ts")?.ts[1])
    }

    /// The first known value (first and last queries only). NaN when count is 0 and for a state series.
    #[getter]
    fn first(&self) -> PyResult<f64> {
        Ok(self.ends("first")?.v[0])
    }

    /// The last known value (first and last queries only). NaN when count is 0 and for a state series.
    #[getter]
    fn last(&self) -> PyResult<f64> {
        Ok(self.ends("last")?.v[1])
    }

    /// The first known value, exact, of an int64, counter or bool series; a state's code.
    #[getter]
    fn ifirst(&self) -> PyResult<i64> {
        Ok(self.ends("ifirst")?.iv[0])
    }

    /// The last known value, exact, of an int64, counter or bool series; a state's code.
    #[getter]
    fn ilast(&self) -> PyResult<i64> {
        Ok(self.ends("ilast")?.iv[1])
    }

    /// last - first: the change within the bucket (first and last queries only).
    #[getter]
    fn delta(&self) -> PyResult<f64> {
        let e = self.ends("delta")?;
        Ok(e.v[1] - e.v[0])
    }

    /// ilast - ifirst, exact, for int64 and counter series (a Python int, so it cannot overflow).
    #[getter]
    fn exact_delta(&self) -> PyResult<i128> {
        let e = self.ends("exact_delta")?;
        Ok(i128::from(e.iv[1]) - i128::from(e.iv[0]))
    }

    /// Bucket start as a UTC ``datetime.datetime``, or ``None`` when outside Python's representable year range (e.g. unbounded single bucket).
    #[getter]
    fn window_start<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        ms_to_py_datetime(py, self.start)
    }

    /// Readable alias for ``avg`` (mean value, 0.0 when empty).
    #[getter]
    fn average(&self) -> f64 {
        self.avg()
    }

    /// Readable alias for ``count`` (number of known non-null values).
    #[getter]
    fn sample_count(&self) -> u64 {
        self.count
    }

    /// Readable alias for ``isum``.
    #[getter]
    fn exact_sum(&self) -> i64 {
        self.isum
    }

    /// Readable alias for ``imin``.
    #[getter]
    fn exact_min(&self) -> i64 {
        self.imin
    }

    /// Readable alias for ``imax``.
    #[getter]
    fn exact_max(&self) -> i64 {
        self.imax
    }

    /// Readable alias for ``var_pop`` (spread queries only).
    #[getter]
    fn population_variance(&self) -> PyResult<f64> {
        self.var_pop()
    }

    /// Readable alias for ``var_samp`` (spread queries only).
    #[getter]
    fn sample_variance(&self) -> PyResult<f64> {
        self.var_samp()
    }

    /// Readable alias for ``stddev_pop`` (spread queries only).
    #[getter]
    fn population_std_dev(&self) -> PyResult<f64> {
        self.stddev_pop()
    }

    /// Readable alias for ``stddev_samp`` (spread queries only).
    #[getter]
    fn sample_std_dev(&self) -> PyResult<f64> {
        self.stddev_samp()
    }

    fn __repr__(&self) -> String {
        let mut r = format!(
            "Bucket(start={}, count={}, sum={:?}, min={:?}, max={:?}, isum={}, imin={}, imax={}",
            self.start, self.count, self.sum, self.min, self.max, self.isum, self.imin, self.imax
        );
        if let Some([range, vp, vs, sp, ss]) = self.spread {
            r += &format!(", range={range:?}, var_pop={vp:?}, var_samp={vs:?}, stddev_pop={sp:?}, stddev_samp={ss:?}");
        }
        if let Some(e) = &self.ends {
            r += &format!(
                ", first_ts={}, last_ts={}, first={:?}, last={:?}, ifirst={}, ilast={}",
                e.ts[0], e.ts[1], e.v[0], e.v[1], e.iv[0], e.iv[1]
            );
        }
        r + ")"
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        other.cast::<Bucket>().is_ok_and(|o| {
            let o = o.get();
            (o.start, o.count, o.isum, o.imin, o.imax) == (self.start, self.count, self.isum, self.imin, self.imax)
                && (o.sum.to_bits(), o.min.to_bits(), o.max.to_bits())
                    == (self.sum.to_bits(), self.min.to_bits(), self.max.to_bits())
                && o.spread.map(|s| s.map(f64::to_bits)) == self.spread.map(|s| s.map(f64::to_bits))
                && o.ends.map(|e| e.bits()) == self.ends.map(|e| e.bits())
        })
    }
}

impl From<tc::Bucket> for Bucket {
    fn from(b: tc::Bucket) -> Self {
        Bucket {
            start: b.start,
            count: b.count,
            sum: b.sum,
            min: b.min,
            max: b.max,
            isum: b.isum,
            imin: b.imin,
            imax: b.imax,
            spread: None,
            ends: None,
        }
    }
}

impl From<tc::SpreadBucket> for Bucket {
    fn from(s: tc::SpreadBucket) -> Self {
        Bucket { spread: Some([s.range, s.var_pop, s.var_samp, s.stddev_pop, s.stddev_samp]), ..Bucket::from(s.bucket) }
    }
}

/// Buckets, a column per field (built with the GIL released).
pub fn buckets(v: Vec<tc::Bucket>) -> Buckets {
    Buckets::from(v)
}

/// Database statistics, as returned by Client.stats().
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct Stats {
    parts: u64,
    partitions: u64,
    rows: u64,
    bytes: u64,
    merges: u64,
    merged_rows: u64,
    passthrough_granules: u64,
    memtable_rows: u64,
}

#[pymethods]
impl Stats {
    /// Parts (files of sorted rows) on disk.
    #[getter]
    fn parts(&self) -> u64 {
        self.parts
    }

    /// Partitions (time ranges, one day each by default).
    #[getter]
    fn partitions(&self) -> u64 {
        self.partitions
    }

    /// Rows stored in parts.
    #[getter]
    fn rows(&self) -> u64 {
        self.rows
    }

    /// Bytes of the parts on disk.
    #[getter]
    fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Merges of parts done since the server started.
    #[getter]
    fn merges(&self) -> u64 {
        self.merges
    }

    /// Rows written by those merges.
    #[getter]
    fn merged_rows(&self) -> u64 {
        self.merged_rows
    }

    /// Blocks of rows that merges copied without decompressing them.
    #[getter]
    fn passthrough_granules(&self) -> u64 {
        self.passthrough_granules
    }

    /// Rows held in memory (and in the write-ahead log), not yet in parts.
    #[getter]
    fn memtable_rows(&self) -> u64 {
        self.memtable_rows
    }

    fn __repr__(&self) -> String {
        format!(
            "Stats(parts={}, partitions={}, rows={}, bytes={}, merges={}, merged_rows={}, \
             passthrough_granules={}, memtable_rows={})",
            self.parts,
            self.partitions,
            self.rows,
            self.bytes,
            self.merges,
            self.merged_rows,
            self.passthrough_granules,
            self.memtable_rows
        )
    }
}

impl From<tc::Stats> for Stats {
    fn from(s: tc::Stats) -> Self {
        Stats {
            parts: s.parts,
            partitions: s.partitions,
            rows: s.rows,
            bytes: s.bytes,
            merges: s.merges,
            merged_rows: s.merged_rows,
            passthrough_granules: s.passthrough_granules,
            memtable_rows: s.memtable_rows,
        }
    }
}

/// What the server did for this connection's previous query, as returned by
/// Client.last_query_stats().
///
/// The server stores rows in blocks ("granules") of up to 8192 rows, each
/// with its count, sum, min and max. An aggregate over whole blocks reads
/// those numbers instead of decompressing the rows.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct QueryStats {
    elapsed_s: f64,
    rows: u64,
    rows_decoded: u64,
    rows_from_stats: u64,
    memtable_rows: u64,
    bytes: u64,
    bytes_read: u64,
    parts: u64,
    granules: u64,
    granules_from_stats: u64,
    result_rows: u64,
    max_abs_error: f64,
    max_rel_error: f64,
    lossy_flags: u32,
    rows_from_summary: u64,
    granules_from_summary: u64,
}

#[pymethods]
impl QueryStats {
    /// Seconds the server spent on the query.
    #[getter]
    fn elapsed_s(&self) -> f64 {
        self.elapsed_s
    }

    /// Rows covered: rows_decoded + rows_from_stats + memtable_rows.
    #[getter]
    fn rows(&self) -> u64 {
        self.rows
    }

    /// Rows decompressed (whole granules).
    #[getter]
    fn rows_decoded(&self) -> u64 {
        self.rows_decoded
    }

    /// Rows answered from granule statistics, without decompressing them.
    #[getter]
    fn rows_from_stats(&self) -> u64 {
        self.rows_from_stats
    }

    /// Rows read from memory (not yet in parts).
    #[getter]
    fn memtable_rows(&self) -> u64 {
        self.memtable_rows
    }

    /// Uncompressed size of the rows covered (timestamp and value).
    #[getter]
    fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Compressed bytes of the granules decompressed.
    #[getter]
    fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// Parts with rows of the series in the range.
    #[getter]
    fn parts(&self) -> u64 {
        self.parts
    }

    /// Granules of those parts in the range.
    #[getter]
    fn granules(&self) -> u64 {
        self.granules
    }

    /// Granules answered from their statistics.
    #[getter]
    fn granules_from_stats(&self) -> u64 {
        self.granules_from_stats
    }

    /// Rows, or buckets, returned.
    #[getter]
    fn result_rows(&self) -> u64 {
        self.result_rows
    }

    /// Upper bound on absolute error across any absolute-error lossy rows in the answer (0.0 if none).
    #[getter]
    fn max_abs_error(&self) -> f64 {
        self.max_abs_error
    }

    /// Upper bound on relative error across any relative-error (mantissa) lossy rows in the answer (0.0 if none).
    #[getter]
    fn max_rel_error(&self) -> f64 {
        self.max_rel_error
    }

    /// Bitmask of LOSSY_F_ABS, LOSSY_F_REL, LOSSY_F_DEADBAND, LOSSY_F_SWINGDOOR,
    /// LOSSY_F_SUMMARY and LOSSY_F_SUMMARY_APPROX (0 when every row in the answer is exact).
    #[getter]
    fn lossy_flags(&self) -> u32 {
        self.lossy_flags
    }

    /// Rows represented by summary granules (canonical or physical GT_SUMMARY).
    #[getter]
    fn rows_from_summary(&self) -> u64 {
        self.rows_from_summary
    }

    /// Summary granules read (canonical or physical GT_SUMMARY).
    #[getter]
    fn granules_from_summary(&self) -> u64 {
        self.granules_from_summary
    }

    /// True if any lossy series contributed approximate values to the query answer.
    #[getter]
    fn is_lossy(&self) -> bool {
        self.lossy_flags != 0
    }

    /// Returns a plain-text warning when the query spans a series with a declared client-side
    /// deadband or swinging-door filter, or None otherwise.
    fn lossy_warning(&self) -> Option<String> {
        tc::QueryStats { lossy_flags: self.lossy_flags, ..Default::default() }.lossy_warning()
    }

    fn __repr__(&self) -> String {
        format!(
            "QueryStats(elapsed_s={:?}, rows={}, rows_decoded={}, rows_from_stats={}, memtable_rows={}, bytes={}, \
             bytes_read={}, parts={}, granules={}, granules_from_stats={}, result_rows={}, max_abs_error={:?}, \
             max_rel_error={:?}, lossy_flags={}, rows_from_summary={}, granules_from_summary={})",
            self.elapsed_s,
            self.rows,
            self.rows_decoded,
            self.rows_from_stats,
            self.memtable_rows,
            self.bytes,
            self.bytes_read,
            self.parts,
            self.granules,
            self.granules_from_stats,
            self.result_rows,
            self.max_abs_error,
            self.max_rel_error,
            self.lossy_flags,
            self.rows_from_summary,
            self.granules_from_summary
        )
    }
}

impl From<tc::QueryStats> for QueryStats {
    fn from(s: tc::QueryStats) -> Self {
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
}

/// Opt-in per-series error-bounded lossy compression configuration.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, skip_from_py_object, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, skip_from_py_object, module = "tsdb_embedded"))]
#[derive(Clone, Copy)]
pub struct LossyConfig {
    pub inner: tc::LossyConfig,
}

fn parse_lossy_mode(s: &str) -> PyResult<tc::LossyMode> {
    match s.to_ascii_lowercase().as_str() {
        "none" | "lossless" => Ok(tc::LossyMode::None),
        "step10" => Ok(tc::LossyMode::Step10),
        "step2" => Ok(tc::LossyMode::Step2),
        "mantissa" => Ok(tc::LossyMode::Mantissa),
        "bound" => Ok(tc::LossyMode::Bound),
        "deadband" => Ok(tc::LossyMode::Deadband),
        "swingdoor" => Ok(tc::LossyMode::SwingDoor),
        _ => Err(PyValueError::new_err(format!("unknown lossy mode {s:?}"))),
    }
}

fn lossy_mode_str(m: tc::LossyMode) -> &'static str {
    match m {
        tc::LossyMode::None => "none",
        tc::LossyMode::Step10 => "step10",
        tc::LossyMode::Step2 => "step2",
        tc::LossyMode::Mantissa => "mantissa",
        tc::LossyMode::Bound => "bound",
        tc::LossyMode::Deadband => "deadband",
        tc::LossyMode::SwingDoor => "swingdoor",
    }
}

#[pymethods]
impl LossyConfig {
    #[new]
    #[pyo3(signature = (mode="none", exp=0, band=0.0, from_ts=tc::LOSSY_TS_ALL, max_gap_ms=0))]
    fn new(mode: &str, exp: i32, band: f64, from_ts: i64, max_gap_ms: i64) -> PyResult<Self> {
        Ok(Self { inner: tc::LossyConfig { mode: parse_lossy_mode(mode)?, exp, band, from_ts, max_gap_ms } })
    }

    /// Creates an exact lossless configuration (mode="none").
    #[staticmethod]
    #[pyo3(signature = (from_ts=tc::LOSSY_TS_ALL))]
    fn lossless(from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::lossless().from_ts(from_ts) }
    }

    /// Creates a decimal step configuration (step = 10^-exp, max error = step/2).
    #[staticmethod]
    #[pyo3(signature = (exp, from_ts=tc::LOSSY_TS_ALL))]
    fn step10(exp: i32, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::step10(exp).from_ts(from_ts) }
    }

    /// Creates a binary step configuration (step = 2^-exp, max error = step/2).
    #[staticmethod]
    #[pyo3(signature = (exp, from_ts=tc::LOSSY_TS_ALL))]
    fn step2(exp: i32, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::step2(exp).from_ts(from_ts) }
    }

    /// Creates a mantissa truncation configuration keeping `bits` stored mantissa bits.
    #[staticmethod]
    #[pyo3(signature = (bits, from_ts=tc::LOSSY_TS_ALL))]
    fn mantissa(bits: i32, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::mantissa(bits).from_ts(from_ts) }
    }

    /// Creates an arbitrary error-bound configuration (±band > 0, Option B).
    #[staticmethod]
    #[pyo3(signature = (band, from_ts=tc::LOSSY_TS_ALL))]
    fn bound(band: f64, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::bound(band).from_ts(from_ts) }
    }

    /// Creates a declared client-side deadband / store-on-change filter (band >= 0, max_gap_ms >= 0).
    #[staticmethod]
    #[pyo3(signature = (band, max_gap_ms=0, from_ts=tc::LOSSY_TS_ALL))]
    fn deadband(band: f64, max_gap_ms: i64, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::deadband(band, max_gap_ms).from_ts(from_ts) }
    }

    /// Creates a declared client-side swinging door filter (band >= 0, max_gap_ms >= 0).
    #[staticmethod]
    #[pyo3(signature = (band, max_gap_ms=0, from_ts=tc::LOSSY_TS_ALL))]
    fn swingdoor(band: f64, max_gap_ms: i64, from_ts: i64) -> Self {
        Self { inner: tc::LossyConfig::swingdoor(band, max_gap_ms).from_ts(from_ts) }
    }

    /// Quantization or declared filter mode name.
    #[getter]
    fn mode(&self) -> &'static str {
        lossy_mode_str(self.inner.mode)
    }

    /// Mode exponent (0 for "none", "bound", "deadband", and "swingdoor").
    #[getter]
    fn exp(&self) -> i32 {
        self.inner.exp
    }

    /// Error bound (> 0 for "bound", >= 0 for "deadband"/"swingdoor", 0.0 for all other modes).
    #[getter]
    fn band(&self) -> f64 {
        self.inner.band
    }

    /// Inclusive effective timestamp (LOSSY_TS_ALL / LOSSY_TS_NOW for sentinel).
    #[getter]
    fn from_ts(&self) -> i64 {
        self.inner.from_ts
    }

    /// Forced-write max gap in ms for declared filter modes (0 = unbounded).
    #[getter]
    fn max_gap_ms(&self) -> i64 {
        self.inner.max_gap_ms
    }

    fn __repr__(&self) -> String {
        format!(
            "LossyConfig(mode={:?}, exp={}, band={:?}, from_ts={}, max_gap_ms={})",
            self.mode(),
            self.inner.exp,
            self.inner.band,
            self.inner.from_ts,
            self.inner.max_gap_ms
        )
    }
}

impl From<tc::LossyConfig> for LossyConfig {
    fn from(inner: tc::LossyConfig) -> Self {
        Self { inner }
    }
}

/// Conservative upper error bound over a query range.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct LossyBound {
    inner: tc::LossyBound,
}

#[pymethods]
impl LossyBound {
    /// Conservative upper bound on absolute error across the range (0.0 if none).
    #[getter]
    fn max_abs_error(&self) -> f64 {
        self.inner.max_abs_error
    }

    /// Conservative upper bound on relative error across the range (0.0 if none).
    #[getter]
    fn max_rel_error(&self) -> f64 {
        self.inner.max_rel_error
    }

    /// Bitmask of LOSSY_F_ABS and LOSSY_F_REL (0 when exact).
    #[getter]
    fn flags(&self) -> u32 {
        self.inner.flags
    }

    /// True if any lossy setting applies to the range.
    #[getter]
    fn is_lossy(&self) -> bool {
        self.inner.is_lossy()
    }

    fn __repr__(&self) -> String {
        format!(
            "LossyBound(max_abs_error={:?}, max_rel_error={:?}, flags={})",
            self.inner.max_abs_error, self.inner.max_rel_error, self.inner.flags
        )
    }
}

/// Parse a rule selector string: `"all"`, `"prefix:P"`, `"name:N"`, or `"glob:G"`.
pub fn parse_lossy_selector(s: &str) -> PyResult<tc::LossySelector> {
    if s == "all" {
        Ok(tc::LossySelector::All)
    } else if let Some(rest) = s.strip_prefix("prefix:") {
        Ok(tc::LossySelector::Prefix(rest.to_owned()))
    } else if let Some(rest) = s.strip_prefix("name:") {
        if rest.is_empty() {
            Err(PyValueError::new_err("name selector must not be empty"))
        } else {
            Ok(tc::LossySelector::Name(rest.to_owned()))
        }
    } else if let Some(rest) = s.strip_prefix("glob:") {
        if rest.is_empty() {
            Err(PyValueError::new_err("glob selector must not be empty"))
        } else {
            Ok(tc::LossySelector::Glob(rest.to_owned()))
        }
    } else {
        Err(PyValueError::new_err(format!(
            "invalid lossy rule selector '{s}' (expected all, prefix:..., name:..., or glob:...)"
        )))
    }
}

/// Stateful client-side deadband (including store-on-change) or swinging-door filter.
#[cfg_attr(not(feature = "embedded"), pyclass(module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(module = "tsdb_embedded"))]
pub struct SeriesFilter {
    inner: std::sync::Mutex<tc::SeriesFilter>,
}

impl SeriesFilter {
    /// Runs `f` with exclusive access to the underlying Rust [`tc::SeriesFilter`], releasing the GIL
    /// while waiting for the mutex so concurrent Python threads never deadlock with `with_staged`.
    pub fn with_inner<R, F>(&self, py: Python<'_>, f: F) -> R
    where
        R: Send,
        F: FnOnce(&mut tc::SeriesFilter) -> R + Send,
    {
        py.detach(|| {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            f(&mut guard)
        })
    }

    /// Runs `f` against a cloned state while detached from the GIL and holding the filter lock,
    /// committing the updated state only if `f` returns `Ok`. Prevents both GIL deadlocks and lost
    /// concurrent updates during network inserts.
    pub fn with_staged<T, E, F>(&self, py: Python<'_>, f: F) -> std::result::Result<T, E>
    where
        T: Send,
        E: Send,
        F: FnOnce(&mut tc::SeriesFilter) -> std::result::Result<T, E> + Send,
    {
        py.detach(|| {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut staged = guard.clone();
            let res = f(&mut staged);
            if res.is_ok() {
                *guard = staged;
            }
            res
        })
    }
}

#[pymethods]
impl SeriesFilter {
    /// Creates a store-on-change filter (deadband with band = 0.0).
    #[staticmethod]
    #[pyo3(signature = (max_gap_ms = 0))]
    fn store_on_change(max_gap_ms: i64) -> PyResult<Self> {
        let cfg = tc::FilterConfig::store_on_change(max_gap_ms).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner: std::sync::Mutex::new(tc::SeriesFilter::new(cfg)) })
    }

    /// Creates a deadband filter (keeps samples when |val - anchor| > band or gap >= max_gap_ms).
    #[staticmethod]
    #[pyo3(signature = (band, max_gap_ms = 0))]
    fn deadband(band: f64, max_gap_ms: i64) -> PyResult<Self> {
        let cfg = tc::FilterConfig::deadband(band, max_gap_ms).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner: std::sync::Mutex::new(tc::SeriesFilter::new(cfg)) })
    }

    /// Creates a swinging-door trending (SDT) filter (band >= 0.0, max_gap_ms >= 0).
    #[staticmethod]
    #[pyo3(signature = (band, max_gap_ms = 0))]
    fn swing_door(band: f64, max_gap_ms: i64) -> PyResult<Self> {
        let cfg = tc::FilterConfig::swing_door(band, max_gap_ms).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner: std::sync::Mutex::new(tc::SeriesFilter::new(cfg)) })
    }

    /// Pushes one (ts, val) sample into the filter and returns 0, 1, or 2 emitted (ts, val) tuples.
    fn push(&self, py: Python<'_>, ts: i64, val: Option<f64>) -> Vec<(i64, Option<f64>)> {
        self.with_inner(py, |f| f.push(ts, val))
    }

    /// Filters parallel timestamp and float value sequences (supports None for nulls and numpy arrays).
    fn filter(
        &self,
        py: Python<'_>,
        ts: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<(Vec<i64>, Vec<Option<f64>>)> {
        let ts_col = ts_column(ts)?;
        let ts_snap = ts_col.snap();
        let val_col = values_column(values, ValueType::Float64)?;
        let val_snap = val_col.snap();
        let col_ref = tc::ColumnRef::from(&val_snap);
        let (out_ts, out_col) = self
            .with_inner(py, |f| f.filter_column(&ts_snap, col_ref, false))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let out_vals = out_col
            .to_options::<f64>()
            .ok_or_else(|| PyValueError::new_err("unexpected non-float64 filter output"))?;
        Ok((out_ts, out_vals))
    }

    /// Emits and clears the pending swinging-door sample (if any). Returns None for deadband filters.
    fn flush(&self, py: Python<'_>) -> Option<(i64, f64)> {
        self.with_inner(py, |f| f.flush())
    }

    /// Resets internal anchor/pending state and counters.
    fn reset(&self, py: Python<'_>) {
        self.with_inner(py, |f| f.reset());
    }

    /// The filter's LossyConfig representation.
    #[getter]
    fn config(&self, py: Python<'_>) -> LossyConfig {
        LossyConfig::from(self.with_inner(py, |f| f.config().to_lossy_config()))
    }

    /// Dict of counters: {"input": int, "kept": int, "dropped": int}.
    #[getter]
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let st = self.with_inner(py, |f| f.stats());
        let d = PyDict::new(py);
        d.set_item("input", st.input)?;
        d.set_item("kept", st.kept)?;
        d.set_item("dropped", st.dropped)?;
        Ok(d)
    }

    fn __repr__(&self, py: Python<'_>) -> String {
        let (cfg, st) = self.with_inner(py, |f| (f.config(), f.stats()));
        format!(
            "SeriesFilter(mode={:?}, band={:?}, max_gap_ms={}, input={}, kept={}, dropped={})",
            lossy_mode_str(cfg.mode()),
            cfg.band(),
            cfg.max_gap_ms(),
            st.input,
            st.kept,
            st.dropped
        )
    }
}

/// Parses a `LossyConfig` as a validated `FilterConfig`.
pub fn parse_filter_config(cfg: &LossyConfig) -> PyResult<tc::FilterConfig> {
    tc::FilterConfig::from_lossy_config(&cfg.inner).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Active rule-based lossy default.
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct LossyRule {
    inner: tc::LossyRule,
}

impl From<tc::LossyRule> for LossyRule {
    fn from(inner: tc::LossyRule) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl LossyRule {
    /// Monotonic per-volume rule id (`>= 1`).
    #[getter]
    fn id(&self) -> u64 {
        self.inner.id
    }

    /// Volume index (`0` = root).
    #[getter]
    fn volume(&self) -> u32 {
        self.inner.volume
    }

    /// Rule flags (`0` = future-only, `LOSSY_RULE_EXISTING` = existing + future).
    #[getter]
    fn flags(&self) -> u32 {
        self.inner.flags
    }

    /// True if the rule also applies to existing matching series.
    #[getter]
    fn existing(&self) -> bool {
        (self.inner.flags & tc::LOSSY_RULE_EXISTING) != 0
    }

    /// Selector string (`all`, `prefix:...`, `name:...`, or `glob:...`).
    #[getter]
    fn selector(&self) -> String {
        match &self.inner.selector {
            tc::LossySelector::All => "all".to_owned(),
            tc::LossySelector::Prefix(p) => format!("prefix:{p}"),
            tc::LossySelector::Name(p) => format!("name:{p}"),
            tc::LossySelector::Glob(p) => format!("glob:{p}"),
        }
    }

    /// First local series id created after the rule was recorded.
    #[getter]
    fn first_id(&self) -> u32 {
        self.inner.first_id
    }

    /// Lossy configuration applied by the rule.
    #[getter]
    fn config(&self) -> LossyConfig {
        LossyConfig::from(self.inner.config)
    }

    fn __repr__(&self) -> String {
        format!(
            "LossyRule(id={}, volume={}, selector={:?}, existing={}, first_id={}, config={:?})",
            self.inner.id,
            self.inner.volume,
            self.selector(),
            self.existing(),
            self.inner.first_id,
            self.inner.config
        )
    }
}

impl From<tc::LossyBound> for LossyBound {
    fn from(inner: tc::LossyBound) -> Self {
        Self { inner }
    }
}

/// Per-series age-based summary policy (`tsdb_summary_policy`).
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, skip_from_py_object, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, skip_from_py_object, module = "tsdb_embedded"))]
#[derive(Clone, Copy)]
pub struct SummaryPolicy {
    pub inner: tc::SummaryPolicy,
}

#[pymethods]
impl SummaryPolicy {
    #[new]
    #[pyo3(signature = (summarize_after_ms = 0, interval_ms = 0))]
    fn new(summarize_after_ms: i64, interval_ms: i64) -> Self {
        Self { inner: tc::SummaryPolicy { summarize_after_ms, interval_ms } }
    }

    /// Returns a disabled (lossless) summary policy.
    #[staticmethod]
    fn disabled() -> Self {
        Self { inner: tc::SummaryPolicy::disabled() }
    }

    /// Age threshold in ms (`0` = disabled).
    #[getter]
    fn summarize_after_ms(&self) -> i64 {
        self.inner.summarize_after_ms
    }

    /// Summary bucket interval in ms (`0` when disabled).
    #[getter]
    fn interval_ms(&self) -> i64 {
        self.inner.interval_ms
    }

    /// True if summarization is enabled.
    #[getter]
    fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        other.extract::<PyRef<'_, SummaryPolicy>>().is_ok_and(|o| o.inner == self.inner)
    }

    fn __repr__(&self) -> String {
        format!(
            "SummaryPolicy(summarize_after_ms={}, interval_ms={})",
            self.inner.summarize_after_ms, self.inner.interval_ms
        )
    }
}

impl From<tc::SummaryPolicy> for SummaryPolicy {
    fn from(inner: tc::SummaryPolicy) -> Self {
        Self { inner }
    }
}

/// Active rule-based age summary policy (`tsdb_summary_rule`).
#[cfg_attr(not(feature = "embedded"), pyclass(frozen, module = "tsdb_client"))]
#[cfg_attr(feature = "embedded", pyclass(frozen, module = "tsdb_embedded"))]
pub struct SummaryRule {
    inner: tc::SummaryRule,
}

impl From<tc::SummaryRule> for SummaryRule {
    fn from(inner: tc::SummaryRule) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl SummaryRule {
    /// Monotonic per-volume summary rule id (`>= 1`).
    #[getter]
    fn id(&self) -> u64 {
        self.inner.id
    }

    /// Volume index (`0` = root).
    #[getter]
    fn volume(&self) -> u32 {
        self.inner.volume
    }

    /// Rule flags (`0` = future-only, `LOSSY_RULE_EXISTING` = existing + future).
    #[getter]
    fn flags(&self) -> u32 {
        self.inner.flags
    }

    /// True if the rule also applies to existing matching series.
    #[getter]
    fn existing(&self) -> bool {
        (self.inner.flags & tc::LOSSY_RULE_EXISTING) != 0
    }

    /// Selector string (`all`, `prefix:...`, `name:...`, or `glob:...`).
    #[getter]
    fn selector(&self) -> String {
        match &self.inner.selector {
            tc::LossySelector::All => "all".to_owned(),
            tc::LossySelector::Prefix(p) => format!("prefix:{p}"),
            tc::LossySelector::Name(p) => format!("name:{p}"),
            tc::LossySelector::Glob(p) => format!("glob:{p}"),
        }
    }

    /// First local series id created after the rule was recorded (`0` over the network).
    #[getter]
    fn first_id(&self) -> u32 {
        self.inner.first_id
    }

    /// Summary policy applied by the rule.
    #[getter]
    fn policy(&self) -> SummaryPolicy {
        SummaryPolicy::from(self.inner.policy)
    }

    fn __repr__(&self) -> String {
        format!(
            "SummaryRule(id={}, volume={}, selector={:?}, existing={}, first_id={}, policy=SummaryPolicy(summarize_after_ms={}, interval_ms={}))",
            self.inner.id,
            self.inner.volume,
            self.selector(),
            self.existing(),
            self.inner.first_id,
            self.inner.policy.summarize_after_ms,
            self.inner.policy.interval_ms
        )
    }
}

/// UTC milliseconds representable by Python's ``datetime.datetime`` (0001-01-01 to 9999-12-31).
const PY_DATETIME_MIN_MS: i64 = -62_135_596_800_000;
const PY_DATETIME_MAX_MS: i64 = 253_402_300_799_999;

/// Converts an epoch-millisecond timestamp into an exact UTC ``datetime.datetime``, or ``None`` if outside Python's datetime range.
pub fn ms_to_py_datetime<'py>(py: Python<'py>, ms: i64) -> PyResult<Option<Bound<'py, PyAny>>> {
    if !(PY_DATETIME_MIN_MS..=PY_DATETIME_MAX_MS).contains(&ms) {
        return Ok(None);
    }
    let dt_mod = py.import("datetime")?;
    let dt_cls = dt_mod.getattr("datetime")?;
    let utc = dt_mod.getattr("timezone")?.getattr("utc")?;
    let epoch_kwargs = PyDict::new(py);
    epoch_kwargs.set_item("tzinfo", utc)?;
    let epoch = dt_cls.call((1970, 1, 1), Some(&epoch_kwargs))?;
    let delta = ms_to_py_timedelta(py, ms)?;
    Ok(Some(epoch.add(delta)?))
}

/// Converts a millisecond duration into a ``datetime.timedelta``.
pub fn ms_to_py_timedelta<'py>(py: Python<'py>, ms: i64) -> PyResult<Bound<'py, PyAny>> {
    let dt_mod = py.import("datetime")?;
    let td_cls = dt_mod.getattr("timedelta")?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("milliseconds", ms)?;
    td_cls.call((), Some(&kwargs))
}

/// Parses an optional timestamp from either an ``int`` (epoch milliseconds) or a timezone-aware ``datetime.datetime``.
pub fn parse_timestamp_ms(obj: Option<&Bound<'_, PyAny>>, name: &str) -> PyResult<Option<i64>> {
    let Some(obj) = obj else {
        return Ok(None);
    };
    if obj.is_none() {
        return Ok(None);
    }
    if !obj.is_instance_of::<PyBool>() {
        if let Ok(ms) = obj.extract::<i64>() {
            return Ok(Some(ms));
        }
    }
    if obj.hasattr("timestamp")? {
        if obj.hasattr("tzinfo")? {
            let tz = obj.getattr("tzinfo")?;
            let offset = if tz.is_none() { None } else { Some(obj.call_method0("utcoffset")?) };
            if tz.is_none() || offset.is_some_and(|o| o.is_none()) {
                return Err(PyValueError::new_err(format!(
                    "{name} datetime must be timezone-aware (e.g. tzinfo=timezone.utc)"
                )));
            }
        }
        let secs: f64 = obj.call_method0("timestamp")?.extract()?;
        if !secs.is_finite() {
            return Err(PyValueError::new_err(format!("{name} timestamp must be finite")));
        }
        return Ok(Some((secs * 1000.0).round() as i64));
    }
    Err(PyTypeError::new_err(format!("{name} must be an int (ms) or timezone-aware datetime.datetime")))
}

/// Parses an optional non-negative duration from ``int`` (milliseconds) or ``datetime.timedelta``.
/// Positive sub-millisecond timedeltas round up to 1 ms so they never silently disable a limit or interval.
pub fn parse_duration_ms(obj: Option<&Bound<'_, PyAny>>, name: &str) -> PyResult<i64> {
    let Some(obj) = obj else {
        return Ok(0);
    };
    if obj.is_none() {
        return Ok(0);
    }
    if !obj.is_instance_of::<PyBool>() {
        if let Ok(ms) = obj.extract::<i64>() {
            if ms < 0 {
                return Err(PyValueError::new_err(format!("{name} must not be negative")));
            }
            return Ok(ms);
        }
    }
    if obj.hasattr("total_seconds")? {
        let secs: f64 = obj.call_method0("total_seconds")?.extract()?;
        if !secs.is_finite() || secs < 0.0 {
            return Err(PyValueError::new_err(format!("{name} must be finite and non-negative")));
        }
        if secs == 0.0 {
            return Ok(0);
        }
        let ms = (secs * 1000.0).round() as i64;
        return Ok(ms.max(1));
    }
    Err(PyTypeError::new_err(format!("{name} must be an int (ms) or datetime.timedelta")))
}

/// Validates that bucketing arguments (`every`, `unit`, `bounds`) are mutually exclusive and that
/// `timezone` / non-default `count` are only passed with `unit`.
pub fn validate_window_args(
    every: Option<&Bound<'_, PyAny>>,
    unit: Option<&str>,
    count: u32,
    timezone: Option<&Bound<'_, PyAny>>,
    bounds: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    let has_every = every.is_some_and(|o| !o.is_none());
    let has_unit = unit.is_some();
    let has_bounds = bounds.is_some_and(|o| !o.is_none());
    let chosen = usize::from(has_every) + usize::from(has_unit) + usize::from(has_bounds);
    if chosen > 1 {
        return Err(PyValueError::new_err("pass at most one of 'every', 'unit', and 'bounds'"));
    }
    if !has_unit {
        if timezone.is_some_and(|o| !o.is_none()) {
            return Err(PyValueError::new_err("'timezone' requires 'unit'"));
        }
        if count != 1 {
            return Err(PyValueError::new_err("'count' requires 'unit'"));
        }
    }
    Ok(())
}

/// Adds the result classes to a module and registers the sequence types with `collections.abc.Sequence`
/// (they are sequences, as the lists they replace were).
pub fn add_result_classes(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Bucket>()?;
    m.add_class::<Buckets>()?;
    m.add_class::<arrays::BucketsMany>()?;
    m.add_class::<multi::Many>()?;
    m.add_class::<latest::LatestMany>()?;
    m.add_class::<arrays::TwaBucket>()?;
    m.add_class::<TwaBuckets>()?;
    let seq = m.py().import("collections.abc")?.getattr("Sequence")?;
    seq.call_method1("register", (m.getattr("Buckets")?,))?;
    seq.call_method1("register", (m.getattr("BucketsMany")?,))?;
    seq.call_method1("register", (m.getattr("TwaBuckets")?,))?;
    m.add_class::<Stats>()?;
    m.add_class::<QueryStats>()?;
    m.add_class::<LossyConfig>()?;
    m.add_class::<LossyBound>()?;
    m.add_class::<LossyRule>()?;
    m.add_class::<SummaryPolicy>()?;
    m.add_class::<SummaryRule>()?;
    m.add_class::<SeriesFilter>()?;
    m.add_class::<feed::FeedCursor>()?;
    m.add_class::<feed::FeedEvent>()?;
    m.add("LOSSY_F_ABS", tc::LOSSY_F_ABS)?;
    m.add("LOSSY_F_REL", tc::LOSSY_F_REL)?;
    m.add("LOSSY_F_DEADBAND", tc::LOSSY_F_DEADBAND)?;
    m.add("LOSSY_F_SWINGDOOR", tc::LOSSY_F_SWINGDOOR)?;
    m.add("LOSSY_F_SUMMARY", tc::LOSSY_F_SUMMARY)?;
    m.add("LOSSY_F_SUMMARY_APPROX", tc::LOSSY_F_SUMMARY_APPROX)?;
    m.add("SUMMARY_MIN_HORIZON_MS", tc::SUMMARY_MIN_HORIZON_MS)?;
    m.add("SUMMARY_MIN_INTERVAL_MS", tc::SUMMARY_MIN_INTERVAL_MS)?;
    m.add("SUMMARY_MAX_INTERVAL_MS", tc::SUMMARY_MAX_INTERVAL_MS)?;
    m.add("LOSSY_TS_NOW", tc::LOSSY_TS_NOW)?;
    m.add("LOSSY_TS_ALL", tc::LOSSY_TS_ALL)?;
    m.add("LOSSY_RULE_EXISTING", tc::LOSSY_RULE_EXISTING)?;
    m.add("LOSSY_RULE_ALL_VOLUMES", tc::LOSSY_RULE_ALL_VOLUMES)?;
    m.add("WRITE_EXACT", tc::WRITE_EXACT)?;
    Ok(())
}
