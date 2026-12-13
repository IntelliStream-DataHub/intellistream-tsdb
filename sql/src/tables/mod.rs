// SPDX-License-Identifier: AGPL-3.0-only
//! DataFusion `TableProvider` implementations for `tsdb.series`, `tsdb.points`,
//! and dynamic per-series tables.

pub mod per_series;
pub mod points;
pub mod series;

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray,
    RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::{DataFusionError, Result as DfResult, exec_err};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::PlanProperties;

use crate::types::parse_timestamp_millis;

/// Standard single-partition bounded `PlanProperties` for leaf scans and DML sinks.
pub(crate) fn single_partition_properties(schema: SchemaRef) -> Arc<PlanProperties> {
    Arc::new(PlanProperties::new(
        EquivalenceProperties::new(schema),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    ))
}

/// Output schema returned by `TableProvider::insert_into` (`count: UInt64`).
pub(crate) fn insert_count_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("count", DataType::UInt64, false)]))
}

/// Build the 1-row `count` batch returned at the end of an `INSERT INTO`.
pub(crate) fn insert_count_batch(count: u64) -> DfResult<RecordBatch> {
    Ok(RecordBatch::try_new(
        insert_count_schema(),
        vec![Arc::new(UInt64Array::from(vec![count]))],
    )?)
}

/// Extract a millisecond timestamp at `row` from a timestamp, integer, or ISO string column.
pub(crate) fn extract_ts_ms(array: &dyn Array, row: usize) -> DfResult<i64> {
    if array.is_null(row) {
        return exec_err!("INSERT timestamp column `ts` must not be NULL");
    }
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            Ok(array.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row))
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let s = array.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row);
            s.checked_mul(1_000)
                .ok_or_else(|| DataFusionError::Execution("INSERT timestamp overflows i64 milliseconds".to_owned()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Ok(array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).div_euclid(1_000))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Ok(array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row).div_euclid(1_000_000))
        }
        DataType::Int64 => Ok(array.as_any().downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::Utf8 => {
            let s = array.as_any().downcast_ref::<StringArray>().unwrap().value(row);
            parse_timestamp_millis(s)
                .ok_or_else(|| DataFusionError::Execution(format!("invalid timestamp literal '{s}'")))
        }
        DataType::LargeUtf8 => {
            let s = array.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row);
            parse_timestamp_millis(s)
                .ok_or_else(|| DataFusionError::Execution(format!("invalid timestamp literal '{s}'")))
        }
        DataType::Utf8View => {
            let s = array.as_any().downcast_ref::<StringViewArray>().unwrap().value(row);
            parse_timestamp_millis(s)
                .ok_or_else(|| DataFusionError::Execution(format!("invalid timestamp literal '{s}'")))
        }
        other => exec_err!("unsupported `ts` column type for INSERT: {other}"),
    }
}

/// Extract an optional `f64` from a numeric Arrow column.
pub(crate) fn extract_opt_f64(array: &dyn Array, row: usize) -> DfResult<Option<f64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Float64 => Ok(Some(array.as_any().downcast_ref::<Float64Array>().unwrap().value(row))),
        DataType::Float32 => Ok(Some(f64::from(array.as_any().downcast_ref::<Float32Array>().unwrap().value(row)))),
        DataType::Int64 => Ok(Some(array.as_any().downcast_ref::<Int64Array>().unwrap().value(row) as f64)),
        DataType::Int32 => Ok(Some(f64::from(array.as_any().downcast_ref::<Int32Array>().unwrap().value(row)))),
        DataType::Int16 => Ok(Some(f64::from(array.as_any().downcast_ref::<Int16Array>().unwrap().value(row)))),
        DataType::Int8 => Ok(Some(f64::from(array.as_any().downcast_ref::<Int8Array>().unwrap().value(row)))),
        DataType::UInt64 => Ok(Some(array.as_any().downcast_ref::<UInt64Array>().unwrap().value(row) as f64)),
        DataType::UInt32 => Ok(Some(f64::from(array.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)))),
        DataType::UInt16 => Ok(Some(f64::from(array.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)))),
        DataType::UInt8 => Ok(Some(f64::from(array.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)))),
        DataType::Null => Ok(None),
        other => exec_err!("cannot convert column type {other} to float"),
    }
}

/// Strictly convert a finite, integral `f64` into `i64` (rejecting NaN, Inf, fractions, and overflow).
pub(crate) fn checked_f64_to_i64(f: f64) -> DfResult<i64> {
    if !f.is_finite() {
        return exec_err!("cannot insert non-finite float ({f}) into int64/counter series");
    }
    if f.fract() != 0.0 {
        return exec_err!("cannot insert non-integer value ({f}) into int64/counter series");
    }
    if f < (i64::MIN as f64) || f >= 9_223_372_036_854_775_808.0 {
        return exec_err!("float value ({f}) out of range for int64/counter series");
    }
    Ok(f as i64)
}

/// Extract an optional `i64` from an integer/float Arrow column.
pub(crate) fn extract_opt_i64(array: &dyn Array, row: usize) -> DfResult<Option<i64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Int64 => Ok(Some(array.as_any().downcast_ref::<Int64Array>().unwrap().value(row))),
        DataType::Int32 => Ok(Some(i64::from(array.as_any().downcast_ref::<Int32Array>().unwrap().value(row)))),
        DataType::Int16 => Ok(Some(i64::from(array.as_any().downcast_ref::<Int16Array>().unwrap().value(row)))),
        DataType::Int8 => Ok(Some(i64::from(array.as_any().downcast_ref::<Int8Array>().unwrap().value(row)))),
        DataType::UInt64 => {
            let v = array.as_any().downcast_ref::<UInt64Array>().unwrap().value(row);
            Ok(Some(i64::try_from(v).map_err(|_| DataFusionError::Execution("u64 overflows i64".to_owned()))?))
        }
        DataType::UInt32 => Ok(Some(i64::from(array.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)))),
        DataType::UInt16 => Ok(Some(i64::from(array.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)))),
        DataType::UInt8 => Ok(Some(i64::from(array.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)))),
        DataType::Float64 => {
            let f = array.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            Ok(Some(checked_f64_to_i64(f)?))
        }
        DataType::Float32 => {
            let f = f64::from(array.as_any().downcast_ref::<Float32Array>().unwrap().value(row));
            Ok(Some(checked_f64_to_i64(f)?))
        }
        DataType::Null => Ok(None),
        other => exec_err!("cannot convert column type {other} to int64"),
    }
}

/// Extract an optional `bool` from a boolean/numeric Arrow column.
pub(crate) fn extract_opt_bool(array: &dyn Array, row: usize) -> DfResult<Option<bool>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Boolean => Ok(Some(array.as_any().downcast_ref::<BooleanArray>().unwrap().value(row))),
        DataType::Int64 => Ok(Some(array.as_any().downcast_ref::<Int64Array>().unwrap().value(row) != 0)),
        DataType::Float64 => Ok(Some(array.as_any().downcast_ref::<Float64Array>().unwrap().value(row) != 0.0)),
        DataType::Null => Ok(None),
        other => exec_err!("cannot convert column type {other} to bool"),
    }
}

/// Extract an optional `String` from a UTF-8 Arrow column.
pub(crate) fn extract_opt_str(array: &dyn Array, row: usize) -> DfResult<Option<String>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 => Ok(Some(array.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_owned())),
        DataType::LargeUtf8 => Ok(Some(array.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).to_owned())),
        DataType::Utf8View => Ok(Some(array.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_owned())),
        DataType::Null => Ok(None),
        other => exec_err!("cannot convert column type {other} to text"),
    }
}
