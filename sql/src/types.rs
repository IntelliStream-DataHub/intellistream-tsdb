// SPDX-License-Identifier: AGPL-3.0-only
//! Arrow schema builders, tsdb-to-Arrow RecordBatch conversion, Arrow-to-pgwire
//! row encoding (text and binary), and PostgreSQL parameter decoding.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, BooleanBuilder, Date32Array, Date64Array, Decimal128Array, Float32Array,
    Float32Builder, Float64Array, Float64Builder, Int8Array, Int16Array, Int32Array, Int64Array, Int64Builder,
    LargeStringArray, RecordBatch, StringArray, StringBuilder, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampMillisecondBuilder, TimestampNanosecondArray, TimestampSecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use pgwire::api::Type;
use pgwire::api::portal::Portal;
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;

use crate::backend::{BackendError, SeriesMeta, SeriesRows, SqlSeriesType, TsdbBackend, TypedValues};

/// Arrow schema for the `tsdb.series` metadata table.
pub fn series_table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("volume", DataType::Int32, false),
        Field::new("retention_ms", DataType::Int64, false),
    ]))
}

/// Arrow schema for the `tsdb.points` unified table.
pub fn points_table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("series", DataType::Utf8, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        Field::new("value", DataType::Float64, true),
        Field::new("int_value", DataType::Int64, true),
        Field::new("bool_value", DataType::Boolean, true),
        Field::new("state_value", DataType::Utf8, true),
    ]))
}

/// Arrow schema for a dynamic per-series table (`SELECT ts, value FROM "<series>"`).
pub fn per_series_table_schema(ty: SqlSeriesType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        Field::new("value", ty.per_series_arrow_type(), true),
    ]))
}

/// Resolve all distinct state codes present in `rows` into a local lookup map.
async fn resolve_state_codes(
    backend: &dyn TsdbBackend,
    series: &SeriesMeta,
    rows: &SeriesRows,
) -> DfResult<HashMap<u32, String>> {
    let mut map = HashMap::new();
    if let TypedValues::State(codes) = &rows.values {
        for (i, &code) in codes.iter().enumerate() {
            if rows.is_null(i) || code == 0 || map.contains_key(&code) {
                continue;
            }
            let name = match backend.state_name(series.id, code).await {
                Ok(n) => n,
                Err(BackendError::NotFound(_)) => format!("state#{code}"),
                Err(e) => return Err(e.into()),
            };
            map.insert(code, name);
        }
    }
    Ok(map)
}

/// Build an Arrow `RecordBatch` for the unified `points` table (respecting `projection`).
pub async fn rows_to_points_batch(
    backend: &dyn TsdbBackend,
    series: &SeriesMeta,
    rows: &SeriesRows,
    projection: Option<&[usize]>,
) -> DfResult<RecordBatch> {
    let full_schema = points_table_schema();
    let proj: Vec<usize> = match projection {
        Some(p) => p.to_vec(),
        None => (0..full_schema.fields().len()).collect(),
    };
    let projected_schema = Arc::new(full_schema.project(&proj)?);
    let n = rows.len();

    if proj.is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            projected_schema,
            vec![],
            &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)),
        )?);
    }

    let need_state = proj.contains(&5) && series.value_type == SqlSeriesType::State;
    let state_map = if need_state {
        resolve_state_codes(backend, series, rows).await?
    } else {
        HashMap::new()
    };

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(proj.len());
    for &col_idx in &proj {
        let array: ArrayRef = match col_idx {
            0 => {
                // series TEXT
                let mut b = StringBuilder::with_capacity(n, n * series.name.len());
                for _ in 0..n {
                    b.append_value(&series.name);
                }
                Arc::new(b.finish())
            }
            1 => {
                // ts TIMESTAMP_MS
                let mut b = TimestampMillisecondBuilder::with_capacity(n);
                for &t in &rows.ts {
                    b.append_value(t);
                }
                Arc::new(b.finish())
            }
            2 => {
                // value DOUBLE (numeric/counter/bool seamlessly widened to f64)
                let mut b = Float64Builder::with_capacity(n);
                match &rows.values {
                    TypedValues::Float32(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) { b.append_null(); } else { b.append_value(f64::from(x)); }
                        }
                    }
                    TypedValues::Float64(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                        }
                    }
                    TypedValues::Int64(v) | TypedValues::Counter(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) { b.append_null(); } else { b.append_value(x as f64); }
                        }
                    }
                    TypedValues::Bool(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value(if x { 1.0 } else { 0.0 });
                            }
                        }
                    }
                    TypedValues::State(_) => {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                }
                Arc::new(b.finish())
            }
            3 => {
                // int_value BIGINT
                let mut b = Int64Builder::with_capacity(n);
                match &rows.values {
                    TypedValues::Int64(v) | TypedValues::Counter(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                        }
                    }
                    _ => {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                }
                Arc::new(b.finish())
            }
            4 => {
                // bool_value BOOLEAN
                let mut b = BooleanBuilder::with_capacity(n);
                match &rows.values {
                    TypedValues::Bool(v) => {
                        for (i, &x) in v.iter().enumerate() {
                            if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                        }
                    }
                    _ => {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                }
                Arc::new(b.finish())
            }
            5 => {
                // state_value TEXT
                let mut b = StringBuilder::with_capacity(n, n * 8);
                match &rows.values {
                    TypedValues::State(codes) => {
                        for (i, &c) in codes.iter().enumerate() {
                            if rows.is_null(i) || c == 0 {
                                b.append_null();
                            } else if let Some(name) = state_map.get(&c) {
                                b.append_value(name);
                            } else {
                                b.append_value(format!("state#{c}"));
                            }
                        }
                    }
                    _ => {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                }
                Arc::new(b.finish())
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "invalid points projection index {other}"
                )));
            }
        };
        columns.push(array);
    }

    Ok(RecordBatch::try_new(projected_schema, columns)?)
}

/// Build an Arrow `RecordBatch` for a dynamic per-series table (`ts`, `value`).
pub async fn rows_to_per_series_batch(
    backend: &dyn TsdbBackend,
    series: &SeriesMeta,
    rows: &SeriesRows,
    projection: Option<&[usize]>,
) -> DfResult<RecordBatch> {
    let full_schema = per_series_table_schema(series.value_type);
    let proj: Vec<usize> = match projection {
        Some(p) => p.to_vec(),
        None => (0..full_schema.fields().len()).collect(),
    };
    let projected_schema = Arc::new(full_schema.project(&proj)?);
    let n = rows.len();

    if proj.is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            projected_schema,
            vec![],
            &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)),
        )?);
    }

    let state_map = if proj.contains(&1) && series.value_type == SqlSeriesType::State {
        resolve_state_codes(backend, series, rows).await?
    } else {
        HashMap::new()
    };

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(proj.len());
    for &col_idx in &proj {
        let array: ArrayRef = match col_idx {
            0 => {
                let mut b = TimestampMillisecondBuilder::with_capacity(n);
                for &t in &rows.ts {
                    b.append_value(t);
                }
                Arc::new(b.finish())
            }
            1 => match &rows.values {
                TypedValues::Float32(v) => {
                    let mut b = Float32Builder::with_capacity(n);
                    for (i, &x) in v.iter().enumerate() {
                        if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                    }
                    Arc::new(b.finish())
                }
                TypedValues::Float64(v) => {
                    let mut b = Float64Builder::with_capacity(n);
                    for (i, &x) in v.iter().enumerate() {
                        if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                    }
                    Arc::new(b.finish())
                }
                TypedValues::Int64(v) | TypedValues::Counter(v) => {
                    let mut b = Int64Builder::with_capacity(n);
                    for (i, &x) in v.iter().enumerate() {
                        if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                    }
                    Arc::new(b.finish())
                }
                TypedValues::Bool(v) => {
                    let mut b = BooleanBuilder::with_capacity(n);
                    for (i, &x) in v.iter().enumerate() {
                        if rows.is_null(i) { b.append_null(); } else { b.append_value(x); }
                    }
                    Arc::new(b.finish())
                }
                TypedValues::State(codes) => {
                    let mut b = StringBuilder::with_capacity(n, n * 8);
                    for (i, &c) in codes.iter().enumerate() {
                        if rows.is_null(i) || c == 0 {
                            b.append_null();
                        } else if let Some(name) = state_map.get(&c) {
                            b.append_value(name);
                        } else {
                            b.append_value(format!("state#{c}"));
                        }
                    }
                    Arc::new(b.finish())
                }
            },
            other => {
                return Err(DataFusionError::Plan(format!(
                    "invalid per-series projection index {other}"
                )));
            }
        };
        columns.push(array);
    }

    Ok(RecordBatch::try_new(projected_schema, columns)?)
}

/// Map an Arrow `DataType` to the closest PostgreSQL `Type` and wire size (`typlen`).
pub fn arrow_type_to_pg(dt: &DataType) -> (Type, i16) {
    match dt {
        DataType::Boolean => (Type::BOOL, 1),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => (Type::INT2, 2),
        DataType::Int32 | DataType::UInt16 => (Type::INT4, 4),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => (Type::INT8, 8),
        DataType::Float32 => (Type::FLOAT4, 4),
        DataType::Float64 => (Type::FLOAT8, 8),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (Type::TEXT, -1),
        DataType::Timestamp(_, Some(_)) => (Type::TIMESTAMPTZ, 8),
        DataType::Timestamp(_, None) => (Type::TIMESTAMP, 8),
        DataType::Date32 | DataType::Date64 => (Type::DATE, 4),
        DataType::Null => (Type::TEXT, -1),
        _ => (Type::TEXT, -1),
    }
}

/// Convert an Arrow `Schema` to `pgwire` `FieldInfo` descriptors with chosen formats.
pub fn arrow_schema_to_pg_fields(schema: &Schema, formats: &[FieldFormat]) -> Vec<FieldInfo> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let (pg_type, type_size) = arrow_type_to_pg(f.data_type());
            let fmt = formats.get(i).copied().unwrap_or(FieldFormat::Text);
            FieldInfo::new(f.name().clone(), None, None, pg_type, fmt).with_type_size(type_size)
        })
        .collect()
}

/// Encode all rows of a `RecordBatch` into PostgreSQL `DataRow` messages.
pub fn encode_record_batch(batch: &RecordBatch, fields: Arc<Vec<FieldInfo>>) -> PgWireResult<Vec<DataRow>> {
    let mut rows = Vec::with_capacity(batch.num_rows());
    let mut encoder = DataRowEncoder::new(Arc::clone(&fields));

    for row_idx in 0..batch.num_rows() {
        for col_idx in 0..batch.num_columns() {
            let array = batch.column(col_idx);
            encode_arrow_cell(&mut encoder, array.as_ref(), row_idx)?;
        }
        rows.push(encoder.take_row());
    }
    Ok(rows)
}

fn encode_arrow_cell(encoder: &mut DataRowEncoder, array: &dyn Array, row: usize) -> PgWireResult<()> {
    if array.is_null(row) {
        return encoder.encode_field(&None::<String>);
    }
    match array.data_type() {
        DataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::Int8 => {
            let a = array.as_any().downcast_ref::<Int8Array>().unwrap();
            encoder.encode_field(&i16::from(a.value(row)))
        }
        DataType::Int16 => {
            let a = array.as_any().downcast_ref::<Int16Array>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::UInt8 => {
            let a = array.as_any().downcast_ref::<UInt8Array>().unwrap();
            encoder.encode_field(&i16::from(a.value(row)))
        }
        DataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::UInt16 => {
            let a = array.as_any().downcast_ref::<UInt16Array>().unwrap();
            encoder.encode_field(&i32::from(a.value(row)))
        }
        DataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::UInt32 => {
            let a = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            encoder.encode_field(&i64::from(a.value(row)))
        }
        DataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            let v = i64::try_from(a.value(row)).unwrap_or(i64::MAX);
            encoder.encode_field(&v)
        }
        DataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::LargeUtf8 => {
            let a = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            encoder.encode_field(&a.value(row))
        }
        DataType::Timestamp(unit, tz) => {
            let dt = match unit {
                TimeUnit::Second => {
                    let a = array.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
                    DateTime::<Utc>::from_timestamp(a.value(row), 0)
                }
                TimeUnit::Millisecond => {
                    let a = array.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
                    DateTime::<Utc>::from_timestamp_millis(a.value(row))
                }
                TimeUnit::Microsecond => {
                    let a = array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                    DateTime::<Utc>::from_timestamp_micros(a.value(row))
                }
                TimeUnit::Nanosecond => {
                    let a = array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                    Some(DateTime::<Utc>::from_timestamp_nanos(a.value(row)))
                }
            };
            let dt = dt.ok_or_else(|| {
                PgWireError::ApiError(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "timestamp out of chrono range",
                )))
            })?;
            if tz.is_some() {
                encoder.encode_field(&dt)
            } else {
                encoder.encode_field(&dt.naive_utc())
            }
        }
        DataType::Date32 => {
            let a = array.as_any().downcast_ref::<Date32Array>().unwrap();
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let d = epoch + chrono::Duration::days(i64::from(a.value(row)));
            encoder.encode_field(&d)
        }
        DataType::Date64 => {
            let a = array.as_any().downcast_ref::<Date64Array>().unwrap();
            let dt = DateTime::<Utc>::from_timestamp_millis(a.value(row))
                .map(|d| d.date_naive())
                .unwrap_or_else(|| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());
            encoder.encode_field(&dt)
        }
        DataType::Decimal128(_, scale) => {
            let a = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let s = format_decimal_i128(a.value(row), *scale);
            encoder.encode_field(&s)
        }
        _ => {
            let s = datafusion::arrow::util::display::array_value_to_string(array, row)
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            encoder.encode_field(&s)
        }
    }
}

fn format_decimal_i128(val: i128, scale: i8) -> String {
    if scale <= 0 {
        return val.to_string();
    }
    let neg = val < 0;
    let abs = val.unsigned_abs();
    let div = 10u128.pow(scale as u32);
    let whole = abs / div;
    let frac = abs % div;
    let sign = if neg { "-" } else { "" };
    format!("{sign}{whole}.{frac:0>width$}", width = scale as usize)
}

/// Extract bound parameters from a `pgwire` [`Portal`] as DataFusion [`ScalarValue`]s.
pub fn extract_portal_params<S: Clone>(portal: &Portal<S>, param_types: &[Type]) -> PgWireResult<Vec<ScalarValue>> {
    let n = portal.parameter_len();
    let mut out = Vec::with_capacity(n);
    for idx in 0..n {
        let ty = param_types
            .get(idx)
            .cloned()
            .or_else(|| portal.statement.parameter_types.get(idx).and_then(|t| t.clone()))
            .unwrap_or(Type::TEXT);

        let sv = match ty {
            Type::BOOL => ScalarValue::Boolean(portal.parameter::<bool>(idx, &ty)?),
            Type::INT2 => ScalarValue::Int16(portal.parameter::<i16>(idx, &ty)?),
            Type::INT4 => ScalarValue::Int32(portal.parameter::<i32>(idx, &ty)?),
            Type::INT8 => ScalarValue::Int64(portal.parameter::<i64>(idx, &ty)?),
            Type::FLOAT4 => ScalarValue::Float32(portal.parameter::<f32>(idx, &ty)?),
            Type::FLOAT8 => ScalarValue::Float64(portal.parameter::<f64>(idx, &ty)?),
            Type::TIMESTAMP => {
                let v = portal.parameter::<NaiveDateTime>(idx, &ty)?;
                ScalarValue::TimestampMillisecond(v.map(|d| d.and_utc().timestamp_millis()), None)
            }
            Type::TIMESTAMPTZ => {
                let v = portal.parameter::<DateTime<FixedOffset>>(idx, &ty)?;
                ScalarValue::TimestampMillisecond(v.map(|d| d.timestamp_millis()), None)
            }
            _ => ScalarValue::Utf8(portal.parameter::<String>(idx, &ty)?),
        };
        out.push(sv);
    }
    Ok(out)
}

/// Parse an ISO-8601 timestamp/date string (no bare integer epoch fallback) into UTC milliseconds.
pub fn parse_iso_timestamp_millis(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(ndt.and_utc().timestamp_millis());
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        return d.and_hms_opt(0, 0, 0).map(|ndt| ndt.and_utc().timestamp_millis());
    }
    None
}

/// Parse an ISO-8601 timestamp string or integer epoch-ms string into UTC milliseconds.
pub fn parse_timestamp_millis(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    if let Ok(ms) = trimmed.parse::<i64>() {
        return Some(ms);
    }
    parse_iso_timestamp_millis(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::MemoryTsdbBackend;

    #[test]
    fn parse_timestamps_handles_iso_and_epoch() {
        assert_eq!(parse_timestamp_millis("2026-01-01T00:00:00Z"), Some(1_767_225_600_000));
        assert_eq!(parse_timestamp_millis("2026-01-01 00:00:00.250"), Some(1_767_225_600_250));
        assert_eq!(parse_timestamp_millis("2026-01-01"), Some(1_767_225_600_000));
        assert_eq!(parse_timestamp_millis("1700000000000"), Some(1_700_000_000_000));
        assert_eq!(parse_timestamp_millis("not-a-timestamp"), None);
    }

    #[tokio::test]
    async fn rows_to_points_and_per_series_all_types() {
        let backend = MemoryTsdbBackend::new();
        let meta = backend.add_series("req.count", SqlSeriesType::Counter, 0, 0, false);
        backend
            .insert_rows(
                &meta,
                &[1_000, 1_000, 2_000],
                &TypedValues::Counter(vec![5, 7, 3]),
                None,
            )
            .await
            .unwrap();
        let rows = backend.query_rows(&meta, Default::default()).await.unwrap();
        assert_eq!(rows.ts, vec![1_000, 2_000]);
        assert_eq!(rows.values, TypedValues::Counter(vec![12, 3]));

        let pts = rows_to_points_batch(&backend, &meta, &rows, None).await.unwrap();
        assert_eq!(pts.num_rows(), 2);
        let vals = pts.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        let ints = pts.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(vals.value(0), 12.0);
        assert_eq!(ints.value(0), 12);
        assert_eq!(ints.value(1), 3);

        let per = rows_to_per_series_batch(&backend, &meta, &rows, None).await.unwrap();
        assert_eq!(per.num_columns(), 2);
        let pvals = per.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(pvals.value(0), 12);
    }

    #[test]
    fn arrow_type_mapping_and_pg_encoding() {
        assert_eq!(arrow_type_to_pg(&DataType::Float64), (Type::FLOAT8, 8));
        assert_eq!(arrow_type_to_pg(&DataType::Int64), (Type::INT8, 8));
        assert_eq!(
            arrow_type_to_pg(&DataType::Timestamp(TimeUnit::Millisecond, None)),
            (Type::TIMESTAMP, 8)
        );
        let schema = points_table_schema();
        let fields = Arc::new(arrow_schema_to_pg_fields(
            &schema,
            &[
                FieldFormat::Text,
                FieldFormat::Binary,
                FieldFormat::Binary,
                FieldFormat::Binary,
                FieldFormat::Binary,
                FieldFormat::Text,
            ],
        ));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["cpu.host1"])),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_000])),
                Arc::new(Float64Array::from(vec![Some(42.5)])),
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(BooleanArray::from(vec![None])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let encoded = encode_record_batch(&batch, fields).unwrap();
        assert_eq!(encoded.len(), 1);
    }
}
