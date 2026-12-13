// SPDX-License-Identifier: AGPL-3.0-only
//! Scalar UDFs registered in `tsdb-sql`:
//! - `time_bucket(interval, ts [, origin])` for time-series GROUP BY queries
//! - PostgreSQL introspection helpers (`version`, `current_database`, `current_schema`,
//!   `current_schemas`, `pg_table_is_visible`, `pg_get_userbyid`, `pg_encoding_to_char`)

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, LargeStringArray, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampMillisecondBuilder,
    TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

/// Parse a human-friendly interval string into positive milliseconds.
///
/// Accepts PostgreSQL-style strings (`'5 minutes'`, `'1 hour'`, `'30 seconds'`,
/// `'1 day'`, `'1 week'`, `'500 milliseconds'`, `'1h 30m'`) as well as concise
/// shorthands (`'5m'`, `'1h'`, `'30s'`, `'250ms'`, `'1d'`, `'1w'`).
pub fn parse_interval_millis(input: &str) -> DfResult<i64> {
    let s = input.trim();
    if s.is_empty() {
        return exec_err!("time_bucket interval must not be empty");
    }

    let mut total_ms: i64 = 0;
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut parsed_any = false;

    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let num_start = i;
        if bytes[i] == b'+' || bytes[i] == b'-' {
            i += 1;
        }
        let digit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == digit_start {
            return exec_err!("invalid time_bucket interval '{input}'");
        }
        let count: i64 = s[num_start..i]
            .parse()
            .map_err(|_| DataFusionError::Execution(format!("invalid number in time_bucket interval '{input}'")))?;

        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        if i == unit_start {
            return exec_err!("missing time unit in time_bucket interval '{input}'");
        }
        let unit = s[unit_start..i].to_ascii_lowercase();
        let unit_ms: i64 = match unit.as_str() {
            "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => 1,
            "s" | "sec" | "secs" | "second" | "seconds" => 1_000,
            "m" | "min" | "mins" | "minute" | "minutes" => 60_000,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000,
            "d" | "day" | "days" => 86_400_000,
            "w" | "wk" | "wks" | "week" | "weeks" => 604_800_000,
            _ => return exec_err!("unsupported time_bucket unit '{unit}' in '{input}'"),
        };

        let part = count
            .checked_mul(unit_ms)
            .ok_or_else(|| DataFusionError::Execution(format!("time_bucket interval overflow: '{input}'")))?;
        total_ms = total_ms
            .checked_add(part)
            .ok_or_else(|| DataFusionError::Execution(format!("time_bucket interval overflow: '{input}'")))?;
        parsed_any = true;
    }

    if !parsed_any || total_ms <= 0 {
        return exec_err!("time_bucket interval must be positive, got '{input}'");
    }
    Ok(total_ms)
}

/// Floor `ts_ms` into the bucket of width `width_ms` anchored at `origin_ms`.
#[inline]
pub fn bucket_timestamp_ms(ts_ms: i64, width_ms: i64, origin_ms: i64) -> i64 {
    let delta = ts_ms.wrapping_sub(origin_ms);
    let rem = delta.rem_euclid(width_ms);
    ts_ms.wrapping_sub(rem)
}

/// `time_bucket(interval, ts [, origin])` scalar UDF.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeBucketUdf {
    signature: Signature,
}

impl TimeBucketUdf {
    pub fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Immutable) }
    }
}

impl Default for TimeBucketUdf {
    fn default() -> Self {
        Self::new()
    }
}

fn scalar_interval_ms(sv: &ScalarValue) -> DfResult<Option<i64>> {
    match sv {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            Ok(Some(parse_interval_millis(s)?))
        }
        ScalarValue::Utf8(None) | ScalarValue::LargeUtf8(None) | ScalarValue::Utf8View(None) | ScalarValue::Null => {
            Ok(None)
        }
        ScalarValue::IntervalDayTime(Some(v)) => {
            let ms = i64::from(v.days)
                .checked_mul(86_400_000)
                .and_then(|d| d.checked_add(i64::from(v.milliseconds)))
                .ok_or_else(|| DataFusionError::Execution("time_bucket interval overflow".to_owned()))?;
            if ms <= 0 {
                return exec_err!("time_bucket interval must be positive");
            }
            Ok(Some(ms))
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            if v.months != 0 {
                return exec_err!("time_bucket does not support month-based intervals; use days/hours/minutes/seconds");
            }
            let ms = i64::from(v.days)
                .checked_mul(86_400_000)
                .and_then(|d| d.checked_add(v.nanoseconds / 1_000_000))
                .ok_or_else(|| DataFusionError::Execution("time_bucket interval overflow".to_owned()))?;
            if ms <= 0 {
                return exec_err!("time_bucket interval must be positive");
            }
            Ok(Some(ms))
        }
        other => exec_err!("time_bucket first argument must be an interval string or INTERVAL, got {other:?}"),
    }
}

fn array_interval_ms_at(arr: &dyn Array, idx: usize) -> DfResult<Option<i64>> {
    if arr.is_null(idx) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Some(parse_interval_millis(a.value(idx))?))
        }
        DataType::LargeUtf8 => {
            let a = arr.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Ok(Some(parse_interval_millis(a.value(idx))?))
        }
        DataType::Utf8View => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            Ok(Some(parse_interval_millis(a.value(idx))?))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let a = arr.as_any().downcast_ref::<IntervalDayTimeArray>().unwrap();
            let v = a.value(idx);
            let ms = i64::from(v.days)
                .checked_mul(86_400_000)
                .and_then(|d| d.checked_add(i64::from(v.milliseconds)))
                .ok_or_else(|| DataFusionError::Execution("time_bucket interval overflow".to_owned()))?;
            if ms <= 0 {
                return exec_err!("time_bucket interval must be positive");
            }
            Ok(Some(ms))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let a = arr.as_any().downcast_ref::<IntervalMonthDayNanoArray>().unwrap();
            let v = a.value(idx);
            if v.months != 0 {
                return exec_err!("time_bucket does not support month-based intervals");
            }
            let ms = i64::from(v.days)
                .checked_mul(86_400_000)
                .and_then(|d| d.checked_add(v.nanoseconds / 1_000_000))
                .ok_or_else(|| DataFusionError::Execution("time_bucket interval overflow".to_owned()))?;
            if ms <= 0 {
                return exec_err!("time_bucket interval must be positive");
            }
            Ok(Some(ms))
        }
        other => exec_err!("time_bucket first argument must be interval string or INTERVAL, got {other}"),
    }
}

fn scalar_ts_ms(sv: &ScalarValue) -> DfResult<Option<i64>> {
    match sv {
        ScalarValue::TimestampSecond(v, _) => match v {
            Some(s) => Ok(Some(
                s.checked_mul(1_000)
                    .ok_or_else(|| DataFusionError::Execution("time_bucket timestamp overflow".to_owned()))?,
            )),
            None => Ok(None),
        },
        ScalarValue::TimestampMillisecond(v, _) => Ok(*v),
        ScalarValue::TimestampMicrosecond(v, _) => Ok(v.map(|us| us.div_euclid(1_000))),
        ScalarValue::TimestampNanosecond(v, _) => Ok(v.map(|ns| ns.div_euclid(1_000_000))),
        ScalarValue::Int64(v) => Ok(*v),
        ScalarValue::Null => Ok(None),
        other => exec_err!("time_bucket timestamp argument must be TIMESTAMP or BIGINT, got {other:?}"),
    }
}

fn array_ts_ms_at(arr: &dyn Array, idx: usize) -> DfResult<Option<i64>> {
    if arr.is_null(idx) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            let a = arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
            let ms = a
                .value(idx)
                .checked_mul(1_000)
                .ok_or_else(|| DataFusionError::Execution("time_bucket timestamp overflow".to_owned()))?;
            Ok(Some(ms))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let a = arr.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
            Ok(Some(a.value(idx)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let a = arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            Ok(Some(a.value(idx).div_euclid(1_000)))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let a = arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            Ok(Some(a.value(idx).div_euclid(1_000_000)))
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Some(a.value(idx)))
        }
        other => exec_err!("time_bucket timestamp argument must be TIMESTAMP or BIGINT, got {other}"),
    }
}

impl ScalarUDFImpl for TimeBucketUdf {
    fn name(&self) -> &str {
        "time_bucket"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        if arg_types.len() < 2 || arg_types.len() > 3 {
            return plan_err!(
                "time_bucket expects 2 or 3 arguments (interval, ts [, origin]), got {}",
                arg_types.len()
            );
        }
        let tz = match &arg_types[1] {
            DataType::Timestamp(_, tz) => tz.clone(),
            DataType::Int64 | DataType::Null => None,
            other => {
                return plan_err!(
                    "time_bucket second argument must be TIMESTAMP or BIGINT, got {other}"
                );
            }
        };
        Ok(DataType::Timestamp(TimeUnit::Millisecond, tz))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let tz = match args.return_type() {
            DataType::Timestamp(_, tz) => tz.clone(),
            _ => None,
        };

        let origin_ms = match args.args.get(2) {
            None => 0i64,
            Some(ColumnarValue::Scalar(sv)) => scalar_ts_ms(sv)?.unwrap_or(0),
            Some(ColumnarValue::Array(arr)) => {
                if arr.is_empty() { 0 } else { array_ts_ms_at(arr.as_ref(), 0)?.unwrap_or(0) }
            }
        };

        // Fast path: scalar interval + scalar timestamp.
        if let (ColumnarValue::Scalar(iv_sv), ColumnarValue::Scalar(ts_sv)) = (&args.args[0], &args.args[1]) {
            let out = match (scalar_interval_ms(iv_sv)?, scalar_ts_ms(ts_sv)?) {
                (Some(w), Some(t)) => Some(bucket_timestamp_ms(t, w, origin_ms)),
                _ => None,
            };
            return Ok(ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(out, tz)));
        }

        let n = args.number_rows;
        let mut builder = TimestampMillisecondBuilder::with_capacity(n);

        // Common fast path: scalar interval + array timestamp.
        if let (ColumnarValue::Scalar(iv_sv), ColumnarValue::Array(ts_arr)) = (&args.args[0], &args.args[1]) {
            let width = scalar_interval_ms(iv_sv)?;
            match width {
                None => {
                    for _ in 0..ts_arr.len() {
                        builder.append_null();
                    }
                }
                Some(w) => {
                    if let Some(ts_ms_arr) = ts_arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
                        for i in 0..ts_ms_arr.len() {
                            if ts_ms_arr.is_null(i) {
                                builder.append_null();
                            } else {
                                builder.append_value(bucket_timestamp_ms(ts_ms_arr.value(i), w, origin_ms));
                            }
                        }
                    } else {
                        for i in 0..ts_arr.len() {
                            match array_ts_ms_at(ts_arr.as_ref(), i)? {
                                Some(t) => builder.append_value(bucket_timestamp_ms(t, w, origin_ms)),
                                None => builder.append_null(),
                            }
                        }
                    }
                }
            }
            let arr: ArrayRef = Arc::new(builder.finish().with_timezone_opt(tz));
            return Ok(ColumnarValue::Array(arr));
        }

        // General path: expand both to arrays of length `n`.
        let iv_arr = args.args[0].clone().into_array(n)?;
        let ts_arr = args.args[1].clone().into_array(n)?;
        for i in 0..n {
            match (array_interval_ms_at(iv_arr.as_ref(), i)?, array_ts_ms_at(ts_arr.as_ref(), i)?) {
                (Some(w), Some(t)) => builder.append_value(bucket_timestamp_ms(t, w, origin_ms)),
                _ => builder.append_null(),
            }
        }
        let arr: ArrayRef = Arc::new(builder.finish().with_timezone_opt(tz));
        Ok(ColumnarValue::Array(arr))
    }
}

/// Build the `time_bucket` DataFusion [`ScalarUDF`].
pub fn time_bucket_udf() -> ScalarUDF {
    ScalarUDF::from(TimeBucketUdf::new())
}

/// Simple constant-string UDF helper for PostgreSQL introspection (`version()`, `current_database()`, etc.).
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConstStringUdf {
    name: &'static str,
    value: &'static str,
    signature: Signature,
}

impl ConstStringUdf {
    fn new(name: &'static str, value: &'static str) -> Self {
        Self { name, value, signature: Signature::variadic_any(Volatility::Stable) }
    }
}

impl ScalarUDFImpl for ConstStringUdf {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(self.value.to_owned()))))
    }
}

/// `pg_table_is_visible(oid)` — returns `true` for all tables in `tsdb`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgTableIsVisibleUdf {
    signature: Signature,
}

impl PgTableIsVisibleUdf {
    fn new() -> Self {
        Self { signature: Signature::variadic_any(Volatility::Stable) }
    }
}

impl ScalarUDFImpl for PgTableIsVisibleUdf {
    fn name(&self) -> &str {
        "pg_table_is_visible"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
    }
}

/// All PostgreSQL compatibility scalar UDFs (`version`, `current_database`, `current_schema`, etc.).
pub fn pg_compat_udfs() -> Vec<ScalarUDF> {
    vec![
        ScalarUDF::from(ConstStringUdf::new(
            "version",
            concat!("PostgreSQL 16.0 on tsdb-sql ", env!("CARGO_PKG_VERSION"), " (Apache DataFusion)"),
        )),
        ScalarUDF::from(ConstStringUdf::new("current_database", "tsdb")),
        ScalarUDF::from(ConstStringUdf::new("current_schema", "tsdb")),
        ScalarUDF::from(ConstStringUdf::new("current_schemas", "{tsdb}")),
        ScalarUDF::from(ConstStringUdf::new("current_user", "tsdb")),
        ScalarUDF::from(ConstStringUdf::new("session_user", "tsdb")),
        ScalarUDF::from(ConstStringUdf::new("pg_get_userbyid", "tsdb")),
        ScalarUDF::from(ConstStringUdf::new("pg_encoding_to_char", "UTF8")),
        ScalarUDF::from(ConstStringUdf::new("format_type", "text")),
        ScalarUDF::from(PgTableIsVisibleUdf::new()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[test]
    fn parse_interval_variants() {
        assert_eq!(parse_interval_millis("500ms").unwrap(), 500);
        assert_eq!(parse_interval_millis("30 seconds").unwrap(), 30_000);
        assert_eq!(parse_interval_millis("1 minute").unwrap(), 60_000);
        assert_eq!(parse_interval_millis("5 minutes").unwrap(), 300_000);
        assert_eq!(parse_interval_millis("5m").unwrap(), 300_000);
        assert_eq!(parse_interval_millis("1 hour").unwrap(), 3_600_000);
        assert_eq!(parse_interval_millis("1h 30m").unwrap(), 5_400_000);
        assert_eq!(parse_interval_millis("1 day").unwrap(), 86_400_000);
        assert_eq!(parse_interval_millis("1 week").unwrap(), 604_800_000);
        assert!(parse_interval_millis("").is_err());
        assert!(parse_interval_millis("0 seconds").is_err());
        assert!(parse_interval_millis("-5 minutes").is_err());
        assert!(parse_interval_millis("5 lightyears").is_err());
    }

    #[test]
    fn bucket_math_positive_and_negative_timestamps() {
        assert_eq!(bucket_timestamp_ms(300_000, 300_000, 0), 300_000);
        assert_eq!(bucket_timestamp_ms(599_999, 300_000, 0), 300_000);
        assert_eq!(bucket_timestamp_ms(600_000, 300_000, 0), 600_000);
        // Pre-epoch negative timestamp floors toward -inf
        assert_eq!(bucket_timestamp_ms(-1, 60_000, 0), -60_000);
        assert_eq!(bucket_timestamp_ms(-60_000, 60_000, 0), -60_000);
    }

    #[tokio::test]
    async fn time_bucket_sql_execution() {
        let ctx = SessionContext::new();
        ctx.register_udf(time_bucket_udf());

        let df = ctx
            .sql("SELECT time_bucket('5 minutes', to_timestamp_millis(350000)) AS b")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(col.value(0), 300_000);

        let df_iv = ctx
            .sql("SELECT time_bucket(INTERVAL '1 minute', to_timestamp_millis(125000)) AS b")
            .await
            .unwrap();
        let batches_iv = df_iv.collect().await.unwrap();
        let col_iv = batches_iv[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(col_iv.value(0), 120_000);
    }
}
