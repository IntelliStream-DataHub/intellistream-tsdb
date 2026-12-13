// SPDX-License-Identifier: AGPL-3.0-only
//! Predicate pushdown extraction for `tsdb.points` and per-series tables.
//!
//! Converts DataFusion filter [`Expr`] trees into exact tsdb series filters and
//! half-open millisecond timestamp bounds `[start_ms, end_ms)` so queries avoid
//! full-scanning all time or all series.

use std::collections::BTreeSet;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{Between, BinaryExpr, Cast, Expr, Operator, TableProviderFilterPushDown, TryCast};

use crate::backend::TsdbQueryRange;
use crate::types::parse_iso_timestamp_millis;

/// Pushed-down filter on the `series` column of `tsdb.points`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SeriesFilter {
    /// No series restriction was pushed down (scan all series).
    #[default]
    Any,
    /// Restrict scan to exactly this set of series names (empty means unsatisfiable).
    Exact(BTreeSet<String>),
}

impl SeriesFilter {
    /// Intersect this series filter with another (`AND`).
    pub fn intersect(&mut self, other: SeriesFilter) {
        match (std::mem::take(self), other) {
            (SeriesFilter::Any, o) => *self = o,
            (s, SeriesFilter::Any) => *self = s,
            (SeriesFilter::Exact(a), SeriesFilter::Exact(b)) => {
                *self = SeriesFilter::Exact(a.intersection(&b).cloned().collect());
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, SeriesFilter::Exact(set) if set.is_empty())
    }
}

/// Half-open timestamp range `[start_ms, end_ms)` extracted from predicates on `ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start_ms: i64,
    pub end_ms: i64,
}

impl Default for TimeRange {
    fn default() -> Self {
        Self { start_ms: i64::MIN, end_ms: i64::MAX }
    }
}

impl TimeRange {
    pub fn is_empty(&self) -> bool {
        self.start_ms >= self.end_ms
    }

    pub fn to_query_range(&self, limit: Option<u64>) -> TsdbQueryRange {
        TsdbQueryRange { start_ms: self.start_ms, end_ms: self.end_ms, limit }
    }

    /// Apply `ts <op> (ms, rem_ns)` where `0 <= rem_ns < 1_000_000`.
    /// Because tsdb stores integer millisecond timestamps, sub-millisecond fractional
    /// parts fold into exact millisecond boundaries.
    pub fn constrain(&mut self, op: Operator, ts: TimestampPoint) {
        let TimestampPoint { ms, rem_ns } = ts;
        match op {
            Operator::GtEq => {
                // ts >= ms + frac  <=>  ts >= (frac > 0 ? ms + 1 : ms)
                let lo = if rem_ns > 0 { ms.checked_add(1) } else { Some(ms) };
                match lo {
                    Some(v) => self.start_ms = self.start_ms.max(v),
                    None => self.make_empty(),
                }
            }
            Operator::Gt => {
                // ts > ms + frac  <=>  ts >= ms + 1 (whether frac == 0 or frac > 0)
                match ms.checked_add(1) {
                    Some(v) => self.start_ms = self.start_ms.max(v),
                    None => self.make_empty(),
                }
            }
            Operator::Lt => {
                // ts < ms + frac  <=>  if frac > 0: ts <= ms <=> ts < ms + 1; else ts < ms
                let hi = if rem_ns > 0 { ms.saturating_add(1) } else { ms };
                self.end_ms = self.end_ms.min(hi);
            }
            Operator::LtEq => {
                // ts <= ms + frac  <=>  ts <= ms  <=>  ts < ms + 1
                // (Note: tsdb forbids timestamps == i64::MAX, so saturating_add(1) == i64::MAX is exact.)
                let hi = ms.saturating_add(1);
                self.end_ms = self.end_ms.min(hi);
            }
            Operator::Eq => {
                if rem_ns > 0 || ms == i64::MAX {
                    self.make_empty();
                } else {
                    self.start_ms = self.start_ms.max(ms);
                    self.end_ms = self.end_ms.min(ms.saturating_add(1));
                }
            }
            _ => {}
        }
    }

    fn make_empty(&mut self) {
        self.start_ms = 0;
        self.end_ms = 0;
    }
}

/// Extracted pushdown state for `tsdb.points`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PointsPushdown {
    pub series: SeriesFilter,
    pub range: TimeRange,
    pub all_exact: bool,
}

/// Extracted pushdown state for a dynamic per-series table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PerSeriesPushdown {
    pub range: TimeRange,
    pub all_exact: bool,
}

/// Exact UTC timestamp split into floor milliseconds and non-negative remainder nanoseconds (`0..1_000_000`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampPoint {
    pub ms: i64,
    pub rem_ns: u32,
}

impl TimestampPoint {
    pub fn from_millis(ms: i64) -> Self {
        Self { ms, rem_ns: 0 }
    }

    fn from_micros(us: i64) -> Self {
        let ms = us.div_euclid(1_000);
        let rem_us = us.rem_euclid(1_000) as u32;
        Self { ms, rem_ns: rem_us * 1_000 }
    }

    fn from_nanos(ns: i64) -> Self {
        let ms = ns.div_euclid(1_000_000);
        let rem_ns = ns.rem_euclid(1_000_000) as u32;
        Self { ms, rem_ns }
    }
}

/// Unwrap only lossless casts around the `series` column (string-to-string casts or aliases).
fn is_series_col(expr: &Expr) -> bool {
    match expr {
        Expr::Column(c) => c.name == "series",
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                && is_series_col(expr)
        }
        Expr::Alias(a) => is_series_col(&a.expr),
        _ => false,
    }
}

/// Unwrap only lossless casts around the `ts` column (`Timestamp(Millisecond, None)`).
///
/// Only casts to `Millisecond`, `Microsecond`, or `Nanosecond` with `tz = None` preserve
/// the exact millisecond timestamp value. Lossy casts such as `ts::date` (`Date32`/`Date64`),
/// `ts::timestamp(0)` (`Timestamp(Second, _)`), timezone-changing casts, or `CAST(ts AS TEXT)`
/// MUST NOT be unwrapped.
fn is_ts_col(expr: &Expr) -> bool {
    match expr {
        Expr::Column(c) => c.name == "ts",
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            matches!(
                field.data_type(),
                DataType::Timestamp(
                    TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                    None
                )
            ) && is_ts_col(expr)
        }
        Expr::Alias(a) => is_ts_col(&a.expr),
        _ => false,
    }
}

/// Extract a string literal, unwrapping string-to-string `Cast`/`TryCast`.
fn extract_string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(
            ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)),
            _,
        ) => Some(s.clone()),
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            if matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
                extract_string_literal(expr)
            } else {
                None
            }
        }
        Expr::Alias(a) => extract_string_literal(&a.expr),
        _ => None,
    }
}

/// Extract a timestamp literal as `(ms, rem_ns)`, unwrapping timestamp `Cast`/`TryCast`.
fn extract_timestamp_literal(expr: &Expr) -> Option<TimestampPoint> {
    match expr {
        Expr::Literal(sv, _) => match sv {
            ScalarValue::TimestampSecond(Some(s), _) => {
                Some(TimestampPoint::from_millis(s.checked_mul(1_000)?))
            }
            ScalarValue::TimestampMillisecond(Some(ms), _) => Some(TimestampPoint::from_millis(*ms)),
            ScalarValue::TimestampMicrosecond(Some(us), _) => Some(TimestampPoint::from_micros(*us)),
            ScalarValue::TimestampNanosecond(Some(ns), _) => Some(TimestampPoint::from_nanos(*ns)),
            ScalarValue::Date32(Some(days)) => {
                Some(TimestampPoint::from_millis(i64::from(*days).checked_mul(86_400_000)?))
            }
            ScalarValue::Date64(Some(ms)) => Some(TimestampPoint::from_millis(*ms)),
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => parse_iso_timestamp_millis(s).map(TimestampPoint::from_millis),
            _ => None,
        },
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            if matches!(
                field.data_type(),
                DataType::Timestamp(
                    TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                    None
                )
            ) {
                extract_timestamp_literal(expr)
            } else {
                None
            }
        }
        Expr::Alias(a) => extract_timestamp_literal(&a.expr),
        _ => None,
    }
}

fn flip_comparison(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

/// Try to extract a union of series names from `series = 'a'`, `series IN (...)`, or `OR` chains of those.
fn extract_series_or_set(expr: &Expr) -> Option<BTreeSet<String>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => {
            if is_series_col(left) {
                let s = extract_string_literal(right)?;
                return Some(BTreeSet::from([s]));
            }
            if is_series_col(right) {
                let s = extract_string_literal(left)?;
                return Some(BTreeSet::from([s]));
            }
            None
        }
        Expr::InList(InList { expr, list, negated: false }) => {
            if !is_series_col(expr) {
                return None;
            }
            let mut set = BTreeSet::new();
            for item in list {
                set.insert(extract_string_literal(item)?);
            }
            Some(set)
        }
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            let mut a = extract_series_or_set(left)?;
            let b = extract_series_or_set(right)?;
            a.extend(b);
            Some(a)
        }
        _ => None,
    }
}

/// Try to extract a timestamp bound `(op, TimestampPoint)` from a single binary comparison on `ts`.
fn extract_ts_comparison(expr: &Expr) -> Option<(Operator, TimestampPoint)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    if !matches!(
        op,
        Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return None;
    }
    if is_ts_col(left) {
        let ts = extract_timestamp_literal(right)?;
        return Some((*op, ts));
    }
    if is_ts_col(right) {
        let ts = extract_timestamp_literal(left)?;
        return Some((flip_comparison(*op)?, ts));
    }
    None
}

/// Try to extract `ts BETWEEN low AND high` (non-negated).
fn extract_ts_between(expr: &Expr) -> Option<(TimestampPoint, TimestampPoint)> {
    let Expr::Between(Between { expr, negated: false, low, high }) = expr else {
        return None;
    };
    if !is_ts_col(expr) {
        return None;
    }
    let lo = extract_timestamp_literal(low)?;
    let hi = extract_timestamp_literal(high)?;
    Some((lo, hi))
}

fn classify_filter(expr: &Expr, allow_series: bool) -> TableProviderFilterPushDown {
    if let Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) = expr {
        let l = classify_filter(left, allow_series);
        let r = classify_filter(right, allow_series);
        return match (l, r) {
            (TableProviderFilterPushDown::Exact, TableProviderFilterPushDown::Exact) => {
                TableProviderFilterPushDown::Exact
            }
            (TableProviderFilterPushDown::Unsupported, TableProviderFilterPushDown::Unsupported) => {
                TableProviderFilterPushDown::Unsupported
            }
            _ => TableProviderFilterPushDown::Inexact,
        };
    }

    if allow_series && extract_series_or_set(expr).is_some() {
        return TableProviderFilterPushDown::Exact;
    }
    if extract_ts_comparison(expr).is_some() || extract_ts_between(expr).is_some() {
        return TableProviderFilterPushDown::Exact;
    }
    TableProviderFilterPushDown::Unsupported
}

/// Classify a filter expression for `TableProvider::supports_filters_pushdown` on `tsdb.points`.
pub fn classify_points_filter(expr: &Expr) -> TableProviderFilterPushDown {
    classify_filter(expr, true)
}

/// Classify a filter expression for `TableProvider::supports_filters_pushdown` on a per-series table.
pub fn classify_per_series_filter(expr: &Expr) -> TableProviderFilterPushDown {
    classify_filter(expr, false)
}

fn apply_expr_to_points(expr: &Expr, out: &mut PointsPushdown) {
    if let Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) = expr {
        apply_expr_to_points(left, out);
        apply_expr_to_points(right, out);
        return;
    }
    if let Some(set) = extract_series_or_set(expr) {
        out.series.intersect(SeriesFilter::Exact(set));
        return;
    }
    if let Some((op, ts)) = extract_ts_comparison(expr) {
        out.range.constrain(op, ts);
        return;
    }
    if let Some((lo, hi)) = extract_ts_between(expr) {
        out.range.constrain(Operator::GtEq, lo);
        out.range.constrain(Operator::LtEq, hi);
        return;
    }
    out.all_exact = false;
}

fn apply_expr_to_per_series(expr: &Expr, out: &mut PerSeriesPushdown) {
    if let Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) = expr {
        apply_expr_to_per_series(left, out);
        apply_expr_to_per_series(right, out);
        return;
    }
    if let Some((op, ts)) = extract_ts_comparison(expr) {
        out.range.constrain(op, ts);
        return;
    }
    if let Some((lo, hi)) = extract_ts_between(expr) {
        out.range.constrain(Operator::GtEq, lo);
        out.range.constrain(Operator::LtEq, hi);
        return;
    }
    out.all_exact = false;
}

/// Extract pushed-down series and timestamp bounds from filter expressions on `tsdb.points`.
pub fn extract_points_pushdown(filters: &[Expr]) -> PointsPushdown {
    let mut out = PointsPushdown { series: SeriesFilter::Any, range: TimeRange::default(), all_exact: true };
    for f in filters {
        apply_expr_to_points(f, &mut out);
    }
    out
}

/// Extract pushed-down timestamp bounds from filter expressions on a dynamic per-series table.
pub fn extract_per_series_pushdown(filters: &[Expr]) -> PerSeriesPushdown {
    let mut out = PerSeriesPushdown { range: TimeRange::default(), all_exact: true };
    for f in filters {
        apply_expr_to_per_series(f, &mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    fn ts_ms(ms: i64) -> Expr {
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(ms), None), None)
    }

    fn ts_ns(ns: i64) -> Expr {
        Expr::Literal(ScalarValue::TimestampNanosecond(Some(ns), None), None)
    }

    #[test]
    fn series_eq_in_and_or_pushdown() {
        let f1 = col("series").eq(lit("cpu.host1"));
        assert_eq!(classify_points_filter(&f1), TableProviderFilterPushDown::Exact);
        let p = extract_points_pushdown(&[f1]);
        assert_eq!(p.series, SeriesFilter::Exact(BTreeSet::from(["cpu.host1".to_owned()])));
        assert!(p.all_exact);

        let f_in = col("series").in_list(vec![lit("a"), lit("b")], false);
        assert_eq!(classify_points_filter(&f_in), TableProviderFilterPushDown::Exact);
        let p = extract_points_pushdown(&[f_in]);
        assert_eq!(p.series, SeriesFilter::Exact(BTreeSet::from(["a".to_owned(), "b".to_owned()])));

        let f_or = col("series").eq(lit("x")).or(col("series").eq(lit("y")));
        assert_eq!(classify_points_filter(&f_or), TableProviderFilterPushDown::Exact);
        let p = extract_points_pushdown(&[f_or]);
        assert_eq!(p.series, SeriesFilter::Exact(BTreeSet::from(["x".to_owned(), "y".to_owned()])));

        // Conflicting AND -> empty series set
        let f_conflict = col("series").eq(lit("a")).and(col("series").eq(lit("b")));
        let p = extract_points_pushdown(&[f_conflict]);
        assert!(p.series.is_empty());
    }

    #[test]
    fn timestamp_bounds_and_between_pushdown() {
        let f = col("ts").gt_eq(ts_ms(1_000)).and(col("ts").lt(ts_ms(5_000)));
        assert_eq!(classify_per_series_filter(&f), TableProviderFilterPushDown::Exact);
        let p = extract_per_series_pushdown(&[f]);
        assert_eq!(p.range, TimeRange { start_ms: 1_000, end_ms: 5_000 });
        assert!(p.all_exact);

        // Strict > and inclusive <=
        let f_strict = col("ts").gt(ts_ms(1_000)).and(col("ts").lt_eq(ts_ms(5_000)));
        let p = extract_per_series_pushdown(&[f_strict]);
        assert_eq!(p.range, TimeRange { start_ms: 1_001, end_ms: 5_001 });

        // BETWEEN
        let f_between = col("ts").between(ts_ms(2_000), ts_ms(4_000));
        assert_eq!(classify_per_series_filter(&f_between), TableProviderFilterPushDown::Exact);
        let p = extract_per_series_pushdown(&[f_between]);
        assert_eq!(p.range, TimeRange { start_ms: 2_000, end_ms: 4_001 });

        // Reversed literal on left: 1000 < ts  <=>  ts > 1000
        let f_rev = ts_ms(1_000).lt(col("ts"));
        let p = extract_per_series_pushdown(&[f_rev]);
        assert_eq!(p.range, TimeRange { start_ms: 1_001, end_ms: i64::MAX });
    }

    #[test]
    fn sub_millisecond_nanosecond_bounds_are_exact() {
        // ts >= 1000.5ms -> integer ms ts >= 1001
        let f_ge = col("ts").gt_eq(ts_ns(1_000_500_000));
        assert_eq!(extract_per_series_pushdown(&[f_ge]).range.start_ms, 1_001);

        // ts < 1000.5ms -> integer ms ts <= 1000 -> half-open end 1001
        let f_lt = col("ts").lt(ts_ns(1_000_500_000));
        assert_eq!(extract_per_series_pushdown(&[f_lt]).range.end_ms, 1_001);

        // ts = 1000.5ms -> impossible
        let f_eq = col("ts").eq(ts_ns(1_000_500_000));
        assert!(extract_per_series_pushdown(&[f_eq]).range.is_empty());
    }

    #[test]
    fn mixed_supported_and_unsupported_filter() {
        let f = col("ts").gt_eq(ts_ms(1_000)).and(col("value").gt(lit(10.0)));
        assert_eq!(classify_points_filter(&f), TableProviderFilterPushDown::Inexact);
        let p = extract_points_pushdown(&[f]);
        assert_eq!(p.range.start_ms, 1_000);
        assert!(!p.all_exact);
    }

    #[test]
    fn lossy_casts_on_ts_are_not_pushed_down() {
        // CAST(ts AS Date32) = DATE '2026-01-01' is lossy -> MUST be Unsupported
        let cast_date = Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Date32));
        let date_eq = cast_date.clone().eq(Expr::Literal(ScalarValue::Date32(Some(20_454)), None));
        assert_eq!(classify_per_series_filter(&date_eq), TableProviderFilterPushDown::Unsupported);
        let date_le = cast_date.lt_eq(Expr::Literal(ScalarValue::Date32(Some(20_454)), None));
        assert_eq!(classify_per_series_filter(&date_le), TableProviderFilterPushDown::Unsupported);

        // CAST(ts AS Timestamp(Second, None)) (e.g. ts::timestamp(0)) truncates sub-second ms -> MUST be Unsupported
        let cast_sec = Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Timestamp(TimeUnit::Second, None)));
        let sec_eq = cast_sec.eq(Expr::Literal(ScalarValue::TimestampSecond(Some(1_700_000_000), None), None));
        assert_eq!(classify_per_series_filter(&sec_eq), TableProviderFilterPushDown::Unsupported);

        // CAST(ts AS Timestamp(Millisecond, Some("Europe/Oslo"))) changes timezone semantics -> MUST be Unsupported
        let cast_tz = Expr::Cast(Cast::new(
            Box::new(col("ts")),
            DataType::Timestamp(TimeUnit::Millisecond, Some("Europe/Oslo".into())),
        ));
        let tz_eq = cast_tz.eq(Expr::Literal(
            ScalarValue::TimestampMillisecond(Some(1_700_000_000_000), Some("Europe/Oslo".into())),
            None,
        ));
        assert_eq!(classify_per_series_filter(&tz_eq), TableProviderFilterPushDown::Unsupported);

        // CAST(ts AS Utf8) > '2026' is lossy -> MUST be Unsupported
        let cast_text = Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Utf8));
        let text_gt = cast_text.gt(lit("2026"));
        assert_eq!(classify_per_series_filter(&text_gt), TableProviderFilterPushDown::Unsupported);

        // Lossless Timestamp->Timestamp cast (ms -> ns, tz=None) IS allowed
        let cast_ns = Expr::Cast(Cast::new(Box::new(col("ts")), DataType::Timestamp(TimeUnit::Nanosecond, None)));
        let ns_ge = cast_ns.gt_eq(ts_ns(5_000_000_000));
        assert_eq!(classify_per_series_filter(&ns_ge), TableProviderFilterPushDown::Exact);
        assert_eq!(extract_per_series_pushdown(&[ns_ge]).range.start_ms, 5_000);
    }
}
