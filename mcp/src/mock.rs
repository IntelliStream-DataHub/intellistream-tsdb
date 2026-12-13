// SPDX-License-Identifier: AGPL-3.0-only
//! In-memory mock backend with v0.12.0 semantics (duplicate-by-default timestamps, opt-in
//! `unique_ts`, and `TSDB_COUNTER` same-ms saturating delta coalescing) for deterministic testing.

use std::collections::{BTreeMap, HashMap};

use tsdb_client::SeriesId;

use crate::backend::{
    AggBucket, AggregateBuckets, AggregateQueryParams, AggregateQueryResult, BackendError, BucketSpec,
    CounterIncrementResult, CreateSeriesRequest, DataPoint, DbStatsSnapshot, InputPoint, InsertResult, LatestEntry,
    NodeSnapshot, PointValue, RangeQueryParams, RangeQueryResult, RetentionResult, SeriesDetails, SeriesListResult,
    SeriesRef, SeriesStatSnapshot, SeriesSummary, SeriesType, ServerOverview, TenantVolumeSummary, TopologySnapshot,
    TsdbBackend, TwaResultBucket, VolumeSnapshot, glob_match, make_series_id,
};
use crate::time::{format_duration, format_iso8601};

#[derive(Debug, Clone)]
struct MockSeries {
    id: SeriesId,
    name: String,
    series_type: SeriesType,
    unique_ts: bool,
    retention_ms: i64,
    states: HashMap<String, u32>,
    state_names: HashMap<u32, String>,
    next_state: u32,
    /// Ordered list of `(ts, value)` points (insertion order preserved for duplicate timestamps).
    points: Vec<(i64, PointValue)>,
}

/// Pure in-memory [`TsdbBackend`] for unit and protocol testing.
#[derive(Debug, Default)]
pub struct MockBackend {
    next_local: u32,
    by_id: BTreeMap<SeriesId, MockSeries>,
    by_name: HashMap<String, SeriesId>,
}

impl MockBackend {
    /// Creates an empty mock database.
    pub fn new() -> Self {
        Self::default()
    }

    fn resolve_id(&self, sref: &SeriesRef) -> Result<SeriesId, BackendError> {
        match sref {
            SeriesRef::Name(n) => {
                self.by_name.get(n).copied().ok_or_else(|| BackendError::NotFound(format!("series {n:?} not found")))
            }
            SeriesRef::Id(id) => {
                if self.by_id.contains_key(id) {
                    Ok(*id)
                } else {
                    Err(BackendError::NotFound(format!("series #{id} not found")))
                }
            }
        }
    }

    fn insert_point_internal(s: &mut MockSeries, ts: i64, val: PointValue) {
        if s.series_type == SeriesType::Counter {
            if let PointValue::Counter(delta) = val
                && let Some((_, PointValue::Counter(cur))) = s.points.iter_mut().find(|(t, _)| *t == ts)
            {
                *cur = saturating_counter_add(*cur, delta);
                return;
            }
            s.points.push((ts, val));
            s.points.sort_by_key(|(t, _)| *t);
            return;
        }
        if s.unique_ts
            && let Some(slot) = s.points.iter_mut().find(|(t, _)| *t == ts)
        {
            slot.1 = val;
            return;
        }
        // Stable sort preserves insertion order for duplicate timestamps!
        s.points.push((ts, val));
        s.points.sort_by_key(|(t, _)| *t);
    }
}

fn saturating_counter_add(a: i64, b: i64) -> i64 {
    let sum = a.saturating_add(b);
    if sum == i64::MIN { i64::MIN + 1 } else { sum }
}

impl TsdbBackend for MockBackend {
    fn list_series(
        &mut self,
        prefix: Option<&str>,
        pattern: Option<&str>,
        limit: usize,
    ) -> Result<SeriesListResult, BackendError> {
        let mut matched = Vec::new();
        let mut truncated = false;
        for s in self.by_id.values() {
            if let Some(pfx) = prefix
                && !s.name.starts_with(pfx)
            {
                continue;
            }
            if let Some(pat) = pattern
                && !glob_match(pat, &s.name)
            {
                continue;
            }
            if matched.len() >= limit {
                truncated = true;
                break;
            }
            matched.push(SeriesSummary {
                id: s.id,
                name: s.name.clone(),
                series_type: s.series_type,
                volume: 0,
                unique_ts: Some(s.unique_ts),
            });
        }
        Ok(SeriesListResult { count: matched.len(), truncated, series: matched })
    }

    fn series_info(&mut self, series: &SeriesRef, _resident: bool) -> Result<SeriesDetails, BackendError> {
        let id = self.resolve_id(series)?;
        let s = &self.by_id[&id];
        let nulls = s.points.iter().filter(|(_, v)| matches!(v, PointValue::Null)).count() as u64;
        let first_ts = s.points.first().map(|(t, _)| *t);
        let last_ts = s.points.last().map(|(t, _)| *t);
        let rows = s.points.len() as u64;
        let stats = SeriesStatSnapshot {
            class: 0,
            rows,
            nulls,
            memtable_rows: rows,
            logical_bytes: rows * 16,
            ts_bytes: rows * 8,
            value_bytes: rows * 8,
            index_bytes: 0,
            tomb_bytes: 0,
            parts: 0,
            partitions: if rows > 0 { 1 } else { 0 },
            granules: 0,
            full_granules: 0,
            first_ts,
            first_ts_iso: first_ts.map(format_iso8601),
            last_ts,
            last_ts_iso: last_ts.map(format_iso8601),
            last_write_ms: last_ts.unwrap_or(0),
            last_write_iso: last_ts.filter(|&t| t > 0).map(format_iso8601),
            resident_bytes: 0,
            reads_est: 0,
            writes_est: rows,
        };
        Ok(SeriesDetails {
            id: s.id,
            name: s.name.clone(),
            series_type: s.series_type,
            volume: 0,
            unique_ts: Some(s.unique_ts),
            retention_ms: s.retention_ms,
            retention_human: format_duration(s.retention_ms),
            stats: Some(stats),
        })
    }

    fn query_range(&mut self, params: &RangeQueryParams) -> Result<RangeQueryResult, BackendError> {
        let id = self.resolve_id(&params.series)?;
        let s = &self.by_id[&id];
        let mut pts: Vec<DataPoint> = s
            .points
            .iter()
            .filter(|(ts, _)| params.start_ms.is_none_or(|lo| *ts >= lo) && params.end_ms.is_none_or(|hi| *ts < hi))
            .map(|(ts, val)| DataPoint { ts: *ts, value: val.clone() })
            .collect();
        if params.desc {
            pts.reverse();
        }
        pts.truncate(params.limit as usize);
        Ok(RangeQueryResult { id: s.id, name: s.name.clone(), series_type: s.series_type, points: pts })
    }

    fn query_aggregate(&mut self, params: &AggregateQueryParams) -> Result<AggregateQueryResult, BackendError> {
        let id = self.resolve_id(&params.series)?;
        let s = &self.by_id[&id];
        let filtered: Vec<(i64, &PointValue)> = s
            .points
            .iter()
            .filter(|(ts, _)| params.start_ms.is_none_or(|lo| *ts >= lo) && params.end_ms.is_none_or(|hi| *ts < hi))
            .map(|(t, v)| (*t, v))
            .collect();

        let interval_ms = match &params.spec {
            BucketSpec::Single => 0,
            BucketSpec::FixedMs(ms) => *ms,
            BucketSpec::Calendar { unit, count, .. } => {
                let base = match unit {
                    crate::backend::CalendarUnit::Second => 1_000,
                    crate::backend::CalendarUnit::Minute => 60_000,
                    crate::backend::CalendarUnit::Hour => 3_600_000,
                    crate::backend::CalendarUnit::Day => 86_400_000,
                    crate::backend::CalendarUnit::Week => 7 * 86_400_000,
                    crate::backend::CalendarUnit::Month => 30 * 86_400_000,
                    crate::backend::CalendarUnit::Quarter => 90 * 86_400_000,
                    crate::backend::CalendarUnit::Year => 365 * 86_400_000,
                };
                base * i64::from((*count).max(1))
            }
        };

        let mut grouped: BTreeMap<i64, Vec<(i64, &PointValue)>> = BTreeMap::new();
        for (ts, val) in filtered {
            let bstart =
                if interval_ms <= 0 { params.start_ms.unwrap_or(0) } else { ts.div_euclid(interval_ms) * interval_ms };
            grouped.entry(bstart).or_default().push((ts, val));
        }

        let buckets = if params.twa {
            let mut out = Vec::new();
            for (bstart, pts) in grouped {
                let mut area = 0.0f64;
                let mut covered = 0i64;
                let mut count = 0u64;
                let numeric: Vec<(i64, f64)> =
                    pts.iter().filter_map(|(t, v)| point_to_f64(v).map(|x| (*t, x))).collect();
                count += numeric.len() as u64;
                for w in numeric.windows(2) {
                    let dt = w[1].0 - w[0].0;
                    if dt <= 0 || (params.max_gap_ms > 0 && dt > params.max_gap_ms) {
                        continue;
                    }
                    let avg_v = if params.twa_linear { 0.5 * (w[0].1 + w[1].1) } else { w[0].1 };
                    area += avg_v * dt as f64;
                    covered += dt;
                }
                let twa = if covered > 0 { area / covered as f64 } else { f64::NAN };
                out.push(TwaResultBucket { start: bstart, twa, area, covered_ms: covered, count });
            }
            if params.desc {
                out.reverse();
            }
            out.truncate(params.limit as usize);
            AggregateBuckets::Twa(out)
        } else {
            let mut out = Vec::new();
            for (bstart, pts) in grouped {
                let mut count = 0u64;
                let mut sum = 0.0f64;
                let mut min = f64::INFINITY;
                let mut max = f64::NEG_INFINITY;
                let mut isum = 0i64;
                let mut imin = i64::MAX;
                let mut imax = i64::MIN;

                for (_, v) in pts {
                    if let Some(x) = point_to_f64(v) {
                        count += 1;
                        sum += x;
                        if x < min {
                            min = x;
                        }
                        if x > max {
                            max = x;
                        }
                    }
                    if let Some(iv) = point_to_i64(v) {
                        isum = isum.saturating_add(iv);
                        if iv < imin {
                            imin = iv;
                        }
                        if iv > imax {
                            imax = iv;
                        }
                    }
                }
                if count == 0 {
                    min = f64::NAN;
                    max = f64::NAN;
                    imin = 0;
                    imax = 0;
                }
                out.push(AggBucket {
                    start: bstart,
                    count,
                    sum,
                    avg: if count == 0 { 0.0 } else { sum / count as f64 },
                    min,
                    max,
                    isum,
                    imin,
                    imax,
                });
            }
            if params.desc {
                out.reverse();
            }
            out.truncate(params.limit as usize);
            AggregateBuckets::Standard(out)
        };

        Ok(AggregateQueryResult { id: s.id, name: s.name.clone(), series_type: s.series_type, buckets })
    }

    fn query_latest(
        &mut self,
        series_names: &[String],
        before_ms: Option<i64>,
        include_nulls: bool,
    ) -> Result<Vec<LatestEntry>, BackendError> {
        let mut out = Vec::with_capacity(series_names.len());
        for name in series_names {
            let Some(&id) = self.by_name.get(name) else {
                out.push(LatestEntry {
                    series: name.clone(),
                    status: Some("not found".into()),
                    kind: "none",
                    series_type: None,
                    ts: None,
                    value: PointValue::Null,
                });
                continue;
            };
            let s = &self.by_id[&id];
            let candidate = s
                .points
                .iter()
                .rev()
                .filter(|(ts, _)| before_ms.is_none_or(|hi| *ts < hi))
                .find(|(_, v)| include_nulls || !matches!(v, PointValue::Null));
            match candidate {
                Some((ts, PointValue::Null)) => out.push(LatestEntry {
                    series: name.clone(),
                    status: None,
                    kind: "null",
                    series_type: Some(s.series_type),
                    ts: Some(*ts),
                    value: PointValue::Null,
                }),
                Some((ts, val)) => out.push(LatestEntry {
                    series: name.clone(),
                    status: None,
                    kind: "value",
                    series_type: Some(s.series_type),
                    ts: Some(*ts),
                    value: val.clone(),
                }),
                None => out.push(LatestEntry {
                    series: name.clone(),
                    status: None,
                    kind: "none",
                    series_type: Some(s.series_type),
                    ts: None,
                    value: PointValue::Null,
                }),
            }
        }
        Ok(out)
    }

    fn create_series(&mut self, req: &CreateSeriesRequest) -> Result<SeriesSummary, BackendError> {
        if req.unique_ts && req.series_type == SeriesType::Counter {
            return Err(BackendError::InvalidInput("unique_ts is not valid for counter series".into()));
        }
        if let Some(&id) = self.by_name.get(&req.name) {
            let existing = &self.by_id[&id];
            if existing.series_type != req.series_type || existing.unique_ts != req.unique_ts {
                return Err(BackendError::InvalidInput(format!(
                    "series {:?} already exists with type={} unique_ts={}",
                    req.name,
                    existing.series_type.as_str(),
                    existing.unique_ts
                )));
            }
            return Ok(SeriesSummary {
                id,
                name: existing.name.clone(),
                series_type: existing.series_type,
                volume: 0,
                unique_ts: Some(existing.unique_ts),
            });
        }
        let id = make_series_id(0, self.next_local);
        self.next_local += 1;
        let s = MockSeries {
            id,
            name: req.name.clone(),
            series_type: req.series_type,
            unique_ts: req.unique_ts,
            retention_ms: 0,
            states: HashMap::new(),
            state_names: HashMap::new(),
            next_state: 1,
            points: Vec::new(),
        };
        self.by_name.insert(req.name.clone(), id);
        self.by_id.insert(id, s);
        Ok(SeriesSummary {
            id,
            name: req.name.clone(),
            series_type: req.series_type,
            volume: 0,
            unique_ts: Some(req.unique_ts),
        })
    }

    fn insert_points(&mut self, series: &SeriesRef, points: &[InputPoint]) -> Result<InsertResult, BackendError> {
        let id = self.resolve_id(series)?;
        let s = self.by_id.get_mut(&id).expect("resolved");
        for (i, p) in points.iter().enumerate() {
            let val = if p.value.is_null() {
                if s.series_type == SeriesType::Counter {
                    return Err(BackendError::InvalidInput(format!("point[{i}] for counter series cannot be null")));
                }
                PointValue::Null
            } else {
                match s.series_type {
                    SeriesType::Float32 => PointValue::Float32(
                        p.value
                            .as_f64()
                            .ok_or_else(|| BackendError::InvalidInput(format!("point[{i}] must be a number")))?
                            as f32,
                    ),
                    SeriesType::Float64 => PointValue::Float64(
                        p.value
                            .as_f64()
                            .ok_or_else(|| BackendError::InvalidInput(format!("point[{i}] must be a number")))?,
                    ),
                    SeriesType::Int64 => PointValue::Int64(
                        p.value
                            .as_i64()
                            .ok_or_else(|| BackendError::InvalidInput(format!("point[{i}] must be an int64")))?,
                    ),
                    SeriesType::Counter => PointValue::Counter(
                        p.value
                            .as_i64()
                            .ok_or_else(|| BackendError::InvalidInput(format!("point[{i}] must be an int64")))?,
                    ),
                    SeriesType::Bool => PointValue::Bool(
                        p.value
                            .as_bool()
                            .ok_or_else(|| BackendError::InvalidInput(format!("point[{i}] must be a bool")))?,
                    ),
                    SeriesType::State => {
                        if let Some(name) = p.value.as_str() {
                            let code = if let Some(&c) = s.states.get(name) {
                                c
                            } else {
                                let c = s.next_state;
                                s.next_state += 1;
                                s.states.insert(name.to_string(), c);
                                s.state_names.insert(c, name.to_string());
                                c
                            };
                            PointValue::State { code, name: Some(name.to_string()) }
                        } else if let Some(u) = p.value.as_u64().and_then(|v| u32::try_from(v).ok()) {
                            let name = s.state_names.get(&u).cloned();
                            PointValue::State { code: u, name }
                        } else {
                            return Err(BackendError::InvalidInput(format!(
                                "point[{i}] for state series must be a string or u32 code"
                            )));
                        }
                    }
                }
            };
            Self::insert_point_internal(s, p.ts, val);
        }
        Ok(InsertResult { id: s.id, name: s.name.clone(), series_type: s.series_type, inserted: points.len() })
    }

    fn increment_counter(
        &mut self,
        series: &SeriesRef,
        increments: &[(i64, i64)],
    ) -> Result<CounterIncrementResult, BackendError> {
        let id = self.resolve_id(series)?;
        let s = self.by_id.get_mut(&id).expect("resolved");
        if s.series_type != SeriesType::Counter {
            return Err(BackendError::InvalidInput(format!(
                "series {:?} has type {}, expected counter",
                s.name,
                s.series_type.as_str()
            )));
        }
        let mut total_delta = 0i64;
        for &(ts, delta) in increments {
            total_delta = total_delta.saturating_add(delta);
            Self::insert_point_internal(s, ts, PointValue::Counter(delta));
        }
        Ok(CounterIncrementResult { id: s.id, name: s.name.clone(), applied: increments.len(), total_delta })
    }

    fn set_retention(&mut self, series: &SeriesRef, retention_ms: i64) -> Result<RetentionResult, BackendError> {
        let id = self.resolve_id(series)?;
        let s = self.by_id.get_mut(&id).expect("resolved");
        s.retention_ms = retention_ms;
        Ok(RetentionResult {
            id: s.id,
            name: s.name.clone(),
            retention_ms,
            retention_human: format_duration(retention_ms),
        })
    }

    fn server_info(&mut self, include_volume_tenants: bool) -> Result<ServerOverview, BackendError> {
        let total_rows: u64 = self.by_id.values().map(|s| s.points.len() as u64).sum();
        let tenants = if include_volume_tenants {
            vec![TenantVolumeSummary {
                prefix: "(none)".to_string(),
                volume: Some(0),
                series: self.by_id.len() as u64,
                rows: total_rows,
                logical_bytes: total_rows * 16,
                ts_bytes: total_rows * 8,
                value_bytes: total_rows * 8,
                index_bytes: 0,
                granules: 0,
            }]
        } else {
            Vec::new()
        };
        Ok(ServerOverview {
            addr: "mock://local".to_string(),
            protocol_version: 16,
            stats: DbStatsSnapshot {
                parts: 0,
                partitions: if total_rows > 0 { 1 } else { 0 },
                rows: total_rows,
                bytes: total_rows * 16,
                merges: 0,
                merged_rows: 0,
                passthrough_granules: 0,
                memtable_rows: total_rows,
            },
            topology: Some(TopologySnapshot {
                generation: 1,
                nodes: vec![NodeSnapshot { node_id: 1, alive: true, addr: "mock://local".to_string() }],
                volumes: vec![VolumeSnapshot {
                    volume: 0,
                    role: 1,
                    role_name: "owner",
                    health: 0,
                    health_name: "available",
                    epoch: 1,
                    reason: 0,
                    owner: 1,
                    addr: "mock://local".to_string(),
                    path: "/mock/v0".to_string(),
                }],
            }),
            server_status: Some(BTreeMap::from([("mode".into(), "mock".into())])),
            tenants,
        })
    }
}

fn point_to_f64(v: &PointValue) -> Option<f64> {
    match v {
        PointValue::Float32(x) => Some(f64::from(*x)),
        PointValue::Float64(x) => Some(*x),
        PointValue::Int64(x) | PointValue::Counter(x) => Some(*x as f64),
        PointValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        PointValue::State { .. } | PointValue::Null => None,
    }
}

fn point_to_i64(v: &PointValue) -> Option<i64> {
    match v {
        PointValue::Int64(x) | PointValue::Counter(x) => Some(*x),
        PointValue::Bool(b) => Some(if *b { 1 } else { 0 }),
        _ => None,
    }
}
