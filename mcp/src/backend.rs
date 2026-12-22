// SPDX-License-Identifier: AGPL-3.0-only
//! Backend abstraction (`TsdbBackend`) and live `tsdb-client` implementation (`LiveBackend`).
//!
//! Isolating all `tsdb_client` calls behind [`TsdbBackend`] keeps the MCP protocol and tool
//! dispatch cleanly unit-testable with an in-memory mock backend, and concentrates any
//! client-library API upgrades (such as v0.12.0 `TSDB_COUNTER`, `unique_ts`, and `SERIES_LIST`)
//! in one place.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Bound;

use serde::Serialize;
#[cfg(not(tsdb_v012))]
use tsdb_client::ColumnRef;
#[cfg(not(tsdb_v012))]
use tsdb_client::ValuesRef;
use tsdb_client::{
    Bitmap, Bucket, Client, Column, ConnectOptions, Error as ClientError, Group, LatestKind, LatestOpts, LatestValue,
    Order, QueryOpts, ReconnectOptions, SeriesId, SeriesStat, Stats, Status, TenantOpts, Topology, TwaBucket,
    TwaMethod, TwaOpts, Unit, ValueType, Values, volume_of,
};

use crate::cli::Config;
use crate::time::{format_duration, format_iso8601};

/// Maximum consecutive `DENIED` responses when probing `TSDB_SID(vol, local)` without `SERIES_LIST`.
#[cfg(not(tsdb_v012))]
const MAX_CONSECUTIVE_DENIED: u32 = 64;

/// Maximum series IDs probed per volume in fallback enumeration mode.
#[cfg(not(tsdb_v012))]
const MAX_PROBE_PER_VOLUME: u32 = 100_000;

/// Constructs a `tsdb` 64-bit series ID (`TSDB_SID(volume, local)`).
#[inline]
pub fn make_series_id(volume: u16, local: u32) -> SeriesId {
    ((u64::from(volume) + 1) << 32) | u64::from(local)
}

/// Backend error category with actionable context for MCP callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendError {
    /// Invalid user-supplied parameter or type mismatch.
    InvalidInput(String),
    /// Referenced series or resource does not exist.
    NotFound(String),
    /// Server denied access to the requested operation or series.
    PermissionDenied(String),
    /// Feature requires a newer server/client capability.
    Unsupported(String),
    /// Connection, timeout, or server-side failure.
    Server(String),
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackendError::InvalidInput(m) => write!(f, "invalid input: {m}"),
            BackendError::NotFound(m) => write!(f, "not found: {m}"),
            BackendError::PermissionDenied(m) => write!(f, "permission denied: {m}"),
            BackendError::Unsupported(m) => write!(f, "unsupported: {m}"),
            BackendError::Server(m) => write!(f, "tsdb error: {m}"),
        }
    }
}

impl std::error::Error for BackendError {}

impl From<ClientError> for BackendError {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Server(Status::NotFound) => BackendError::NotFound("series or resource not found".into()),
            ClientError::Server(Status::Denied) => {
                BackendError::PermissionDenied("access denied by tsdbd (check grants or series name)".into())
            }
            ClientError::Server(Status::Invalid) => BackendError::InvalidInput(e.to_string()),
            ClientError::InvalidArgument(msg) => BackendError::InvalidInput(msg),
            other => BackendError::Server(other.to_string()),
        }
    }
}

/// Logical series value type exposed through MCP (includes v0.12.0 `counter`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SeriesType {
    Float32,
    Float64,
    Int64,
    Bool,
    State,
    Counter,
}

impl SeriesType {
    /// Canonical lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            SeriesType::Float32 => "float32",
            SeriesType::Float64 => "float64",
            SeriesType::Int64 => "int64",
            SeriesType::Bool => "bool",
            SeriesType::State => "state",
            SeriesType::Counter => "counter",
        }
    }

    /// Parses a series type string (case-insensitive, with common aliases).
    pub fn parse(s: &str) -> Result<Self, BackendError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "float32" | "f32" | "float" => Ok(SeriesType::Float32),
            "float64" | "f64" | "double" => Ok(SeriesType::Float64),
            "int64" | "i64" | "int" | "integer" => Ok(SeriesType::Int64),
            "bool" | "boolean" => Ok(SeriesType::Bool),
            "state" | "enum" => Ok(SeriesType::State),
            "counter" => Ok(SeriesType::Counter),
            other => Err(BackendError::InvalidInput(format!(
                "unknown series type {other:?}: expected one of float32, float64, int64, bool, state, counter"
            ))),
        }
    }

    fn from_client_type(ty: ValueType) -> Result<Self, BackendError> {
        match ty {
            ValueType::Float32 => Ok(SeriesType::Float32),
            ValueType::Float64 => Ok(SeriesType::Float64),
            ValueType::Int64 => Ok(SeriesType::Int64),
            ValueType::Bool => Ok(SeriesType::Bool),
            ValueType::State => Ok(SeriesType::State),
            #[cfg(tsdb_v012)]
            ValueType::Counter => Ok(SeriesType::Counter),
            other => {
                Err(BackendError::Unsupported(format!("unrecognized tsdb ValueType {other:?} in this tsdb-mcp build")))
            }
        }
    }

    fn to_client_type(self) -> Result<ValueType, BackendError> {
        match self {
            SeriesType::Float32 => Ok(ValueType::Float32),
            SeriesType::Float64 => Ok(ValueType::Float64),
            SeriesType::Int64 => Ok(ValueType::Int64),
            SeriesType::Bool => Ok(ValueType::Bool),
            SeriesType::State => Ok(ValueType::State),
            #[cfg(tsdb_v012)]
            SeriesType::Counter => Ok(ValueType::Counter),
            #[cfg(not(tsdb_v012))]
            SeriesType::Counter => Err(BackendError::Unsupported(
                "counter series require tsdb-client with v0.12.0 TSDB_COUNTER support".into(),
            )),
        }
    }
}

/// Identifies a series either by its string name or numeric `SeriesId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeriesRef {
    Name(String),
    Id(SeriesId),
}

impl fmt::Display for SeriesRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SeriesRef::Name(n) => f.write_str(n),
            SeriesRef::Id(id) => write!(f, "#{id}"),
        }
    }
}

/// Summary row returned by `list_series`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeriesSummary {
    pub id: SeriesId,
    pub name: String,
    #[serde(rename = "type")]
    pub series_type: SeriesType,
    pub volume: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unique_ts: Option<bool>,
}

/// Paginated list result for `list_series`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeriesListResult {
    pub count: usize,
    pub truncated: bool,
    pub series: Vec<SeriesSummary>,
}

/// Storage statistics snapshot for one series.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeriesStatSnapshot {
    pub class: u8,
    pub rows: u64,
    pub nulls: u64,
    pub memtable_rows: u64,
    pub logical_bytes: u64,
    pub ts_bytes: u64,
    pub value_bytes: u64,
    pub index_bytes: u64,
    pub tomb_bytes: u64,
    pub parts: u64,
    pub partitions: u64,
    pub granules: u64,
    pub full_granules: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_ts_iso: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ts_iso: Option<String>,
    pub last_write_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_write_iso: Option<String>,
    pub resident_bytes: u64,
    pub reads_est: u64,
    pub writes_est: u64,
}

impl SeriesStatSnapshot {
    fn from_client(s: &SeriesStat) -> Self {
        let has_range =
            (s.flags & tsdb_client::SSTAT_NO_RANGE) == 0 && (s.first_ts != 0 || s.last_ts != 0 || s.rows > 0);
        Self {
            class: s.class,
            rows: s.rows,
            nulls: s.nulls,
            memtable_rows: s.memtable_rows,
            logical_bytes: s.logical_bytes,
            ts_bytes: s.ts_bytes,
            value_bytes: s.value_bytes,
            index_bytes: s.index_bytes,
            tomb_bytes: s.tomb_bytes,
            parts: s.parts,
            partitions: s.partitions,
            granules: s.granules,
            full_granules: s.full_granules,
            first_ts: has_range.then_some(s.first_ts),
            first_ts_iso: has_range.then(|| format_iso8601(s.first_ts)),
            last_ts: has_range.then_some(s.last_ts),
            last_ts_iso: has_range.then(|| format_iso8601(s.last_ts)),
            last_write_ms: s.last_write_ms,
            last_write_iso: (s.last_write_ms > 0).then(|| format_iso8601(s.last_write_ms)),
            resident_bytes: s.resident_bytes,
            reads_est: s.reads_est,
            writes_est: s.writes_est,
        }
    }
}

/// Detailed metadata & stats for `series_info`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SeriesDetails {
    pub id: SeriesId,
    pub name: String,
    #[serde(rename = "type")]
    pub series_type: SeriesType,
    pub volume: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unique_ts: Option<bool>,
    pub retention_ms: i64,
    pub retention_human: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<SeriesStatSnapshot>,
}

/// Typed value returned in `query_range` and `query_latest`.
#[derive(Debug, Clone, PartialEq)]
pub enum PointValue {
    Float32(f32),
    Float64(f64),
    Int64(i64),
    Bool(bool),
    State { code: u32, name: Option<String> },
    Counter(i64),
    Null,
}

impl PointValue {
    /// Converts this point value into a JSON representation safe for non-finite floats.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            PointValue::Float32(v) => f64_to_json(f64::from(*v)),
            PointValue::Float64(v) => f64_to_json(*v),
            PointValue::Int64(v) | PointValue::Counter(v) => serde_json::Value::from(*v),
            PointValue::Bool(v) => serde_json::Value::from(*v),
            PointValue::State { code, name } => match name {
                Some(n) => serde_json::json!({ "code": code, "state": n }),
                None => serde_json::json!({ "code": code }),
            },
            PointValue::Null => serde_json::Value::Null,
        }
    }
}

/// Converts an `f64` to JSON, encoding `NaN`/`Infinity` as string tokens instead of dropping to `null`.
pub fn f64_to_json(v: f64) -> serde_json::Value {
    if let Some(n) = serde_json::Number::from_f64(v) {
        serde_json::Value::Number(n)
    } else if v.is_nan() {
        serde_json::Value::String("NaN".to_string())
    } else if v.is_sign_positive() {
        serde_json::Value::String("Infinity".to_string())
    } else {
        serde_json::Value::String("-Infinity".to_string())
    }
}

/// Single timestamped data point returned by `query_range`.
#[derive(Debug, Clone, PartialEq)]
pub struct DataPoint {
    pub ts: i64,
    pub value: PointValue,
}

/// Raw range query result.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeQueryResult {
    pub id: SeriesId,
    pub name: String,
    pub series_type: SeriesType,
    pub points: Vec<DataPoint>,
}

/// Bucket interval specification for `query_aggregate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BucketSpec {
    /// One aggregate bucket over the entire range.
    Single,
    /// Fixed-width buckets in milliseconds.
    FixedMs(i64),
    /// Calendar buckets in an optional IANA timezone or fixed offset.
    Calendar { unit: CalendarUnit, count: u32, timezone: Option<String> },
}

/// Calendar bucket unit for `query_aggregate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarUnit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl CalendarUnit {
    pub fn parse(s: &str) -> Result<Self, BackendError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "second" | "seconds" | "sec" | "s" => Ok(Self::Second),
            "minute" | "minutes" | "min" | "m" => Ok(Self::Minute),
            "hour" | "hours" | "hr" | "h" => Ok(Self::Hour),
            "day" | "days" | "d" => Ok(Self::Day),
            "week" | "weeks" | "w" => Ok(Self::Week),
            "month" | "months" => Ok(Self::Month),
            "quarter" | "quarters" | "q" => Ok(Self::Quarter),
            "year" | "years" | "y" => Ok(Self::Year),
            other => Err(BackendError::InvalidInput(format!(
                "unknown calendar_unit {other:?}: expected second, minute, hour, day, week, month, quarter, or year"
            ))),
        }
    }

    fn to_client(self) -> Unit {
        match self {
            Self::Second => Unit::Second,
            Self::Minute => Unit::Minute,
            Self::Hour => Unit::Hour,
            Self::Day => Unit::Day,
            Self::Week => Unit::Week,
            Self::Month => Unit::Month,
            Self::Quarter => Unit::Quarter,
            Self::Year => Unit::Year,
        }
    }
}

/// Standard rollup bucket returned by `query_aggregate`.
#[derive(Debug, Clone, PartialEq)]
pub struct AggBucket {
    pub start: i64,
    pub count: u64,
    pub sum: f64,
    pub avg: f64,
    pub min: f64,
    pub max: f64,
    pub isum: i64,
    pub imin: i64,
    pub imax: i64,
}

impl From<Bucket> for AggBucket {
    fn from(b: Bucket) -> Self {
        Self {
            start: b.start,
            count: b.count,
            sum: b.sum,
            avg: b.avg(),
            min: b.min,
            max: b.max,
            isum: b.isum,
            imin: b.imin,
            imax: b.imax,
        }
    }
}

/// Time-weighted average bucket returned by `query_aggregate` when `function = "twa"`.
#[derive(Debug, Clone, PartialEq)]
pub struct TwaResultBucket {
    pub start: i64,
    pub twa: f64,
    pub area: f64,
    pub covered_ms: i64,
    pub count: u64,
}

impl From<TwaBucket> for TwaResultBucket {
    fn from(b: TwaBucket) -> Self {
        Self { start: b.start, twa: b.twa, area: b.area, covered_ms: b.covered_ms, count: b.count }
    }
}

/// Aggregate query output (either standard buckets or TWA buckets).
#[derive(Debug, Clone, PartialEq)]
pub enum AggregateBuckets {
    Standard(Vec<AggBucket>),
    Twa(Vec<TwaResultBucket>),
}

/// Result of `query_aggregate`.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateQueryResult {
    pub id: SeriesId,
    pub name: String,
    pub series_type: SeriesType,
    pub buckets: AggregateBuckets,
}

/// Latest-value entry for one series.
#[derive(Debug, Clone, PartialEq)]
pub struct LatestEntry {
    pub series: String,
    pub status: Option<String>,
    pub kind: &'static str,
    pub series_type: Option<SeriesType>,
    pub ts: Option<i64>,
    pub value: PointValue,
}

/// Parameters for `create_series`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSeriesRequest {
    pub name: String,
    pub series_type: SeriesType,
    /// When `false` (v0.12.0 default), duplicate timestamps at the exact same ms are preserved.
    /// When `true`, opt into unique timestamps (last-write-wins).
    pub unique_ts: bool,
    pub volume_path: Option<String>,
}

/// Single input point for `insert_points`.
#[derive(Debug, Clone, PartialEq)]
pub struct InputPoint {
    pub ts: i64,
    pub value: serde_json::Value,
}

/// Result of `insert_points`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InsertResult {
    pub id: SeriesId,
    pub name: String,
    #[serde(rename = "type")]
    pub series_type: SeriesType,
    pub inserted: usize,
}

/// Result of `increment_counter`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CounterIncrementResult {
    pub id: SeriesId,
    pub name: String,
    pub applied: usize,
    pub total_delta: i64,
}

/// Result of `set_retention`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetentionResult {
    pub id: SeriesId,
    pub name: String,
    pub retention_ms: i64,
    pub retention_human: String,
}

/// Database-wide storage statistics.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DbStatsSnapshot {
    pub parts: u64,
    pub partitions: u64,
    pub rows: u64,
    pub bytes: u64,
    pub merges: u64,
    pub merged_rows: u64,
    pub passthrough_granules: u64,
    pub memtable_rows: u64,
}

impl From<Stats> for DbStatsSnapshot {
    fn from(s: Stats) -> Self {
        Self {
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

/// Cluster node snapshot from `TOPOLOGY`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeSnapshot {
    pub node_id: u32,
    pub alive: bool,
    pub addr: String,
}

/// Volume replica/leader snapshot from `TOPOLOGY`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VolumeSnapshot {
    pub volume: u16,
    pub role: u8,
    pub role_name: &'static str,
    pub health: u8,
    pub health_name: &'static str,
    pub epoch: u32,
    pub reason: u8,
    pub owner: u32,
    pub addr: String,
    pub path: String,
}

/// Cluster topology snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TopologySnapshot {
    pub generation: u64,
    pub nodes: Vec<NodeSnapshot>,
    pub volumes: Vec<VolumeSnapshot>,
}

impl TopologySnapshot {
    fn from_client(t: Topology) -> Self {
        Self {
            generation: t.generation,
            nodes: t
                .nodes
                .into_iter()
                .map(|n| NodeSnapshot { node_id: n.node_id, alive: n.alive, addr: n.addr })
                .collect(),
            volumes: t
                .volumes
                .into_iter()
                .map(|v| VolumeSnapshot {
                    volume: v.vol,
                    role: v.role,
                    role_name: role_name(v.role),
                    health: v.health,
                    health_name: health_name(v.health),
                    epoch: v.epoch,
                    reason: v.reason,
                    owner: v.owner,
                    addr: v.addr,
                    path: v.path,
                })
                .collect(),
        }
    }
}

/// Per-tenant / per-volume summary row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantVolumeSummary {
    pub prefix: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume: Option<u32>,
    pub series: u64,
    pub rows: u64,
    pub logical_bytes: u64,
    pub ts_bytes: u64,
    pub value_bytes: u64,
    pub index_bytes: u64,
    pub granules: u64,
}

/// Result of `server_info` / `volume_stats`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServerOverview {
    pub addr: String,
    pub protocol_version: u32,
    pub stats: DbStatsSnapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topology: Option<TopologySnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_status: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tenants: Vec<TenantVolumeSummary>,
}

/// Query parameters for `query_range`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeQueryParams {
    pub series: SeriesRef,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub desc: bool,
    pub limit: u64,
}

/// Query parameters for `query_aggregate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateQueryParams {
    pub series: SeriesRef,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub spec: BucketSpec,
    pub twa: bool,
    pub twa_linear: bool,
    pub max_gap_ms: i64,
    pub desc: bool,
    pub limit: u64,
}

/// Backend operations needed by the MCP server.
pub trait TsdbBackend {
    fn list_series(
        &mut self,
        prefix: Option<&str>,
        pattern: Option<&str>,
        limit: usize,
    ) -> Result<SeriesListResult, BackendError>;

    fn series_info(&mut self, series: &SeriesRef, resident: bool) -> Result<SeriesDetails, BackendError>;

    fn query_range(&mut self, params: &RangeQueryParams) -> Result<RangeQueryResult, BackendError>;

    fn query_aggregate(&mut self, params: &AggregateQueryParams) -> Result<AggregateQueryResult, BackendError>;

    fn query_latest(
        &mut self,
        series_names: &[String],
        before_ms: Option<i64>,
        include_nulls: bool,
    ) -> Result<Vec<LatestEntry>, BackendError>;

    fn create_series(&mut self, req: &CreateSeriesRequest) -> Result<SeriesSummary, BackendError>;

    fn insert_points(&mut self, series: &SeriesRef, points: &[InputPoint]) -> Result<InsertResult, BackendError>;

    fn increment_counter(
        &mut self,
        series: &SeriesRef,
        increments: &[(i64, i64)],
    ) -> Result<CounterIncrementResult, BackendError>;

    fn set_retention(&mut self, series: &SeriesRef, retention_ms: i64) -> Result<RetentionResult, BackendError>;

    fn server_info(&mut self, include_volume_tenants: bool) -> Result<ServerOverview, BackendError>;
}

/// Live `tsdb-client` backend with lazy connect and automatic reconnect on broken sockets.
pub struct LiveBackend {
    cfg: Config,
    client: Option<Client>,
    state_cache: HashMap<(SeriesId, u32), Option<String>>,
}

impl LiveBackend {
    /// Creates a lazily-connected backend targeting `cfg.addr`.
    pub fn new(cfg: Config) -> Self {
        Self { cfg, client: None, state_cache: HashMap::new() }
    }

    fn connect_options(&self) -> ConnectOptions {
        let mut opts = ConnectOptions::new().timeout(Some(self.cfg.timeout)).reconnect(ReconnectOptions::enabled());
        if let Some(ref user) = self.cfg.user {
            opts = opts.user(user.clone());
        }
        if let Some(ref password_file) = self.cfg.password_file {
            opts = opts.password_file(password_file.clone());
        } else if let Some(ref password) = self.cfg.password {
            opts = opts.password(password.clone());
        }
        opts
    }

    fn client(&mut self) -> Result<&mut Client, BackendError> {
        let broken = self.client.as_ref().is_some_and(Client::is_broken);
        if broken {
            self.client = None;
        }
        if self.client.is_none() {
            let opts = self.connect_options();
            let c = Client::connect_nodes(&self.cfg.addr, &opts)
                .map_err(|e| BackendError::Server(format!("failed to connect to tsdbd at {}: {e}", self.cfg.addr)))?;
            self.client = Some(c);
        }
        Ok(self.client.as_mut().expect("client initialized"))
    }

    fn resolve_series(&mut self, sref: &SeriesRef) -> Result<(SeriesId, String, SeriesType), BackendError> {
        let c = self.client()?;
        let (id, name) = match sref {
            SeriesRef::Name(name) => {
                let id = c.series_lookup(name)?;
                (id, name.clone())
            }
            SeriesRef::Id(id) => {
                let name = c.series_name(*id)?;
                (*id, name)
            }
        };
        let ty = SeriesType::from_client_type(c.series_type(id)?)?;
        Ok((id, name, ty))
    }

    fn resolve_state_name(&mut self, series_id: SeriesId, code: u32) -> Option<String> {
        if let Some(cached) = self.state_cache.get(&(series_id, code)) {
            return cached.clone();
        }
        let name = self.client().ok().and_then(|c| c.state_name(series_id, code).ok());
        self.state_cache.insert((series_id, code), name.clone());
        name
    }

    #[cfg(not(tsdb_v012))]
    fn discover_volumes(&mut self) -> Vec<u16> {
        let Ok(c) = self.client() else {
            return vec![0];
        };
        let Ok(topo) = c.topology() else {
            return vec![0];
        };
        let mut vols: Vec<u16> = topo.volumes.iter().map(|v| v.vol).collect();
        vols.sort_unstable();
        vols.dedup();
        if vols.is_empty() { vec![0] } else { vols }
    }
}

impl TsdbBackend for LiveBackend {
    #[cfg(tsdb_v012)]
    fn list_series(
        &mut self,
        prefix: Option<&str>,
        pattern: Option<&str>,
        limit: usize,
    ) -> Result<SeriesListResult, BackendError> {
        let pfx = prefix.unwrap_or("");
        let mut matched = Vec::new();
        let mut truncated = false;
        let mut cursor: u64 = 0;
        let page_size: u32 = if pattern.is_some() { 1_000 } else { limit.saturating_add(1).min(65_536) as u32 };

        loop {
            let page = self.client()?.series_list(pfx, page_size, cursor)?;
            for item in page.series {
                if let Some(pat) = pattern
                    && !glob_match(pat, &item.name)
                {
                    continue;
                }
                if matched.len() >= limit {
                    truncated = true;
                    return Ok(SeriesListResult { count: matched.len(), truncated, series: matched });
                }
                let unique = item.unique_ts();
                let series_type = SeriesType::from_client_type(item.value_type)?;
                matched.push(SeriesSummary {
                    id: item.id,
                    name: item.name,
                    series_type,
                    volume: volume_of(item.id),
                    unique_ts: Some(unique),
                });
            }
            if page.next_cursor == 0 {
                break;
            }
            cursor = page.next_cursor;
        }

        Ok(SeriesListResult { count: matched.len(), truncated, series: matched })
    }

    #[cfg(not(tsdb_v012))]
    fn list_series(
        &mut self,
        prefix: Option<&str>,
        pattern: Option<&str>,
        limit: usize,
    ) -> Result<SeriesListResult, BackendError> {
        let volumes = self.discover_volumes();
        let mut matched = Vec::new();
        let mut truncated = false;

        'outer: for vol in volumes {
            let mut consecutive_denied = 0u32;
            let mut hit_probe_cap = true;
            for local in 0..MAX_PROBE_PER_VOLUME {
                let id = make_series_id(vol, local);
                let name = {
                    let c = self.client()?;
                    match c.series_name(id) {
                        Ok(n) => {
                            consecutive_denied = 0;
                            n
                        }
                        Err(ClientError::Server(Status::NotFound)) => {
                            hit_probe_cap = false;
                            break;
                        }
                        Err(ClientError::Server(Status::Denied)) => {
                            consecutive_denied += 1;
                            if consecutive_denied >= MAX_CONSECUTIVE_DENIED {
                                truncated = true;
                                hit_probe_cap = false;
                                break;
                            }
                            continue;
                        }
                        Err(e) => return Err(e.into()),
                    }
                };
                if let Some(pfx) = prefix
                    && !name.starts_with(pfx)
                {
                    continue;
                }
                if let Some(pat) = pattern
                    && !glob_match(pat, &name)
                {
                    continue;
                }
                if matched.len() >= limit {
                    truncated = true;
                    break 'outer;
                }
                let ty = {
                    let c = self.client()?;
                    SeriesType::from_client_type(c.series_type(id)?)?
                };
                matched.push(SeriesSummary { id, name, series_type: ty, volume: volume_of(id), unique_ts: None });
            }
            if hit_probe_cap {
                truncated = true;
            }
        }

        Ok(SeriesListResult { count: matched.len(), truncated, series: matched })
    }

    fn series_info(&mut self, series: &SeriesRef, resident: bool) -> Result<SeriesDetails, BackendError> {
        let (id, name, series_type) = self.resolve_series(series)?;
        let c = self.client()?;
        let retention_ms = c.retention(id)?;
        #[cfg(tsdb_v012)]
        let unique_ts = match c.series_flags(id) {
            Ok(flags) => Some((flags & tsdb_client::SERIES_UNIQUE_TS) != 0),
            Err(ClientError::Server(Status::Invalid | Status::Denied)) => None,
            Err(e) => return Err(e.into()),
        };
        #[cfg(not(tsdb_v012))]
        let unique_ts = Some(true);
        let stats = match c.series_stats(&[id], resident) {
            Ok(mut list) => list.pop().filter(|s| s.status.is_none()).map(|s| SeriesStatSnapshot::from_client(&s)),
            Err(ClientError::Server(Status::Invalid | Status::Denied)) => None,
            Err(e) => return Err(e.into()),
        };

        Ok(SeriesDetails {
            id,
            name,
            series_type,
            volume: volume_of(id),
            unique_ts,
            retention_ms,
            retention_human: format_duration(retention_ms),
            stats,
        })
    }

    fn query_range(&mut self, params: &RangeQueryParams) -> Result<RangeQueryResult, BackendError> {
        let (id, name, series_type) = self.resolve_series(&params.series)?;
        let opts = QueryOpts {
            order: if params.desc { Order::Desc } else { Order::Asc },
            limit: Some(params.limit),
            ..QueryOpts::default()
        };
        let range = make_range(params.start_ms, params.end_ms);
        let rows = self.client()?.query_rows(id, range, opts)?;

        let mut points = Vec::with_capacity(rows.len());
        let validity = rows.values.valid.as_ref();
        match &rows.values.values {
            Values::Float32(vs) => {
                for (i, (&ts, &v)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val =
                        if validity.is_some_and(|b| !b.get(i)) { PointValue::Null } else { PointValue::Float32(v) };
                    points.push(DataPoint { ts, value: val });
                }
            }
            Values::Float64(vs) => {
                for (i, (&ts, &v)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val =
                        if validity.is_some_and(|b| !b.get(i)) { PointValue::Null } else { PointValue::Float64(v) };
                    points.push(DataPoint { ts, value: val });
                }
            }
            Values::Int64(vs) => {
                for (i, (&ts, &v)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val = if validity.is_some_and(|b| !b.get(i)) {
                        PointValue::Null
                    } else if series_type == SeriesType::Counter {
                        PointValue::Counter(v)
                    } else {
                        PointValue::Int64(v)
                    };
                    points.push(DataPoint { ts, value: val });
                }
            }
            Values::Bool(vs) => {
                for (i, (&ts, &v)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val = if validity.is_some_and(|b| !b.get(i)) { PointValue::Null } else { PointValue::Bool(v) };
                    points.push(DataPoint { ts, value: val });
                }
            }
            Values::State(vs) => {
                for (i, (&ts, &code)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val = if validity.is_some_and(|b| !b.get(i)) {
                        PointValue::Null
                    } else {
                        let sname = self.resolve_state_name(id, code);
                        PointValue::State { code, name: sname }
                    };
                    points.push(DataPoint { ts, value: val });
                }
            }
            #[cfg(tsdb_v012)]
            Values::Counter(vs) => {
                for (i, (&ts, &v)) in rows.ts.iter().zip(vs.iter()).enumerate() {
                    let val =
                        if validity.is_some_and(|b| !b.get(i)) { PointValue::Null } else { PointValue::Counter(v) };
                    points.push(DataPoint { ts, value: val });
                }
            }
            _ => {
                return Err(BackendError::Unsupported(
                    "unrecognized value column variant returned by tsdb-client".into(),
                ));
            }
        }

        Ok(RangeQueryResult { id, name, series_type, points })
    }

    fn query_aggregate(&mut self, params: &AggregateQueryParams) -> Result<AggregateQueryResult, BackendError> {
        let (id, name, series_type) = self.resolve_series(&params.series)?;
        let range = make_range(params.start_ms, params.end_ms);
        let order = if params.desc { Order::Desc } else { Order::Asc };
        let c = self.client()?;

        let buckets = if params.twa {
            let mut opts = TwaOpts {
                method: if params.twa_linear { TwaMethod::Linear } else { TwaMethod::Step },
                max_gap_ms: params.max_gap_ms,
                order,
                limit: Some(params.limit),
                approximate: false,
            };
            if opts.max_gap_ms < 0 {
                opts.max_gap_ms = 0;
            }
            let raw = match &params.spec {
                BucketSpec::Single => c.query_twa(id, range, 0, opts)?,
                BucketSpec::FixedMs(ms) => c.query_twa(id, range, *ms, opts)?,
                BucketSpec::Calendar { unit, count, timezone } => {
                    let mut g = Group::new(unit.to_client()).count(*count);
                    if let Some(tz) = timezone {
                        g = g.timezone(tz.clone());
                    }
                    c.query_twa_group(id, range, Some(&g), opts)?
                }
            };
            AggregateBuckets::Twa(raw.into_iter().map(TwaResultBucket::from).collect())
        } else {
            let opts = QueryOpts { order, limit: Some(params.limit), ..QueryOpts::default() };
            let raw = match &params.spec {
                BucketSpec::Single => c.query_agg_ex(id, range, 0, opts)?,
                BucketSpec::FixedMs(ms) => c.query_agg_ex(id, range, *ms, opts)?,
                BucketSpec::Calendar { unit, count, timezone } => {
                    let mut g = Group::new(unit.to_client()).count(*count);
                    if let Some(tz) = timezone {
                        g = g.timezone(tz.clone());
                    }
                    c.query_group(id, range, Some(&g), opts)?
                }
            };
            AggregateBuckets::Standard(raw.into_iter().map(AggBucket::from).collect())
        };

        Ok(AggregateQueryResult { id, name, series_type, buckets })
    }

    fn query_latest(
        &mut self,
        series_names: &[String],
        before_ms: Option<i64>,
        include_nulls: bool,
    ) -> Result<Vec<LatestEntry>, BackendError> {
        let mut opts = LatestOpts::default();
        if let Some(end) = before_ms {
            opts = opts.end(end);
        }
        if include_nulls {
            opts = opts.with_nulls();
        }
        let name_refs: Vec<&str> = series_names.iter().map(String::as_str).collect();
        let raw = self.client()?.latest_by_name(&name_refs, &opts)?;

        let mut out = Vec::with_capacity(raw.len());
        for (name, entry) in series_names.iter().zip(raw) {
            let kind = match entry.kind {
                LatestKind::Value => "value",
                LatestKind::Null => "null",
                LatestKind::None => "none",
            };
            let series_type = entry.ty.map(SeriesType::from_client_type).transpose()?;
            let value = match entry.value {
                Some(LatestValue::Float32(v)) => PointValue::Float32(v),
                Some(LatestValue::Float64(v)) => PointValue::Float64(v),
                Some(LatestValue::Int64(v)) => {
                    if series_type == Some(SeriesType::Counter) {
                        PointValue::Counter(v)
                    } else {
                        PointValue::Int64(v)
                    }
                }
                Some(LatestValue::Bool(v)) => PointValue::Bool(v),
                #[cfg(tsdb_v012)]
                Some(LatestValue::Counter(v)) => PointValue::Counter(v),
                Some(LatestValue::State(code)) => {
                    let state_name = self
                        .client()
                        .ok()
                        .and_then(|c| c.series_lookup(name).ok())
                        .and_then(|sid| self.resolve_state_name(sid, code));
                    PointValue::State { code, name: state_name }
                }
                None => PointValue::Null,
            };
            let ts = matches!(entry.kind, LatestKind::Value | LatestKind::Null).then_some(entry.ts);
            out.push(LatestEntry {
                series: name.clone(),
                status: entry.status.map(|s| s.description().to_string()),
                kind,
                series_type,
                ts,
                value,
            });
        }
        Ok(out)
    }

    fn create_series(&mut self, req: &CreateSeriesRequest) -> Result<SeriesSummary, BackendError> {
        let client_ty = req.series_type.to_client_type()?;
        let c = self.client()?;
        #[cfg(tsdb_v012)]
        let (id, unique_ts) = {
            let flags = if req.unique_ts { tsdb_client::SERIES_UNIQUE_TS } else { 0 };
            (c.series_create_ex(&req.name, client_ty, req.volume_path.as_deref(), flags)?, Some(req.unique_ts))
        };
        #[cfg(not(tsdb_v012))]
        let (id, unique_ts) = (c.series_create(&req.name, client_ty, req.volume_path.as_deref())?, Some(true));
        Ok(SeriesSummary { id, name: req.name.clone(), series_type: req.series_type, volume: volume_of(id), unique_ts })
    }

    fn insert_points(&mut self, series: &SeriesRef, points: &[InputPoint]) -> Result<InsertResult, BackendError> {
        let (id, name, series_type) = self.resolve_series(series)?;
        if points.is_empty() {
            return Ok(InsertResult { id, name, series_type, inserted: 0 });
        }

        let ts: Vec<i64> = points.iter().map(|p| p.ts).collect();
        let mut bitmap = Bitmap::default();
        let mut has_null = false;

        match series_type {
            SeriesType::Float32 => {
                let mut vals = Vec::with_capacity(points.len());
                for (i, p) in points.iter().enumerate() {
                    if p.value.is_null() {
                        has_null = true;
                        bitmap.push(false);
                        vals.push(0.0);
                    } else if let Some(n) = p.value.as_f64() {
                        bitmap.push(true);
                        vals.push(n as f32);
                    } else {
                        return Err(BackendError::InvalidInput(format!(
                            "point[{i}] for float32 series {name:?} must be a number or null"
                        )));
                    }
                }
                let col = build_column(Values::Float32(vals), has_null, bitmap);
                self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
            }
            SeriesType::Float64 => {
                let mut vals = Vec::with_capacity(points.len());
                for (i, p) in points.iter().enumerate() {
                    if p.value.is_null() {
                        has_null = true;
                        bitmap.push(false);
                        vals.push(0.0);
                    } else if let Some(n) = p.value.as_f64() {
                        bitmap.push(true);
                        vals.push(n);
                    } else {
                        return Err(BackendError::InvalidInput(format!(
                            "point[{i}] for float64 series {name:?} must be a number or null"
                        )));
                    }
                }
                let col = build_column(Values::Float64(vals), has_null, bitmap);
                self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
            }
            SeriesType::Int64 | SeriesType::Counter => {
                let mut vals = Vec::with_capacity(points.len());
                for (i, p) in points.iter().enumerate() {
                    if p.value.is_null() {
                        if series_type == SeriesType::Counter {
                            return Err(BackendError::InvalidInput(format!(
                                "point[{i}] for counter series {name:?} cannot be null"
                            )));
                        }
                        has_null = true;
                        bitmap.push(false);
                        vals.push(0);
                    } else if let Some(n) = p.value.as_i64() {
                        if series_type == SeriesType::Counter && n == i64::MIN {
                            return Err(BackendError::InvalidInput(format!(
                                "point[{i}] for counter series {name:?} cannot be i64::MIN (null sentinel)"
                            )));
                        }
                        bitmap.push(true);
                        vals.push(n);
                    } else {
                        return Err(BackendError::InvalidInput(format!(
                            "point[{i}] for {} series {name:?} must be an integer{}",
                            series_type.as_str(),
                            if series_type == SeriesType::Counter { "" } else { " or null" }
                        )));
                    }
                }
                #[cfg(tsdb_v012)]
                if series_type == SeriesType::Counter {
                    self.client()?.counter_add_batch(id, &ts, &vals)?;
                } else {
                    let col = build_column(Values::Int64(vals), has_null, bitmap);
                    self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
                }
                #[cfg(not(tsdb_v012))]
                {
                    let col = build_column(Values::Int64(vals), has_null, bitmap);
                    self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
                }
            }
            SeriesType::Bool => {
                let mut vals = Vec::with_capacity(points.len());
                for (i, p) in points.iter().enumerate() {
                    if p.value.is_null() {
                        has_null = true;
                        bitmap.push(false);
                        vals.push(false);
                    } else if let Some(b) = p.value.as_bool() {
                        bitmap.push(true);
                        vals.push(b);
                    } else {
                        return Err(BackendError::InvalidInput(format!(
                            "point[{i}] for bool series {name:?} must be a boolean or null"
                        )));
                    }
                }
                let col = build_column(Values::Bool(vals), has_null, bitmap);
                self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
            }
            SeriesType::State => {
                // Validate every point before mutating the server's state dictionary.
                for (i, p) in points.iter().enumerate() {
                    let valid = p.value.is_null()
                        || p.value.is_string()
                        || p.value.as_u64().and_then(|v| u32::try_from(v).ok()).is_some();
                    if !valid {
                        return Err(BackendError::InvalidInput(format!(
                            "point[{i}] for state series {name:?} must be a state name string, u32 code, or null"
                        )));
                    }
                }
                let mut codes = Vec::with_capacity(points.len());
                let mut pending_names: HashMap<String, u32> = HashMap::new();
                for p in points {
                    if p.value.is_null() {
                        has_null = true;
                        bitmap.push(false);
                        codes.push(0);
                    } else if let Some(s) = p.value.as_str() {
                        let code = if let Some(&c) = pending_names.get(s) {
                            c
                        } else {
                            let c = self.client()?.state(id, s)?;
                            pending_names.insert(s.to_string(), c);
                            self.state_cache.insert((id, c), Some(s.to_string()));
                            c
                        };
                        bitmap.push(true);
                        codes.push(code);
                    } else if let Some(u) = p.value.as_u64().and_then(|v| u32::try_from(v).ok()) {
                        bitmap.push(true);
                        codes.push(u);
                    }
                }
                let col = build_column(Values::State(codes), has_null, bitmap);
                self.client()?.insert_series_values(id, &ts, col.as_column_ref())?;
            }
        }

        Ok(InsertResult { id, name, series_type, inserted: points.len() })
    }

    fn increment_counter(
        &mut self,
        series: &SeriesRef,
        increments: &[(i64, i64)],
    ) -> Result<CounterIncrementResult, BackendError> {
        let (id, name, series_type) = self.resolve_series(series)?;
        if series_type != SeriesType::Counter && series_type != SeriesType::Int64 {
            return Err(BackendError::InvalidInput(format!(
                "series {name:?} has type {}, expected counter",
                series_type.as_str()
            )));
        }
        if series_type != SeriesType::Counter {
            return Err(BackendError::Unsupported(format!(
                "series {name:?} is int64, not a v0.12.0 counter series; create it with type='counter' once v0.12.0 TSDB_COUNTER is enabled"
            )));
        }
        let ts: Vec<i64> = increments.iter().map(|(t, _)| *t).collect();
        let deltas: Vec<i64> = increments.iter().map(|(_, d)| *d).collect();
        let total_delta: i64 = deltas.iter().copied().fold(0i64, i64::saturating_add);
        #[cfg(tsdb_v012)]
        self.client()?.counter_add_batch(id, &ts, &deltas)?;
        #[cfg(not(tsdb_v012))]
        self.client()?.insert_series_values(id, &ts, ColumnRef::from(ValuesRef::Int64(&deltas)))?;
        Ok(CounterIncrementResult { id, name, applied: increments.len(), total_delta })
    }

    fn set_retention(&mut self, series: &SeriesRef, retention_ms: i64) -> Result<RetentionResult, BackendError> {
        let (id, name, _) = self.resolve_series(series)?;
        self.client()?.set_retention(id, retention_ms)?;
        Ok(RetentionResult { id, name, retention_ms, retention_human: format_duration(retention_ms) })
    }

    fn server_info(&mut self, include_volume_tenants: bool) -> Result<ServerOverview, BackendError> {
        let addr = self.cfg.addr.clone();
        let c = self.client()?;
        let protocol_version = c.protocol_version()?;
        let stats = DbStatsSnapshot::from(c.stats()?);
        let topology = c.topology().ok().map(TopologySnapshot::from_client);
        let server_status = c.server_status().ok().map(|raw| parse_kv_status(&raw));

        let mut opts = TenantOpts::default();
        if include_volume_tenants {
            opts = opts.volumes();
        }
        let tenants = match c.tenant_stats(&[], &opts) {
            Ok(ts) => ts
                .rows
                .into_iter()
                .filter(|r| r.status.is_none())
                .map(|r| TenantVolumeSummary {
                    prefix: if r.prefix.is_empty() { "(none)".to_string() } else { r.prefix },
                    volume: r.volume,
                    series: r.numbers.series,
                    rows: r.numbers.rows,
                    logical_bytes: r.numbers.logical_bytes,
                    ts_bytes: r.numbers.ts_bytes,
                    value_bytes: r.numbers.value_bytes,
                    index_bytes: r.numbers.index_bytes,
                    granules: r.numbers.granules,
                })
                .collect(),
            Err(_) => Vec::new(),
        };

        Ok(ServerOverview { addr, protocol_version, stats, topology, server_status, tenants })
    }
}

fn build_column(values: Values, has_null: bool, bitmap: Bitmap) -> Column {
    Column { values, valid: has_null.then_some(bitmap) }
}

fn make_range(start_ms: Option<i64>, end_ms: Option<i64>) -> (Bound<i64>, Bound<i64>) {
    let lo = match start_ms {
        Some(s) => Bound::Included(s),
        None => Bound::Unbounded,
    };
    let hi = match end_ms {
        Some(e) => Bound::Excluded(e),
        None => Bound::Unbounded,
    };
    (lo, hi)
}

fn parse_kv_status(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            map.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    map
}

/// Maps `TSDB_ROLE_*` (`include/tsdb_protocol.h`) to a readable name.
fn role_name(role: u8) -> &'static str {
    match role {
        0 => "none",
        1 => "owner",
        2 => "standby",
        3 => "follower",
        _ => "unknown",
    }
}

/// Maps `TSDB_HEALTH_*` (`include/tsdb_protocol.h`) to a readable name.
fn health_name(health: u8) -> &'static str {
    match health {
        0 => "available",
        1 => "degraded",
        2 => "unavailable",
        _ => "unknown",
    }
}

/// Iterative glob matcher supporting `*` (0+ chars) and `?` (1 char) without recursion or ReDoS.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matching_handles_wildcards_and_edge_cases() {
        assert!(glob_match("*", "cpu.host1.usage"));
        assert!(glob_match("cpu.*", "cpu.host1"));
        assert!(glob_match("cpu.*.usage", "cpu.host1.usage"));
        assert!(!glob_match("cpu.*.usage", "mem.host1.usage"));
        assert!(glob_match("sensor_?", "sensor_1"));
        assert!(!glob_match("sensor_?", "sensor_12"));
        assert!(glob_match("*a*b*c*", "xxayybbzzc"));
        assert!(!glob_match("*a*b*c*", "xxayybbzz"));
        assert!(glob_match("", ""));
        assert!(!glob_match("", "x"));
    }

    #[test]
    fn series_type_parsing_and_sid_math() {
        assert_eq!(SeriesType::parse("float32").unwrap(), SeriesType::Float32);
        assert_eq!(SeriesType::parse("COUNTER").unwrap(), SeriesType::Counter);
        assert!(SeriesType::parse("blob").is_err());

        let id = make_series_id(3, 42);
        assert_eq!(volume_of(id), 3);
        assert_eq!(id as u32, 42);
    }
}
