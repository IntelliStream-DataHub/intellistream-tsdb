// SPDX-License-Identifier: AGPL-3.0-only
//! Backend abstraction over `tsdb-client` (single node or cluster) plus an
//! in-memory implementation for unit tests.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use tsdb_client::{
    Bitmap, ClusterClient, ClusterOptions, Column, ColumnRef, ConnectOptions, Error as ClientError, QueryOpts,
    SeriesId, Status, ValueType, Values, ValuesRef, volume_of,
};

/// Series value type supported by the SQL layer (includes v0.12.0 `Counter`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlSeriesType {
    Float32,
    Float64,
    Int64,
    Bool,
    State,
    Counter,
}

impl SqlSeriesType {
    /// Canonical lowercase name reported in `tsdb.series.type`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Float32 => "float32",
            Self::Float64 => "float64",
            Self::Int64 => "int64",
            Self::Bool => "bool",
            Self::State => "state",
            Self::Counter => "counter",
        }
    }

    /// Arrow `DataType` for the `value` column of a per-series table.
    pub fn per_series_arrow_type(self) -> DataType {
        match self {
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Int64 | Self::Counter => DataType::Int64,
            Self::Bool => DataType::Boolean,
            Self::State => DataType::Utf8,
        }
    }

    /// Convert from `tsdb_client::ValueType` (forward-compatible with v0.12.0 `Counter`).
    pub fn from_client_type(ty: ValueType) -> Result<Self, BackendError> {
        match ty {
            ValueType::Float32 => Ok(Self::Float32),
            ValueType::Float64 => Ok(Self::Float64),
            ValueType::Int64 => Ok(Self::Int64),
            ValueType::Bool => Ok(Self::Bool),
            ValueType::State => Ok(Self::State),
            #[cfg(tsdb_v012)]
            ValueType::Counter => Ok(Self::Counter),
            other => {
                if other.name() == "counter" || other.code() == 5 {
                    Ok(Self::Counter)
                } else {
                    Err(BackendError::Internal(format!(
                        "unsupported tsdb value type '{}' (code {})",
                        other.name(),
                        other.code()
                    )))
                }
            }
        }
    }

    /// Convert to `tsdb_client::ValueType` when creating a series on the wire.
    pub fn to_client_type(self) -> Result<ValueType, BackendError> {
        match self {
            Self::Float32 => Ok(ValueType::Float32),
            Self::Float64 => Ok(ValueType::Float64),
            Self::Int64 => Ok(ValueType::Int64),
            Self::Bool => Ok(ValueType::Bool),
            Self::State => Ok(ValueType::State),
            #[cfg(tsdb_v012)]
            Self::Counter => Ok(ValueType::Counter),
            #[cfg(not(tsdb_v012))]
            Self::Counter => Err(BackendError::InvalidArgument(
                "TSDB_COUNTER requires tsdb-client v0.12.0+ protocol 16 support".to_owned(),
            )),
        }
    }
}

impl fmt::Display for SqlSeriesType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Metadata describing one series in tsdb.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesMeta {
    pub id: SeriesId,
    pub name: String,
    pub value_type: SqlSeriesType,
    pub volume: i32,
    pub retention_ms: i64,
    pub unique_ts: bool,
}

/// Half-open timestamp range `[start_ms, end_ms)` plus optional row limit pushed into tsdb.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsdbQueryRange {
    pub start_ms: i64,
    pub end_ms: i64,
    pub limit: Option<u64>,
}

impl Default for TsdbQueryRange {
    fn default() -> Self {
        Self { start_ms: i64::MIN, end_ms: i64::MAX, limit: None }
    }
}

impl TsdbQueryRange {
    pub fn is_empty(&self) -> bool {
        self.start_ms >= self.end_ms || self.limit == Some(0)
    }
}

/// Typed value buffer decoupled from `tsdb_client::Values` so all v0.12.0 types
/// (including `Counter`) work uniformly across live and mock backends.
#[derive(Debug, Clone, PartialEq)]
pub enum TypedValues {
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    Int64(Vec<i64>),
    Bool(Vec<bool>),
    State(Vec<u32>),
    Counter(Vec<i64>),
}

impl TypedValues {
    pub fn empty(ty: SqlSeriesType) -> Self {
        match ty {
            SqlSeriesType::Float32 => Self::Float32(Vec::new()),
            SqlSeriesType::Float64 => Self::Float64(Vec::new()),
            SqlSeriesType::Int64 => Self::Int64(Vec::new()),
            SqlSeriesType::Bool => Self::Bool(Vec::new()),
            SqlSeriesType::State => Self::State(Vec::new()),
            SqlSeriesType::Counter => Self::Counter(Vec::new()),
        }
    }

    pub fn value_type(&self) -> SqlSeriesType {
        match self {
            Self::Float32(_) => SqlSeriesType::Float32,
            Self::Float64(_) => SqlSeriesType::Float64,
            Self::Int64(_) => SqlSeriesType::Int64,
            Self::Bool(_) => SqlSeriesType::Bool,
            Self::State(_) => SqlSeriesType::State,
            Self::Counter(_) => SqlSeriesType::Counter,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Float32(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Bool(v) => v.len(),
            Self::State(v) => v.len(),
            Self::Counter(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn from_client_column(col: Column, ty: SqlSeriesType) -> Result<Self, BackendError> {
        if ty == SqlSeriesType::Counter
            && let Some(s) = col.as_slice::<i64>()
        {
            return Ok(Self::Counter(s.to_vec()));
        }
        match col.values {
            Values::Float32(v) => Ok(Self::Float32(v)),
            Values::Float64(v) => Ok(Self::Float64(v)),
            Values::Int64(v) => Ok(Self::Int64(v)),
            Values::Bool(v) => Ok(Self::Bool(v)),
            Values::State(v) => Ok(Self::State(v)),
            #[cfg(tsdb_v012)]
            Values::Counter(v) => Ok(Self::Counter(v)),
            other => Err(BackendError::Internal(format!(
                "unsupported tsdb column value type '{:?}'",
                other.value_type()
            ))),
        }
    }
}

/// Raw rows returned by a tsdb range scan for a single series.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesRows {
    pub ts: Vec<i64>,
    pub values: TypedValues,
    /// `None` when every row is non-null; otherwise `valid[i] == false` means row `i` is NULL.
    pub valid: Option<Vec<bool>>,
}

impl SeriesRows {
    pub fn empty(ty: SqlSeriesType) -> Self {
        Self { ts: Vec::new(), values: TypedValues::empty(ty), valid: None }
    }

    pub fn len(&self) -> usize {
        self.ts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }

    pub fn is_null(&self, idx: usize) -> bool {
        self.valid.as_ref().is_some_and(|v| !v[idx])
    }
}

/// Errors produced by a tsdb backend.
#[derive(Debug, Clone)]
pub enum BackendError {
    Auth(String),
    Denied(String),
    NotFound(String),
    InvalidArgument(String),
    Unavailable(String),
    Io(String),
    Internal(String),
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auth(m) => write!(f, "authentication failed: {m}"),
            Self::Denied(m) => write!(f, "permission denied: {m}"),
            Self::NotFound(m) => write!(f, "not found: {m}"),
            Self::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Self::Unavailable(m) => write!(f, "backend unavailable: {m}"),
            Self::Io(m) => write!(f, "I/O error: {m}"),
            Self::Internal(m) => write!(f, "internal error: {m}"),
        }
    }
}

impl std::error::Error for BackendError {}

impl From<ClientError> for BackendError {
    fn from(err: ClientError) -> Self {
        match err {
            ClientError::Auth(m) => Self::Auth(m_or_status(m)),
            ClientError::Server(Status::Auth) => Self::Auth("authentication required".to_owned()),
            ClientError::Server(Status::Denied) => Self::Denied("access denied by tsdbd".to_owned()),
            ClientError::Server(Status::NotFound) => Self::NotFound("series or state not found".to_owned()),
            ClientError::Server(Status::Invalid) => Self::InvalidArgument("invalid request".to_owned()),
            ClientError::Server(Status::Unavailable | Status::Moved) => Self::Unavailable(err.to_string()),
            ClientError::InvalidArgument(m) => Self::InvalidArgument(m),
            ClientError::Io(e) => Self::Io(e.to_string()),
            other => Self::Internal(other.to_string()),
        }
    }
}

fn m_or_status(s: String) -> String {
    if s.is_empty() { "authentication required".to_owned() } else { s }
}

impl From<BackendError> for datafusion::error::DataFusionError {
    fn from(err: BackendError) -> Self {
        datafusion::error::DataFusionError::External(Box::new(err))
    }
}

/// Result of enumerating series from the backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesList {
    pub series: Vec<SeriesMeta>,
    /// True when enumeration stopped on `Status::Denied` under restricted credentials
    /// (so additional readable series may exist at higher IDs until protocol 16 `SERIES_LIST` lands).
    pub incomplete: bool,
}

/// Async backend interface used by all DataFusion providers and DML sinks.
#[async_trait]
pub trait TsdbBackend: fmt::Debug + Send + Sync {
    async fn list_series(&self) -> Result<Vec<SeriesMeta>, BackendError> {
        Ok(self.list_series_checked().await?.series)
    }
    async fn list_series_checked(&self) -> Result<SeriesList, BackendError>;
    async fn lookup_series(&self, name: &str) -> Result<Option<SeriesMeta>, BackendError>;
    async fn ensure_series(&self, name: &str, ty: SqlSeriesType) -> Result<SeriesMeta, BackendError>;
    async fn query_rows(&self, series: &SeriesMeta, range: TsdbQueryRange) -> Result<SeriesRows, BackendError>;
    async fn insert_rows(
        &self,
        series: &SeriesMeta,
        ts: &[i64],
        values: &TypedValues,
        valid: Option<&[bool]>,
    ) -> Result<(), BackendError>;
    async fn state_name(&self, series_id: SeriesId, code: u32) -> Result<String, BackendError>;
    async fn ensure_state(&self, series_id: SeriesId, name: &str) -> Result<u32, BackendError>;
    fn invalidate_cache(&self) {}
}

/// Connection configuration used to build a [`LiveTsdbBackend`].
#[derive(Debug, Clone)]
pub struct TsdbConfig {
    /// Single `host:port` or comma-separated cluster seed list.
    pub addr: String,
    pub user: Option<String>,
    pub password: Option<String>,
    /// Allow unauthenticated PostgreSQL clients on loopback when static `user`/`password` are configured.
    pub trust_local: bool,
    pub connect_timeout: Duration,
    pub cache_ttl: Duration,
}

impl TsdbConfig {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            user: None,
            password: None,
            trust_local: false,
            connect_timeout: Duration::from_secs(10),
            cache_ttl: Duration::from_secs(5),
        }
    }

    pub fn with_credentials(mut self, user: Option<String>, password: Option<String>) -> Self {
        self.user = user;
        self.password = password;
        self
    }

    pub fn with_trust_local(mut self, trust_local: bool) -> Self {
        self.trust_local = trust_local;
        self
    }

    fn cluster_options(&self) -> ClusterOptions {
        let mut conn = ConnectOptions::new().timeout(Some(self.connect_timeout));
        if let Some(u) = &self.user {
            conn = conn.user(u.clone());
        }
        if let Some(p) = &self.password {
            conn = conn.password(p.clone());
        }
        ClusterOptions::new().connect(conn)
    }
}

/// Maximum consecutive `Status::Denied` probe responses before ending a volume scan
/// (applies only to restricted non-superuser accounts when falling back to ID probing on v0.11).
#[cfg(not(tsdb_v012))]
const MAX_CONSECUTIVE_DENIED: u32 = 64;

#[derive(Debug, Default)]
struct MetaCache {
    series: Vec<SeriesMeta>,
    incomplete: bool,
    by_name: HashMap<String, SeriesMeta>,
    fetched_at: Option<Instant>,
}

/// Live backend talking to a single `tsdbd` node or cluster via [`ClusterClient`].
pub struct LiveTsdbBackend {
    client: Arc<ClusterClient>,
    cache_ttl: Duration,
    meta_cache: RwLock<MetaCache>,
    state_code_to_name: RwLock<HashMap<(SeriesId, u32), String>>,
    state_name_to_code: RwLock<HashMap<(SeriesId, String), u32>>,
}

impl fmt::Debug for LiveTsdbBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveTsdbBackend")
            .field("cache_ttl", &self.cache_ttl)
            .finish_non_exhaustive()
    }
}

impl LiveTsdbBackend {
    /// Connect to `tsdbd` (blocking handshake offloaded to a blocking thread).
    pub async fn connect(config: TsdbConfig) -> Result<Self, BackendError> {
        let cache_ttl = config.cache_ttl;
        let client = tokio::task::spawn_blocking(move || {
            let opts = config.cluster_options();
            ClusterClient::connect(&config.addr, opts)
        })
        .await
        .map_err(|e| BackendError::Internal(format!("connect task failed: {e}")))??;

        Ok(Self {
            client: Arc::new(client),
            cache_ttl,
            meta_cache: RwLock::new(MetaCache::default()),
            state_code_to_name: RwLock::new(HashMap::new()),
            state_name_to_code: RwLock::new(HashMap::new()),
        })
    }

    fn cached_series_list(&self) -> Option<SeriesList> {
        let cache = self.meta_cache.read().unwrap_or_else(|e| e.into_inner());
        let fetched = cache.fetched_at?;
        if fetched.elapsed() <= self.cache_ttl {
            Some(SeriesList {
                series: cache.series.clone(),
                incomplete: cache.incomplete,
            })
        } else {
            None
        }
    }

    fn cached_series_by_name(&self, name: &str) -> Option<SeriesMeta> {
        let cache = self.meta_cache.read().unwrap_or_else(|e| e.into_inner());
        let fetched = cache.fetched_at?;
        if fetched.elapsed() <= self.cache_ttl {
            cache.by_name.get(name).cloned()
        } else {
            None
        }
    }

    fn update_cache(&self, list: &SeriesList) {
        let mut cache = self.meta_cache.write().unwrap_or_else(|e| e.into_inner());
        cache.by_name.clear();
        for m in &list.series {
            cache.by_name.insert(m.name.clone(), m.clone());
        }
        cache.series = list.series.clone();
        cache.incomplete = list.incomplete;
        cache.fetched_at = Some(Instant::now());
    }

    fn insert_cache_entry(&self, meta: SeriesMeta) {
        let mut cache = self.meta_cache.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = cache.series.iter_mut().find(|s| s.name == meta.name) {
            *existing = meta.clone();
        } else {
            cache.series.push(meta.clone());
        }
        cache.by_name.insert(meta.name.clone(), meta);
    }
}

/// Fetch retention for `sid`, treating permission/not-found/unsupported replies as 0
/// while propagating real transport or server failures.
fn retention_or_default(client: &ClusterClient, sid: SeriesId) -> Result<i64, BackendError> {
    match client.retention(sid) {
        Ok(r) => Ok(r),
        Err(ClientError::Server(Status::NotFound | Status::Denied | Status::Invalid)) => Ok(0),
        Err(e) => Err(e.into()),
    }
}

/// Query `SERIES_FLAGS` for `sid` on v0.12.0+ (`TSDB_SERIES_UNIQUE_TS`), or return `false` on v0.11.
#[cfg(tsdb_v012)]
fn series_unique_ts(client: &ClusterClient, sid: SeriesId) -> Result<bool, BackendError> {
    match client.series_flags(sid) {
        Ok(flags) => Ok((flags & tsdb_client::SERIES_UNIQUE_TS) != 0),
        Err(ClientError::Server(Status::NotFound | Status::Denied | Status::Invalid)) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(not(tsdb_v012))]
fn series_unique_ts(_client: &ClusterClient, _sid: SeriesId) -> Result<bool, BackendError> {
    Ok(false)
}

/// Enumerate all visible series from a `ClusterClient` via protocol 16 `TSDB_OP_SERIES_LIST`.
#[cfg(tsdb_v012)]
fn enumerate_series_blocking(client: &ClusterClient) -> Result<SeriesList, BackendError> {
    let mut out = Vec::new();
    let mut cursor: u64 = 0;
    loop {
        let page = client.series_list("", 1000, cursor)?;
        for item in page.series {
            let value_type = SqlSeriesType::from_client_type(item.value_type)?;
            let retention_ms = retention_or_default(client, item.id)?;
            let unique_ts = item.unique_ts();
            out.push(SeriesMeta {
                id: item.id,
                name: item.name,
                value_type,
                volume: i32::from(volume_of(item.id)),
                retention_ms,
                unique_ts,
            });
        }
        if page.next_cursor == 0 {
            break;
        }
        cursor = page.next_cursor;
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(SeriesList { series: out, incomplete: false })
}

/// Enumerate all visible series from a `ClusterClient` (v0.11.0 fallback via per-volume ID probing).
#[cfg(not(tsdb_v012))]
fn enumerate_series_blocking(client: &ClusterClient) -> Result<SeriesList, BackendError> {
    let topo = client.topology();
    let mut volumes: Vec<u16> = topo.volumes.iter().map(|v| v.vol).collect();
    if !volumes.contains(&0) {
        volumes.push(0);
    }
    volumes.sort_unstable();
    volumes.dedup();

    let mut out = Vec::new();
    let mut incomplete = false;
    for vol in volumes {
        let mut local: u32 = 0;
        let mut consecutive_denied: u32 = 0;
        loop {
            let sid: SeriesId = ((u64::from(vol) + 1) << 32) | u64::from(local);
            match client.series_name(sid) {
                Ok(name) => {
                    consecutive_denied = 0;
                    let value_type = match client.series_type(sid) {
                        Ok(ty) => SqlSeriesType::from_client_type(ty)?,
                        Err(ClientError::Server(Status::NotFound | Status::Denied)) => {
                            match local.checked_add(1) {
                                Some(next) => {
                                    local = next;
                                    continue;
                                }
                                None => break,
                            }
                        }
                        Err(e) => return Err(e.into()),
                    };
                    let retention_ms = retention_or_default(client, sid)?;
                    out.push(SeriesMeta {
                        id: sid,
                        name,
                        value_type,
                        volume: i32::from(vol),
                        retention_ms,
                        unique_ts: false,
                    });
                }
                Err(ClientError::Server(Status::NotFound)) => break,
                Err(ClientError::Server(Status::Denied)) => {
                    consecutive_denied += 1;
                    if consecutive_denied >= MAX_CONSECUTIVE_DENIED {
                        incomplete = true;
                        break;
                    }
                }
                Err(e) => return Err(e.into()),
            }
            match local.checked_add(1) {
                Some(next) => local = next,
                None => break,
            }
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(SeriesList { series: out, incomplete })
}

#[async_trait]
impl TsdbBackend for LiveTsdbBackend {
    async fn list_series_checked(&self) -> Result<SeriesList, BackendError> {
        if let Some(cached) = self.cached_series_list() {
            return Ok(cached);
        }
        let client = Arc::clone(&self.client);
        let list = tokio::task::spawn_blocking(move || enumerate_series_blocking(&client))
            .await
            .map_err(|e| BackendError::Internal(format!("list_series join error: {e}")))??;
        self.update_cache(&list);
        Ok(list)
    }

    async fn lookup_series(&self, name: &str) -> Result<Option<SeriesMeta>, BackendError> {
        if let Some(meta) = self.cached_series_by_name(name) {
            return Ok(Some(meta));
        }
        let client = Arc::clone(&self.client);
        let name_owned = name.to_owned();
        let found = tokio::task::spawn_blocking(move || -> Result<Option<SeriesMeta>, BackendError> {
            match client.series_lookup(&name_owned) {
                Ok(sid) => {
                    let ty = SqlSeriesType::from_client_type(client.series_type(sid)?)?;
                    let retention_ms = retention_or_default(&client, sid)?;
                    let unique_ts = series_unique_ts(&client, sid)?;
                    let volume = i32::from(volume_of(sid));
                    Ok(Some(SeriesMeta {
                        id: sid,
                        name: name_owned,
                        value_type: ty,
                        volume,
                        retention_ms,
                        unique_ts,
                    }))
                }
                Err(ClientError::Server(Status::NotFound)) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
        .await
        .map_err(|e| BackendError::Internal(format!("lookup_series join error: {e}")))??;

        if let Some(ref meta) = found {
            self.insert_cache_entry(meta.clone());
        }
        Ok(found)
    }

    async fn ensure_series(&self, name: &str, ty: SqlSeriesType) -> Result<SeriesMeta, BackendError> {
        if let Some(existing) = self.lookup_series(name).await? {
            return Ok(existing);
        }
        let client_ty = ty.to_client_type()?;
        let client = Arc::clone(&self.client);
        let name_owned = name.to_owned();
        let meta = tokio::task::spawn_blocking(move || -> Result<SeriesMeta, BackendError> {
            let sid = client.series_create(&name_owned, client_ty, None)?;
            let actual_ty = SqlSeriesType::from_client_type(client.series_type(sid)?)?;
            let retention_ms = retention_or_default(&client, sid)?;
            let unique_ts = series_unique_ts(&client, sid)?;
            let volume = i32::from(volume_of(sid));
            Ok(SeriesMeta {
                id: sid,
                name: name_owned,
                value_type: actual_ty,
                volume,
                retention_ms,
                unique_ts,
            })
        })
        .await
        .map_err(|e| BackendError::Internal(format!("ensure_series join error: {e}")))??;

        self.insert_cache_entry(meta.clone());
        Ok(meta)
    }

    async fn query_rows(&self, series: &SeriesMeta, range: TsdbQueryRange) -> Result<SeriesRows, BackendError> {
        if range.is_empty() {
            return Ok(SeriesRows::empty(series.value_type));
        }
        let client = Arc::clone(&self.client);
        let sid = series.id;
        let ty = series.value_type;
        let rows = tokio::task::spawn_blocking(move || -> Result<SeriesRows, BackendError> {
            let mut opts = QueryOpts::asc();
            if let Some(limit) = range.limit {
                opts = opts.limit(limit);
            }
            let r = client.query_rows(sid, range.start_ms..range.end_ms, opts)?;
            let valid = r.values.valid.as_ref().map(|bm| bm.iter().collect::<Vec<bool>>());
            let values = TypedValues::from_client_column(r.values, ty)?;
            Ok(SeriesRows { ts: r.ts, values, valid })
        })
        .await
        .map_err(|e| BackendError::Internal(format!("query_rows join error: {e}")))??;
        Ok(rows)
    }

    async fn insert_rows(
        &self,
        series: &SeriesMeta,
        ts: &[i64],
        values: &TypedValues,
        valid: Option<&[bool]>,
    ) -> Result<(), BackendError> {
        if ts.is_empty() {
            return Ok(());
        }
        let client = Arc::clone(&self.client);
        let sid = series.id;
        let ts_owned = ts.to_vec();
        let values_owned = values.clone();
        let valid_owned = valid.map(|v| v.to_vec());

        tokio::task::spawn_blocking(move || -> Result<(), BackendError> {
            let bitmap = valid_owned.map(|v| v.into_iter().collect::<Bitmap>());
            fn make_col<'a>(vals: ValuesRef<'a>, bitmap: &'a Option<Bitmap>) -> ColumnRef<'a> {
                match bitmap {
                    Some(bm) => ColumnRef::new(vals).with_validity(bm),
                    None => ColumnRef::new(vals),
                }
            }
            match &values_owned {
                TypedValues::Float32(v) => client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::Float32(v), &bitmap))?,
                TypedValues::Float64(v) => client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::Float64(v), &bitmap))?,
                TypedValues::Int64(v) => client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::Int64(v), &bitmap))?,
                TypedValues::Bool(v) => client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::Bool(v), &bitmap))?,
                TypedValues::State(v) => client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::State(v), &bitmap))?,
                #[cfg(tsdb_v012)]
                TypedValues::Counter(v) => {
                    client.insert_series_values(sid, &ts_owned, make_col(ValuesRef::Counter(v), &bitmap))?;
                }
                #[cfg(not(tsdb_v012))]
                TypedValues::Counter(_) => {
                    return Err(BackendError::InvalidArgument(
                        "TSDB_COUNTER insert requires tsdb-client v0.12.0+ protocol 16 support".to_owned(),
                    ));
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| BackendError::Internal(format!("insert_rows join error: {e}")))??;
        Ok(())
    }

    async fn state_name(&self, series_id: SeriesId, code: u32) -> Result<String, BackendError> {
        if let Some(name) = self
            .state_code_to_name
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(series_id, code))
            .cloned()
        {
            return Ok(name);
        }
        let client = Arc::clone(&self.client);
        let name = tokio::task::spawn_blocking(move || client.state_name(series_id, code))
            .await
            .map_err(|e| BackendError::Internal(format!("state_name join error: {e}")))??;
        self.state_code_to_name
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert((series_id, code), name.clone());
        self.state_name_to_code
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert((series_id, name.clone()), code);
        Ok(name)
    }

    async fn ensure_state(&self, series_id: SeriesId, name: &str) -> Result<u32, BackendError> {
        if let Some(&code) = self
            .state_name_to_code
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(series_id, name.to_owned()))
        {
            return Ok(code);
        }
        let client = Arc::clone(&self.client);
        let name_owned = name.to_owned();
        let code = tokio::task::spawn_blocking(move || client.state(series_id, &name_owned))
            .await
            .map_err(|e| BackendError::Internal(format!("ensure_state join error: {e}")))??;
        self.state_name_to_code
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert((series_id, name.to_owned()), code);
        self.state_code_to_name
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert((series_id, code), name.to_owned());
        Ok(code)
    }

    fn invalidate_cache(&self) {
        let mut cache = self.meta_cache.write().unwrap_or_else(|e| e.into_inner());
        cache.fetched_at = None;
    }
}

/// Recorded scan call on [`MemoryTsdbBackend`] for verifying predicate pushdown in tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedQuery {
    pub series_name: String,
    pub range: TsdbQueryRange,
}

#[derive(Debug, Clone)]
enum StoredPoint {
    Float32(Option<f32>),
    Float64(Option<f64>),
    Int64(Option<i64>),
    Bool(Option<bool>),
    State(Option<u32>),
    Counter(Option<i64>),
}

#[derive(Debug, Default)]
struct MemoryState {
    next_local: u32,
    series: BTreeMap<String, SeriesMeta>,
    rows: HashMap<SeriesId, Vec<(i64, StoredPoint)>>,
    state_dicts: HashMap<SeriesId, Vec<String>>,
    recorded_queries: Vec<RecordedQuery>,
}

/// In-memory [`TsdbBackend`] supporting all v0.12.0 types (including `Counter` delta
/// coalescing and duplicate-by-default timestamps) and query recording for pushdown tests.
#[derive(Debug, Default)]
pub struct MemoryTsdbBackend {
    inner: Mutex<MemoryState>,
}

impl MemoryTsdbBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a series with explicit metadata (volume, retention, unique_ts).
    pub fn add_series(
        &self,
        name: &str,
        value_type: SqlSeriesType,
        volume: i32,
        retention_ms: i64,
        unique_ts: bool,
    ) -> SeriesMeta {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = st.series.get(name) {
            return existing.clone();
        }
        let local = st.next_local;
        st.next_local += 1;
        let vol_u16 = u16::try_from(volume).expect("volume must fit in u16 (0..=65535)");
        let id: SeriesId = ((u64::from(vol_u16) + 1) << 32) | u64::from(local);
        let meta = SeriesMeta {
            id,
            name: name.to_owned(),
            value_type,
            volume,
            retention_ms,
            unique_ts,
        };
        st.series.insert(name.to_owned(), meta.clone());
        st.rows.entry(id).or_default();
        meta
    }

    /// Return all `query_rows` invocations recorded so far.
    pub fn recorded_queries(&self) -> Vec<RecordedQuery> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).recorded_queries.clone()
    }

    /// Clear the recorded query log.
    pub fn clear_recorded_queries(&self) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).recorded_queries.clear();
    }
}

fn counter_coalesce_add(a: i64, b: i64) -> i64 {
    a.saturating_add(b).max(i64::MIN + 1)
}

#[async_trait]
impl TsdbBackend for MemoryTsdbBackend {
    async fn list_series_checked(&self) -> Result<SeriesList, BackendError> {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(SeriesList {
            series: st.series.values().cloned().collect(),
            incomplete: false,
        })
    }

    async fn lookup_series(&self, name: &str) -> Result<Option<SeriesMeta>, BackendError> {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(st.series.get(name).cloned())
    }

    async fn ensure_series(&self, name: &str, ty: SqlSeriesType) -> Result<SeriesMeta, BackendError> {
        Ok(self.add_series(name, ty, 0, 0, false))
    }

    async fn query_rows(&self, series: &SeriesMeta, range: TsdbQueryRange) -> Result<SeriesRows, BackendError> {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.recorded_queries.push(RecordedQuery {
            series_name: series.name.clone(),
            range,
        });
        if range.is_empty() {
            return Ok(SeriesRows::empty(series.value_type));
        }

        let Some(entries) = st.rows.get(&series.id) else {
            return Ok(SeriesRows::empty(series.value_type));
        };

        let mut filtered: Vec<(i64, &StoredPoint)> = entries
            .iter()
            .filter(|(t, _)| *t >= range.start_ms && *t < range.end_ms)
            .map(|(t, p)| (*t, p))
            .collect();
        filtered.sort_by_key(|(t, _)| *t);

        if let Some(limit) = range.limit {
            filtered.truncate(limit as usize);
        }

        let mut ts = Vec::with_capacity(filtered.len());
        let mut valid = Vec::with_capacity(filtered.len());
        let mut has_null = false;

        match series.value_type {
            SqlSeriesType::Float32 => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::Float32(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(0.0);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::Float32(vals), valid: has_null.then_some(valid) })
            }
            SqlSeriesType::Float64 => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::Float64(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(0.0);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::Float64(vals), valid: has_null.then_some(valid) })
            }
            SqlSeriesType::Int64 => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::Int64(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(0);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::Int64(vals), valid: has_null.then_some(valid) })
            }
            SqlSeriesType::Bool => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::Bool(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(false);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::Bool(vals), valid: has_null.then_some(valid) })
            }
            SqlSeriesType::State => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::State(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(0);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::State(vals), valid: has_null.then_some(valid) })
            }
            SqlSeriesType::Counter => {
                let mut vals = Vec::with_capacity(filtered.len());
                for (t, p) in filtered {
                    ts.push(t);
                    match p {
                        StoredPoint::Counter(Some(v)) => {
                            vals.push(*v);
                            valid.push(true);
                        }
                        _ => {
                            vals.push(0);
                            valid.push(false);
                            has_null = true;
                        }
                    }
                }
                Ok(SeriesRows { ts, values: TypedValues::Counter(vals), valid: has_null.then_some(valid) })
            }
        }
    }

    async fn insert_rows(
        &self,
        series: &SeriesMeta,
        ts: &[i64],
        values: &TypedValues,
        valid: Option<&[bool]>,
    ) -> Result<(), BackendError> {
        if ts.len() != values.len() {
            return Err(BackendError::InvalidArgument("ts and values length mismatch".to_owned()));
        }
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let rows = st.rows.entry(series.id).or_default();

        for (i, &t) in ts.iter().enumerate() {
            if t == i64::MAX {
                return Err(BackendError::InvalidArgument("timestamp i64::MAX is reserved".to_owned()));
            }
            let is_valid = valid.is_none_or(|v| v[i]);
            let point = match values {
                TypedValues::Float32(v) => StoredPoint::Float32(is_valid.then_some(v[i])),
                TypedValues::Float64(v) => StoredPoint::Float64(is_valid.then_some(v[i])),
                TypedValues::Int64(v) => StoredPoint::Int64(is_valid.then_some(v[i])),
                TypedValues::Bool(v) => StoredPoint::Bool(is_valid.then_some(v[i])),
                TypedValues::State(v) => StoredPoint::State(is_valid.then_some(v[i])),
                TypedValues::Counter(v) => StoredPoint::Counter(is_valid.then_some(v[i])),
            };

            if series.value_type == SqlSeriesType::Counter {
                // Coalesce same-ms deltas per v0.12.0 contract: null + x = x, null + null = null.
                if let Some((_, existing)) = rows.iter_mut().find(|(et, _)| *et == t) {
                    if let (StoredPoint::Counter(cur), StoredPoint::Counter(delta)) = (existing, point) {
                        *cur = match (*cur, delta) {
                            (Some(a), Some(b)) => Some(counter_coalesce_add(a, b)),
                            (Some(a), None) => Some(a),
                            (None, Some(b)) => Some(b),
                            (None, None) => None,
                        };
                    }
                } else {
                    rows.push((t, point));
                }
            } else if series.unique_ts {
                if let Some(pos) = rows.iter().position(|(et, _)| *et == t) {
                    rows[pos].1 = point;
                } else {
                    rows.push((t, point));
                }
            } else {
                rows.push((t, point));
            }
        }
        Ok(())
    }

    async fn state_name(&self, series_id: SeriesId, code: u32) -> Result<String, BackendError> {
        let st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let dict = st.state_dicts.get(&series_id);
        let idx = code.checked_sub(1).ok_or_else(|| BackendError::NotFound("state code 0".to_owned()))? as usize;
        dict.and_then(|d| d.get(idx))
            .cloned()
            .ok_or_else(|| BackendError::NotFound(format!("unknown state code {code}")))
    }

    async fn ensure_state(&self, series_id: SeriesId, name: &str) -> Result<u32, BackendError> {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let dict = st.state_dicts.entry(series_id).or_default();
        if let Some(pos) = dict.iter().position(|s| s == name) {
            return Ok((pos + 1) as u32);
        }
        dict.push(name.to_owned());
        Ok(dict.len() as u32)
    }
}
