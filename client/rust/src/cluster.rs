// SPDX-License-Identifier: Apache-2.0
//! Cluster-aware smart-routing client with per-node connection pools, background topology refresh,
//! and automatic reconnect.
//!
//! [`ClusterClient`] maintains a cached routing table built from `TOPOLOGY` responses (mapping each
//! volume ID and volume path directly to its current leader node) and a per-node connection pool.
//! Requests route straight to the owning leader in a single hop instead of bouncing through a single
//! socket on `MOVED`. A background daemon thread refreshes the topology periodically and wakes
//! immediately on any `MOVED`, `UNAVAILABLE`, or transport disconnect.

use std::collections::{HashMap, HashSet};
use std::io;
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::SeriesId;
use crate::client::{Client, ConnectOptions, DEFAULT_COMPRESSION};
use crate::error::{Error, Result, Status};
use crate::filter::{FilterConfig, SeriesFilter};
use crate::ha::{self, DEFAULT_RETRY_BUDGET, ErrorInfo, MOVED_HANDOFF, Topology};
use crate::latest::{Latest, LatestOpts};
use crate::tls::ReconnectOptions;
use crate::types::{
    Bucket, Group, LOSSY_MULTI_MAX, LOSSY_RULE_ALL_VOLUMES, LossyBound, LossyConfig, LossyRule, LossySelector,
    Points, QueryOpts, Rows, SummaryPolicy, SummaryRule, TwaBucket, TwaOpts,
};
use crate::value::{Bitmap, ColumnRef, Value, ValueType, ValuesRef};

/// Role code for a volume's leader in `TOPOLOGY` (`TSDB_ROLE_OWNER`).
const ROLE_OWNER: u8 = 1;

/// Default periodic background topology refresh interval (30 seconds).
pub const DEFAULT_TOPOLOGY_REFRESH: Duration = Duration::from_secs(30);

/// Default number of pooled connections kept per cluster node.
pub const DEFAULT_CONNECTIONS_PER_NODE: usize = 4;

/// Minimum spacing between reactive topology refreshes triggered by `MOVED` or disconnect storms.
const REACTIVE_COALESCE: Duration = Duration::from_millis(50);

/// Extracts the 0-based volume index encoded in a valid [`SeriesId`] (`TSDB_SID_VOLUME`).
#[inline]
pub fn volume_of(id: SeriesId) -> u16 {
    ((id >> 32) as u32).wrapping_sub(1) as u16
}

/// Configuration for [`ClusterClient::connect`].
#[derive(Debug, Clone)]
pub struct ClusterOptions {
    /// Connection options (credentials, timeout, TLS/mTLS/SNI, reconnect backoff).
    pub connect: ConnectOptions,
    /// Periodic background topology refresh interval. `Duration::ZERO` disables periodic polling
    /// while keeping reactive refresh on `MOVED` / disconnect.
    pub topology_refresh: Duration,
    /// Maximum idle connections pooled per cluster node (at least 1).
    pub connections_per_node: usize,
    /// Insert zstd compression level (`0` disables compression).
    pub compression: i32,
    /// Time budget for retrying `MOVED` / `UNAVAILABLE` replies (`None` disables retries).
    pub retry: Option<Duration>,
}

impl Default for ClusterOptions {
    fn default() -> Self {
        ClusterOptions {
            connect: ConnectOptions::new().reconnect(ReconnectOptions::enabled()),
            topology_refresh: DEFAULT_TOPOLOGY_REFRESH,
            connections_per_node: DEFAULT_CONNECTIONS_PER_NODE,
            compression: DEFAULT_COMPRESSION,
            retry: Some(DEFAULT_RETRY_BUDGET),
        }
    }
}

impl ClusterOptions {
    /// Creates default cluster options (30 s topology refresh, 4 connections/node, auto-reconnect enabled).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the connection options (auth, TLS/mTLS/SNI, timeout, reconnect backoff).
    /// If `opts` leaves reconnect disabled, automatic reconnect is enabled with its backoff parameters.
    pub fn connect(mut self, opts: ConnectOptions) -> Self {
        self.connect = opts;
        self
    }

    /// Sets the periodic background topology refresh interval (`Duration::ZERO` for reactive-only).
    pub fn topology_refresh(mut self, interval: Duration) -> Self {
        self.topology_refresh = interval;
        self
    }

    /// Sets the maximum pooled connections per cluster node (at least 1).
    pub fn connections_per_node(mut self, n: usize) -> Self {
        self.connections_per_node = n.max(1);
        self
    }

    /// Sets the zstd compression level for inserts (`0` disables packing).
    pub fn compression(mut self, level: i32) -> Self {
        self.compression = level;
        self
    }

    /// Sets the retry budget for `MOVED` / `UNAVAILABLE` replies (`None` disables retries).
    pub fn retry(mut self, budget: Option<Duration>) -> Self {
        self.retry = budget;
        self
    }
}

#[derive(Debug, Clone)]
struct RouteTable {
    topology: Topology,
    volume_leaders: HashMap<u16, String>,
    volume_epochs: HashMap<u16, u32>,
    moved_vols: HashSet<u16>,
    path_leaders: HashMap<String, String>,
    alive_nodes: Vec<String>,
}

impl RouteTable {
    fn from_topology(topo: Topology, source_addr: &str, seeds: &[String]) -> RouteTable {
        let mut volume_leaders = HashMap::new();
        let mut volume_epochs = HashMap::new();
        let mut path_leaders = HashMap::new();
        for v in &topo.volumes {
            if v.role == ROLE_OWNER {
                let addr = if v.addr.is_empty() {
                    source_addr.to_string()
                } else {
                    ha::parse_node(&v.addr).unwrap_or_else(|| v.addr.clone())
                };
                volume_leaders.insert(v.vol, addr.clone());
                volume_epochs.insert(v.vol, v.epoch);
                if !v.path.is_empty() {
                    path_leaders.insert(v.path.clone(), addr);
                }
            }
        }
        let mut alive_nodes = Vec::new();
        for n in &topo.nodes {
            if n.alive {
                let addr = if n.addr.is_empty() {
                    source_addr.to_string()
                } else {
                    ha::parse_node(&n.addr).unwrap_or_else(|| n.addr.clone())
                };
                if !alive_nodes.contains(&addr) {
                    alive_nodes.push(addr);
                }
            }
        }
        if alive_nodes.is_empty() {
            alive_nodes.push(source_addr.to_string());
            for s in seeds {
                if !alive_nodes.contains(s) {
                    alive_nodes.push(s.clone());
                }
            }
        }
        RouteTable {
            topology: topo,
            volume_leaders,
            volume_epochs,
            moved_vols: HashSet::new(),
            path_leaders,
            alive_nodes,
        }
    }

    fn apply_moved(&mut self, info: &ErrorInfo) {
        for m in &info.moved {
            if !m.addr.is_empty()
                && let Some(addr) = ha::parse_node(&m.addr)
            {
                let cur_epoch = self.volume_epochs.get(&m.vol).copied().unwrap_or(0);
                if m.epoch >= cur_epoch {
                    self.volume_leaders.insert(m.vol, addr.clone());
                    self.volume_epochs.insert(m.vol, m.epoch);
                    self.moved_vols.insert(m.vol);
                    if !self.alive_nodes.contains(&addr) {
                        self.alive_nodes.push(addr.clone());
                    }
                    for v in &self.topology.volumes {
                        if v.vol == m.vol && !v.path.is_empty() {
                            self.path_leaders.insert(v.path.clone(), addr.clone());
                        }
                    }
                }
            }
        }
    }

    /// Merges a freshly polled `new_table`. Note that `Topology::generation` from `tsdbd` is an FNV-1a hash
    /// (not a monotonic counter), so it is used only for equality; per-volume freshness is decided by `epoch`
    /// (keeping a cached leader whenever its epoch is strictly higher, or equal on a same-generation `MOVED`).
    fn merge_polled(&mut self, mut new_table: RouteTable) -> bool {
        let same_gen = new_table.topology.generation == self.topology.generation;
        if same_gen && self.moved_vols.is_empty() {
            return false;
        }
        for (&vol, cached_addr) in &self.volume_leaders {
            let cur_ep = self.volume_epochs.get(&vol).copied().unwrap_or(0);
            let new_ep = new_table.volume_epochs.get(&vol).copied().unwrap_or(0);
            let keep_cached = cur_ep > new_ep
                || (same_gen && self.moved_vols.contains(&vol) && cur_ep == new_ep);
            if keep_cached {
                new_table.volume_leaders.insert(vol, cached_addr.clone());
                new_table.volume_epochs.insert(vol, cur_ep);
                if self.moved_vols.contains(&vol) {
                    new_table.moved_vols.insert(vol);
                }
                if !new_table.alive_nodes.contains(cached_addr) {
                    new_table.alive_nodes.push(cached_addr.clone());
                }
                for v in &new_table.topology.volumes {
                    if v.vol == vol && !v.path.is_empty() {
                        new_table.path_leaders.insert(v.path.clone(), cached_addr.clone());
                    }
                }
            }
        }
        *self = new_table;
        true
    }
}

struct NodePool {
    addr: String,
    idle: Mutex<Vec<Client>>,
    max_idle: usize,
    opts: ConnectOptions,
    compression: i32,
}

impl NodePool {
    fn new(addr: String, max_idle: usize, opts: ConnectOptions, compression: i32) -> Self {
        NodePool {
            addr,
            idle: Mutex::new(Vec::with_capacity(max_idle)),
            max_idle,
            opts,
            compression,
        }
    }

    fn checkout(&self) -> Result<Client> {
        {
            let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            while let Some(c) = idle.pop() {
                if !c.is_broken() {
                    return Ok(c);
                }
            }
        }
        self.dial()
    }

    fn dial(&self) -> Result<Client> {
        // Connections inside a per-node pool have client-level MOVED/UNAVAILABLE retry off so ClusterClient
        // handles routing updates and directs retries to the new leader's own pool.
        let mut c = Client::connect_addr(&self.addr, &self.opts)?;
        c.set_retry(None);
        if self.compression != DEFAULT_COMPRESSION {
            c.set_compression(self.compression)?;
        }
        Ok(c)
    }

    fn checkin(&self, c: Client) {
        if c.is_broken() || c.pending() > 0 {
            return;
        }
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        if idle.len() < self.max_idle {
            idle.push(c);
        }
    }
}

struct RefreshControl {
    stop: bool,
    requested: bool,
    last_refresh: Instant,
}

struct Shared {
    seeds: Vec<String>,
    opts: ClusterOptions,
    reconnect: ReconnectOptions,
    routes: RwLock<RouteTable>,
    pools: RwLock<HashMap<String, Arc<NodePool>>>,
    rr: AtomicUsize,
    refreshes: AtomicU64,
    ctrl: (Mutex<RefreshControl>, Condvar),
}

impl Shared {
    fn pool_for(&self, addr: &str) -> Arc<NodePool> {
        {
            let pools = self.pools.read().unwrap_or_else(|e| e.into_inner());
            if let Some(p) = pools.get(addr) {
                return Arc::clone(p);
            }
        }
        let mut pools = self.pools.write().unwrap_or_else(|e| e.into_inner());
        Arc::clone(pools.entry(addr.to_string()).or_insert_with(|| {
            Arc::new(NodePool::new(
                addr.to_string(),
                self.opts.connections_per_node,
                self.opts.connect.clone(),
                self.opts.compression,
            ))
        }))
    }

    fn pick_any_addr(&self) -> String {
        let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
        let list = if routes.alive_nodes.is_empty() { &self.seeds } else { &routes.alive_nodes };
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % list.len();
        list[idx].clone()
    }

    fn addr_for_volume(&self, vol: u16) -> String {
        let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
        if let Some(addr) = routes.volume_leaders.get(&vol) {
            return addr.clone();
        }
        let list = if routes.alive_nodes.is_empty() { &self.seeds } else { &routes.alive_nodes };
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % list.len();
        list[idx].clone()
    }

    fn addr_for_path(&self, path: Option<&str>) -> String {
        if let Some(p) = path
            && !p.is_empty()
        {
            let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
            if let Some(addr) = routes.path_leaders.get(p) {
                return addr.clone();
            }
        }
        self.pick_any_addr()
    }

    fn trigger_refresh(&self) {
        let (mu, cv) = &self.ctrl;
        let mut st = mu.lock().unwrap_or_else(|e| e.into_inner());
        if !st.stop {
            st.requested = true;
            cv.notify_one();
        }
    }

    fn is_stopped(&self) -> bool {
        let (mu, _) = &self.ctrl;
        mu.lock().unwrap_or_else(|e| e.into_inner()).stop
    }

    fn do_refresh(&self) -> Result<Topology> {
        if self.is_stopped() {
            return Err(Error::Io(io::Error::new(io::ErrorKind::NotConnected, "cluster client closed")));
        }
        let mut candidates = {
            let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
            routes.alive_nodes.clone()
        };
        for s in &self.seeds {
            if !candidates.contains(s) {
                candidates.push(s.clone());
            }
        }
        // Rotate starting point so topology polls spread across nodes.
        if !candidates.is_empty() {
            let rot = self.rr.fetch_add(1, Ordering::Relaxed) % candidates.len();
            candidates.rotate_left(rot);
        }
        let mut last_err = Error::Io(io::Error::new(io::ErrorKind::NotConnected, "no reachable cluster node"));
        for addr in &candidates {
            if self.is_stopped() {
                return Err(Error::Io(io::Error::new(io::ErrorKind::NotConnected, "cluster client closed")));
            }
            let pool = self.pool_for(addr);
            match pool.checkout() {
                Ok(mut c) => match c.topology() {
                    Ok(topo) => {
                        pool.checkin(c);
                        let new_table = RouteTable::from_topology(topo.clone(), addr, &self.seeds);
                        let active: Option<HashSet<String>> = {
                            let mut routes = self.routes.write().unwrap_or_else(|e| e.into_inner());
                            if routes.merge_polled(new_table) {
                                let mut keep: HashSet<String> = routes.alive_nodes.iter().cloned().collect();
                                keep.extend(routes.volume_leaders.values().cloned());
                                keep.extend(self.seeds.iter().cloned());
                                Some(keep)
                            } else {
                                None
                            }
                        };
                        if let Some(keep) = active {
                            let mut pools = self.pools.write().unwrap_or_else(|e| e.into_inner());
                            pools.retain(|k, _| keep.contains(k));
                        }
                        self.refreshes.fetch_add(1, Ordering::Relaxed);
                        return Ok(topo);
                    }
                    Err(e @ Error::Auth(_)) => return Err(e),
                    Err(e) => last_err = e,
                },
                Err(e @ Error::Auth(_)) => return Err(e),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }
}

/// Thread-safe, cluster-aware smart-routing client with background topology refresh and automatic reconnect.
///
/// ```no_run
/// use tsdb_client::{ClusterClient, ClusterOptions, QueryOpts};
///
/// let cluster = ClusterClient::connect("192.0.2.1:7070,192.0.2.2:7070", ClusterOptions::new())?;
/// let id = cluster.series("pump7.flow")?;
/// cluster.insert_series(id, &[1_700_000_000_000], &[4.2])?;
/// let pts = cluster.query_points(id, .., QueryOpts::asc())?;
/// # let _ = pts;
/// # Ok::<(), tsdb_client::Error>(())
/// ```
pub struct ClusterClient {
    shared: Arc<Shared>,
    refresher: Option<JoinHandle<()>>,
}

impl Drop for ClusterClient {
    fn drop(&mut self) {
        self.stop_refresher();
    }
}

impl ClusterClient {
    /// Connects to the cluster described by comma-separated `nodes` (`"host:port,host:port,..."`),
    /// fetches the initial `TOPOLOGY`, and starts the background topology refresher thread.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty/invalid node list or invalid options; [`Error::Auth`] on
    /// authentication failure; [`Error::Io`] if no seed node is reachable.
    pub fn connect(nodes: &str, opts: ClusterOptions) -> Result<ClusterClient> {
        let mut seeds = Vec::new();
        for n in nodes.split(',').map(str::trim).filter(|n| !n.is_empty()) {
            seeds.push(
                ha::parse_node(n).ok_or_else(|| Error::InvalidArgument(format!("{n:?} is not a host:port")))?,
            );
        }
        if seeds.is_empty() {
            return Err(Error::InvalidArgument("no nodes".into()));
        }
        if opts.compression != 0 && !zstd::compression_level_range().contains(&opts.compression) {
            return Err(Error::InvalidArgument(format!(
                "compression level {} is outside {:?}",
                opts.compression,
                zstd::compression_level_range()
            )));
        }
        // Preserve caller's reconnect policy for ClusterClient::exec before disabling single-connection
        // reconnect inside the per-node pools (ClusterClient drives reconnect & routing directly).
        let cluster_reconnect = if opts.connect.reconnect.is_enabled() {
            opts.connect.reconnect.clone()
        } else {
            ReconnectOptions::enabled()
        };
        let mut conn_opts = opts.connect.clone();
        conn_opts = conn_opts.reconnect(opts.connect.reconnect_options().clone().set_enabled(false));
        let mut first_client = None;
        let mut first_addr = String::new();
        let mut last_err = Error::InvalidArgument("no nodes".into());
        for addr in &seeds {
            match Client::connect_addr(addr, &conn_opts) {
                Ok(mut c) => {
                    c.set_retry(None);
                    if opts.compression != DEFAULT_COMPRESSION {
                        c.set_compression(opts.compression)?;
                    }
                    first_addr = addr.clone();
                    first_client = Some(c);
                    break;
                }
                Err(e @ Error::Auth(_)) => return Err(e),
                Err(e) => last_err = e,
            }
        }
        let mut c = first_client.ok_or(last_err)?;
        let topo = match c.topology() {
            Ok(t) => t,
            Err(Error::Server(Status::Invalid)) => Topology { generation: 0, nodes: Vec::new(), volumes: Vec::new() },
            Err(e) => return Err(e),
        };
        let table = RouteTable::from_topology(topo, &first_addr, &seeds);
        let mut stored_opts = opts;
        stored_opts.connect = conn_opts;
        let shared = Arc::new(Shared {
            seeds,
            opts: stored_opts,
            reconnect: cluster_reconnect,
            routes: RwLock::new(table),
            pools: RwLock::new(HashMap::new()),
            rr: AtomicUsize::new(0),
            refreshes: AtomicU64::new(1),
            ctrl: (
                Mutex::new(RefreshControl {
                    stop: false,
                    requested: false,
                    last_refresh: Instant::now(),
                }),
                Condvar::new(),
            ),
        });
        shared.pool_for(&first_addr).checkin(c);

        let bg = Arc::clone(&shared);
        let refresher = thread::Builder::new()
            .name("tsdb-topo-refresh".into())
            .spawn(move || refresh_loop(bg))
            .map_err(Error::Io)?;

        Ok(ClusterClient { shared, refresher: Some(refresher) })
    }

    fn stop_refresher(&mut self) {
        {
            let (mu, cv) = &self.shared.ctrl;
            let mut st = mu.lock().unwrap_or_else(|e| e.into_inner());
            st.stop = true;
            cv.notify_all();
        }
        // Detach rather than blocking Drop/close() indefinitely if the refresher is mid-dial to a dead node
        // (avoids stalling Python GC with the GIL held); the thread owns Arc<Shared> and exits on return.
        let _ = self.refresher.take();
    }

    /// Stops the background topology refresh thread and closes all pooled connections.
    pub fn close(mut self) {
        self.stop_refresher();
        let mut pools = self.shared.pools.write().unwrap_or_else(|e| e.into_inner());
        pools.clear();
    }

    /// Returns a snapshot of the currently cached cluster [`Topology`].
    pub fn topology(&self) -> Topology {
        self.shared.routes.read().unwrap_or_else(|e| e.into_inner()).topology.clone()
    }

    /// Returns the generation of the currently cached [`Topology`].
    pub fn topology_generation(&self) -> u64 {
        self.shared.routes.read().unwrap_or_else(|e| e.into_inner()).topology.generation
    }

    /// Number of successful topology fetches completed since connect (including initial and background refreshes).
    pub fn refresh_count(&self) -> u64 {
        self.shared.refreshes.load(Ordering::Relaxed)
    }

    /// Forces an immediate topology refresh from the cluster and updates the routing table.
    pub fn refresh_topology(&self) -> Result<Topology> {
        self.shared.do_refresh()
    }

    /// Returns the cached leader node address for `volume`, if known.
    pub fn route_for_volume(&self, volume: u16) -> Option<String> {
        self.shared.routes.read().unwrap_or_else(|e| e.into_inner()).volume_leaders.get(&volume).cloned()
    }

    /// Returns the cached leader node address for `series`, if its volume's leader is known.
    pub fn route_for_series(&self, series: SeriesId) -> Option<String> {
        self.route_for_volume(volume_of(series))
    }

    /// Routes an operation targeting `addr_fn()` across per-node pools, handling `MOVED`, `UNAVAILABLE`,
    /// and transport disconnect with automatic reconnect and reactive topology refresh.
    ///
    /// When `idempotent` is `false` (writes), a transport I/O error on a checked-out connection is NOT
    /// retried (the write may already have been sent or applied on the server), whereas a connection failure
    /// while dialing before sending *is* retried cleanly.
    fn exec<T>(
        &self,
        mut pick_addr: impl FnMut() -> String,
        idempotent: bool,
        mut op: impl FnMut(&mut Client) -> Result<T>,
    ) -> Result<T> {
        let budget = self.shared.opts.retry;
        let mut deadline: Option<Instant> = None;
        let mut moved_tries = 0u32;
        let mut io_attempt = 0usize;
        let reconnect_policy = &self.shared.reconnect;
        let max_io_attempts = reconnect_policy.attempts();

        let mut target = pick_addr();
        loop {
            let pool = self.shared.pool_for(&target);
            let mut client = match pool.checkout() {
                Ok(c) => c,
                Err(e @ Error::Auth(_)) => return Err(e),
                Err(Error::Io(e)) => {
                    self.shared.trigger_refresh();
                    if io_attempt >= max_io_attempts {
                        return Err(Error::Io(e));
                    }
                    thread::sleep(reconnect_policy.delay_for(io_attempt));
                    io_attempt += 1;
                    let _ = self.shared.do_refresh();
                    let next = pick_addr();
                    target = if next == target { self.shared.pick_any_addr() } else { next };
                    continue;
                }
                Err(e) => return Err(e),
            };

            let res = op(&mut client);
            match res {
                Ok(v) => {
                    pool.checkin(client);
                    return Ok(v);
                }
                Err(Error::Server(Status::Moved)) => {
                    let info = client.last_error().clone();
                    pool.checkin(client);
                    // Apply immediate route update from MOVED and wake background refresher.
                    {
                        let mut routes = self.shared.routes.write().unwrap_or_else(|e| e.into_inner());
                        routes.apply_moved(&info);
                    }
                    self.shared.trigger_refresh();
                    let Some(b) = budget else {
                        return Err(Error::Server(Status::Moved));
                    };
                    let now = Instant::now();
                    let dl = *deadline.get_or_insert(now + b);
                    let mut delay = if info.moved.first().is_some_and(|m| m.flags & MOVED_HANDOFF != 0) {
                        200u64
                    } else {
                        0u64
                    };
                    if moved_tries > 0 {
                        delay = delay.max((50 * u64::from(moved_tries)).min(1000));
                    }
                    if now + Duration::from_millis(delay) > dl {
                        return Err(Error::Server(Status::Moved));
                    }
                    if delay > 0 {
                        thread::sleep(Duration::from_millis(delay));
                    }
                    moved_tries += 1;
                    if let Some(m) = info.moved.iter().find(|m| !m.addr.is_empty())
                        && let Some(a) = ha::parse_node(&m.addr)
                    {
                        target = a;
                    } else {
                        target = self.shared.pick_any_addr();
                    }
                }
                Err(Error::Server(Status::Unavailable)) => {
                    let info = client.last_error().clone();
                    pool.checkin(client);
                    if info.lost() {
                        return Err(Error::Server(Status::Unavailable));
                    }
                    self.shared.trigger_refresh();
                    let Some(b) = budget else {
                        return Err(Error::Server(Status::Unavailable));
                    };
                    let now = Instant::now();
                    let dl = *deadline.get_or_insert(now + b);
                    let delay = if !info.has_body || info.unavailable.is_empty() {
                        1000u64
                    } else {
                        u64::from(info.retry_after_ms().clamp(1, 60_000))
                    };
                    if now + Duration::from_millis(delay) > dl {
                        return Err(Error::Server(Status::Unavailable));
                    }
                    thread::sleep(Duration::from_millis(delay));
                    target = pick_addr();
                }
                Err(Error::Io(e)) => {
                    // Drop the broken connection; do not return it to the pool.
                    drop(client);
                    self.shared.trigger_refresh();
                    if !idempotent || io_attempt >= max_io_attempts {
                        return Err(Error::Io(e));
                    }
                    thread::sleep(reconnect_policy.delay_for(io_attempt));
                    io_attempt += 1;
                    let _ = self.shared.do_refresh();
                    target = pick_addr();
                }
                Err(e) => {
                    if !client.is_broken() {
                        pool.checkin(client);
                    }
                    return Err(e);
                }
            }
        }
    }

    // ------------------------------------------------------------ Series & metadata

    /// Returns the id of series `name`, creating it if needed.
    pub fn series(&self, name: &str) -> Result<SeriesId> {
        self.exec(|| self.shared.pick_any_addr(), false, |c| c.series(name))
    }

    /// Looks up an existing series by name.
    pub fn series_lookup(&self, name: &str) -> Result<SeriesId> {
        self.exec(|| self.shared.pick_any_addr(), true, |c| c.series_lookup(name))
    }

    /// Creates or looks up a float32 series in volume `path`, routing directly to that volume's leader.
    pub fn series_at(&self, name: &str, path: &str) -> Result<SeriesId> {
        self.exec(|| self.shared.addr_for_path(Some(path)), false, |c| c.series_at(name, path))
    }

    /// Creates or looks up a typed series in optional volume `path`, routing directly to that volume's leader.
    pub fn series_create(&self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, 0)
    }

    /// Creates or looks up a typed series with series `flags` (e.g. [`crate::SERIES_UNIQUE_TS`]) in optional
    /// volume `path`, routing directly to that volume's leader.
    pub fn series_create_ex(&self, name: &str, ty: ValueType, path: Option<&str>, flags: u32) -> Result<SeriesId> {
        self.exec(|| self.shared.addr_for_path(path), false, |c| c.series_create_ex(name, ty, path, flags))
    }

    /// Creates or looks up a typed series with [`crate::SERIES_UNIQUE_TS`] (last-write-wins).
    pub fn series_create_unique(&self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, crate::SERIES_UNIQUE_TS)
    }

    /// Creates a series with opt-in lossy compression (`SERIES_CREATE_LOSSY`, protocol 17), routed to `path`'s leader.
    pub fn create_lossy_series(
        &self,
        name: &str,
        ty: ValueType,
        path: Option<&str>,
        flags: u32,
        lossy: &LossyConfig,
    ) -> Result<SeriesId> {
        self.exec(
            || self.shared.addr_for_path(path),
            false,
            |c| c.create_lossy_series(name, ty, path, flags, lossy),
        )
    }

    /// Creates a series atomically with a full timestamp-ordered lossy history, routed to `path`'s leader.
    pub fn create_lossy_series_history(
        &self,
        name: &str,
        ty: ValueType,
        path: Option<&str>,
        flags: u32,
        hist: &[LossyConfig],
    ) -> Result<SeriesId> {
        self.exec(
            || self.shared.addr_for_path(path),
            false,
            |c| c.create_lossy_series_history(name, ty, path, flags, hist),
        )
    }

    /// Changes an existing float series' lossy setting, routed directly to its volume leader.
    pub fn set_lossy(&self, series: SeriesId, lossy: &LossyConfig) -> Result<i64> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.set_lossy(series, lossy))
    }

    /// Creates a float32/float64 series declaring a client-side deadband or swinging-door filter,
    /// routed to `path`'s leader (protocol 17).
    pub fn create_series_filtered(
        &self,
        name: &str,
        value_type: ValueType,
        path: Option<&str>,
        flags: u32,
        filter: &FilterConfig,
    ) -> Result<SeriesId> {
        self.create_lossy_series(name, value_type, path, flags, &filter.to_lossy_config())
    }

    /// Declares a client-side deadband or swinging-door filter on an existing float series,
    /// routed to its volume leader (protocol 17). Returns the durable effective `from_ts`.
    pub fn declare_filter(&self, series: SeriesId, filter: &FilterConfig) -> Result<i64> {
        self.exec(|| self.shared.addr_for_volume(volume_of(series)), false, |c| c.declare_filter(series, filter))
    }

    /// Filters a float32/float64 column through `filter` (optionally flushing the pending swinging-door
    /// sample at the end) and inserts the kept rows into `series`. Returns the number of kept rows sent.
    ///
    /// Filter state is only committed if the insert succeeds, so failed inserts can be retried cleanly
    /// without losing pending or anchor samples.
    pub fn insert_series_filtered<'a>(
        &self,
        series: SeriesId,
        filter: &mut SeriesFilter,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        flush: bool,
    ) -> Result<usize> {
        let mut staged = filter.clone();
        let (out_ts, out_col) = staged.filter_column(ts, values.into(), flush)?;
        if !out_ts.is_empty() {
            self.insert_series_values(series, &out_ts, &out_col)?;
        }
        *filter = staged;
        Ok(out_ts.len())
    }

    /// Changes the lossy setting of `series` across one or more cluster volumes (W14).
    /// Rejects duplicate IDs across the full list before sending; groups by volume while preserving caller
    /// indices; executes **one frame of one volume per `exec`** so retries never replay an already-applied
    /// frame; returns `Status::Partial` if a later frame fails cleanly after any earlier frame succeeded.
    pub fn set_lossy_multi(&self, series: &[SeriesId], lossy: &LossyConfig) -> Result<Vec<i64>> {
        if series.is_empty() {
            return Ok(Vec::new());
        }
        if series.len() > 1 {
            let mut sorted = series.to_vec();
            sorted.sort_unstable();
            if sorted.windows(2).any(|w| w[0] == w[1]) {
                return Err(Error::Server(Status::Invalid));
            }
        }
        let mut by_vol: std::collections::BTreeMap<u16, (Vec<SeriesId>, Vec<usize>)> =
            std::collections::BTreeMap::new();
        for (idx, &id) in series.iter().enumerate() {
            let entry = by_vol.entry(volume_of(id)).or_default();
            entry.0.push(id);
            entry.1.push(idx);
        }
        let mut out = vec![0i64; series.len()];
        let mut any_applied = false;
        for (vol, (ids, idxs)) in by_vol {
            for (chunk_ids, chunk_idxs) in ids.chunks(LOSSY_MULTI_MAX).zip(idxs.chunks(LOSSY_MULTI_MAX)) {
                match self.exec(|| self.shared.addr_for_volume(vol), false, |c| {
                    c.set_lossy_multi_frame(chunk_ids, lossy)
                }) {
                    Ok(effs) => {
                        for (&orig_idx, eff) in chunk_idxs.iter().zip(effs) {
                            out[orig_idx] = eff;
                        }
                        any_applied = true;
                    }
                    Err(e) => {
                        if any_applied && !matches!(e, Error::Io(_) | Error::Protocol(_)) {
                            return Err(Error::Server(Status::Partial));
                        }
                        return Err(e);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Reads a series' active lossy setting, routed directly to its volume leader.
    pub fn series_lossy(&self, series: SeriesId) -> Result<LossyConfig> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_lossy(series))
    }

    /// Reads a series' full lossy setting history, routed directly to its volume leader.
    pub fn series_lossy_history(&self, series: SeriesId) -> Result<Vec<LossyConfig>> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_lossy_history(series))
    }

    /// Reads the conservative error bound for `series` over `range`, routed directly to its volume leader.
    pub fn series_lossy_bound(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<LossyBound> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_lossy_bound(series, start..end))
    }

    /// Adds a rule-based lossy default on `volume` (or `LOSSY_RULE_ALL_VOLUMES`).
    pub fn lossy_rule_add(
        &self,
        volume: u32,
        selector: &LossySelector,
        cfg: &LossyConfig,
        flags: u32,
    ) -> Result<u64> {
        if volume < LOSSY_RULE_ALL_VOLUMES {
            self.exec(
                || self.shared.addr_for_volume(volume as u16),
                false,
                |c| c.lossy_rule_add(volume, selector, cfg, flags),
            )
        } else {
            self.exec(|| self.shared.pick_any_addr(), false, |c| c.lossy_rule_add(volume, selector, cfg, flags))
        }
    }

    /// Drops an active lossy rule by id on `volume`.
    pub fn lossy_rule_drop(&self, volume: u32, rule_id: u64) -> Result<()> {
        self.exec(|| self.shared.addr_for_volume(volume as u16), false, |c| c.lossy_rule_drop(volume, rule_id))
    }

    /// Lists active lossy rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`).
    pub fn lossy_rule_list(&self, volume: u32) -> Result<Vec<LossyRule>> {
        if volume < LOSSY_RULE_ALL_VOLUMES {
            self.exec(|| self.shared.addr_for_volume(volume as u16), true, |c| c.lossy_rule_list(volume))
        } else {
            self.exec(|| self.shared.pick_any_addr(), true, |c| c.lossy_rule_list(volume))
        }
    }

    /// Sets or disables the age-based summary policy of `series`, routed to its volume leader (protocol 17).
    pub fn series_set_summary(&self, series: SeriesId, policy: &SummaryPolicy) -> Result<()> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.series_set_summary(series, policy))
    }

    /// Returns the active age-based summary policy of `series`, routed to its volume leader (protocol 17).
    pub fn series_summary(&self, series: SeriesId) -> Result<SummaryPolicy> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_summary(series))
    }

    /// Adds a rule-based age summary policy on `volume` (or `LOSSY_RULE_ALL_VOLUMES`).
    pub fn summary_rule_add(
        &self,
        volume: u32,
        selector: &LossySelector,
        policy: &SummaryPolicy,
        flags: u32,
    ) -> Result<u64> {
        if volume < LOSSY_RULE_ALL_VOLUMES {
            self.exec(
                || self.shared.addr_for_volume(volume as u16),
                false,
                |c| c.summary_rule_add(volume, selector, policy, flags),
            )
        } else {
            self.exec(|| self.shared.pick_any_addr(), false, |c| c.summary_rule_add(volume, selector, policy, flags))
        }
    }

    /// Drops an active summary rule by id on `volume`.
    pub fn summary_rule_drop(&self, volume: u32, rule_id: u64) -> Result<()> {
        self.exec(|| self.shared.addr_for_volume(volume as u16), false, |c| c.summary_rule_drop(volume, rule_id))
    }

    /// Lists active summary rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`).
    pub fn summary_rule_list(&self, volume: u32) -> Result<Vec<SummaryRule>> {
        if volume < LOSSY_RULE_ALL_VOLUMES {
            self.exec(|| self.shared.addr_for_volume(volume as u16), true, |c| c.summary_rule_list(volume))
        } else {
            self.exec(|| self.shared.pick_any_addr(), true, |c| c.summary_rule_list(volume))
        }
    }

    /// Inserts typed values into one series with explicit write flags (`0` or [`crate::WRITE_EXACT`]).
    pub fn insert_series_values_ex<'a>(
        &self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let col = values.into();
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| {
            c.insert_series_values_ex(series, ts, col, write_flags)
        })
    }

    /// Replaces `[start, end)` in `series` with explicit write flags (`0` or [`crate::WRITE_EXACT`]).
    pub fn replace_range_ex<'a>(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let (start, end) = crate::client::bounds(&range);
        let col = values.into();
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| {
            c.replace_range_ex(series, start..end, ts, col, write_flags)
        })
    }

    /// Returns the name of `id`, routed directly to `id`'s volume leader.
    pub fn series_name(&self, id: SeriesId) -> Result<String> {
        let vol = volume_of(id);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_name(id))
    }

    /// Returns the [`ValueType`] of `id`, routed directly to `id`'s volume leader.
    pub fn series_type(&self, id: SeriesId) -> Result<ValueType> {
        let vol = volume_of(id);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_type(id))
    }

    /// Returns the immutable series flags (`TSDB_SERIES_*`) of `id`, routed directly to `id`'s volume leader.
    pub fn series_flags(&self, id: SeriesId) -> Result<u32> {
        let vol = volume_of(id);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.series_flags(id))
    }

    /// Lists series matching `prefix` on a cluster node (see [`Client::series_list`]).
    pub fn series_list(&self, prefix: &str, limit: u32, cursor: u64) -> Result<crate::SeriesListPage> {
        self.exec(|| self.shared.pick_any_addr(), true, |c| c.series_list(prefix, limit, cursor))
    }

    /// Creates or opens a fast persistent counter series ([`ValueType::Counter`]).
    pub fn counter_create(&self, name: &str, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ValueType::Counter, path, 0)
    }

    /// Adds `delta` to counter `series` at timestamp `ts`, routed directly to `series`'s volume leader.
    pub fn counter_add(&self, series: SeriesId, ts: i64, delta: i64) -> Result<()> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.counter_add(series, ts, delta))
    }

    /// Increments counter `series` by `+1` at timestamp `ts`, routed directly to its volume leader.
    pub fn counter_increment(&self, series: SeriesId, ts: i64) -> Result<()> {
        self.counter_add(series, ts, 1)
    }

    /// Adds a batch of `deltas` to counter `series` at timestamps `ts`, routed directly to its volume leader.
    pub fn counter_add_batch(&self, series: SeriesId, ts: &[i64], deltas: &[i64]) -> Result<()> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.counter_add_batch(series, ts, deltas))
    }

    /// Returns the clamped `i64` range total of counter `series`, routed directly to its volume leader.
    pub fn counter_total(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<i64> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.counter_total(series, start..end))
    }

    /// Returns or creates a state code in `series`'s volume, routed directly to its leader.
    pub fn state(&self, series: SeriesId, name: &str) -> Result<u32> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.state(series, name))
    }

    /// Looks up an existing state code in `series`'s volume.
    pub fn state_lookup(&self, series: SeriesId, name: &str) -> Result<u32> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.state_lookup(series, name))
    }

    /// Looks up the name of state `code` in `series`'s volume.
    pub fn state_name(&self, series: SeriesId, code: u32) -> Result<String> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.state_name(series, code))
    }

    // ------------------------------------------------------------ Inserts (direct volume routing)

    /// Inserts float32 rows into `series`, routed directly to `series`'s volume leader.
    pub fn insert_series(&self, series: SeriesId, ts: &[i64], values: &[Value]) -> Result<()> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_series(series, ts, values))
    }

    /// Inserts float32 rows across one or more series. If all rows belong to one volume (fast path),
    /// sends them directly to that volume's leader without copying; if rows span multiple volumes,
    /// partitions them by volume and dispatches each group to its owning leader.
    ///
    /// Note: multi-volume inserts are not atomic across volumes; an error on one volume may leave
    /// rows for other volumes already written.
    pub fn insert(&self, series: &[SeriesId], ts: &[i64], values: &[Value]) -> Result<()> {
        if series.len() != ts.len() || series.len() != values.len() {
            return Err(Error::InvalidArgument("column lengths differ".into()));
        }
        if series.is_empty() {
            return Ok(());
        }
        let first_vol = volume_of(series[0]);
        if series.iter().all(|&id| volume_of(id) == first_vol) {
            return self.exec(|| self.shared.addr_for_volume(first_vol), false, |c| c.insert(series, ts, values));
        }
        let mut by_vol: HashMap<u16, (Vec<SeriesId>, Vec<i64>, Vec<Value>)> = HashMap::new();
        for ((&s, &t), &v) in series.iter().zip(ts).zip(values) {
            let e = by_vol.entry(volume_of(s)).or_default();
            e.0.push(s);
            e.1.push(t);
            e.2.push(v);
        }
        for (vol, (s, t, v)) in by_vol {
            self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert(&s, &t, &v))?;
        }
        Ok(())
    }

    /// Inserts typed values (with optional nulls) into `series`, routed directly to its volume leader.
    pub fn insert_series_values<'a>(
        &self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let col = values.into();
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_series_values(series, ts, col))
    }

    /// Inserts typed values across one or more series, auto-routing single-volume batches zero-copy and
    /// splitting multi-volume batches per volume leader.
    ///
    /// Note: multi-volume inserts are not atomic across volumes; an error on one volume may leave
    /// rows for other volumes already written.
    pub fn insert_values<'a>(
        &self,
        series: &[SeriesId],
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let col = values.into();
        if series.len() != ts.len() || series.len() != col.len() {
            return Err(Error::InvalidArgument("column lengths differ".into()));
        }
        if series.is_empty() {
            return Ok(());
        }
        let first_vol = volume_of(series[0]);
        if series.iter().all(|&id| volume_of(id) == first_vol) {
            return self.exec(|| self.shared.addr_for_volume(first_vol), false, |c| c.insert_values(series, ts, col));
        }
        let mut idx_by_vol: HashMap<u16, Vec<usize>> = HashMap::new();
        for (i, &s) in series.iter().enumerate() {
            idx_by_vol.entry(volume_of(s)).or_default().push(i);
        }
        for (vol, idxs) in idx_by_vol {
            let sub_s: Vec<SeriesId> = idxs.iter().map(|&i| series[i]).collect();
            let sub_t: Vec<i64> = idxs.iter().map(|&i| ts[i]).collect();
            let sub_valid: Option<Bitmap> = col.valid.map(|bm| idxs.iter().map(|&i| bm.get(i)).collect());
            match col.values {
                ValuesRef::Float32(v) => {
                    let sub_v: Vec<f32> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::Float32(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
                ValuesRef::Float64(v) => {
                    let sub_v: Vec<f64> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::Float64(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
                ValuesRef::Int64(v) => {
                    let sub_v: Vec<i64> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::Int64(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
                ValuesRef::Bool(v) => {
                    let sub_v: Vec<bool> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::Bool(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
                ValuesRef::State(v) => {
                    let sub_v: Vec<u32> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::State(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
                ValuesRef::Counter(v) => {
                    let sub_v: Vec<i64> = idxs.iter().map(|&i| v[i]).collect();
                    let sub_col = ColumnRef { values: ValuesRef::Counter(&sub_v), valid: sub_valid.as_ref() };
                    self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.insert_values(&sub_s, &sub_t, sub_col))?;
                }
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------ Queries (direct volume routing)

    /// Queries float32 points directly from `series`'s volume leader.
    pub fn query_points(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Points> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_points(series, start..end, opts))
    }

    /// Queries typed rows directly from `series`'s volume leader.
    pub fn query_rows(&self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Rows> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_rows(series, start..end, opts))
    }

    /// Queries aggregated buckets directly from `series`'s volume leader.
    pub fn query_agg(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_agg(series, start..end, interval_ms))
    }

    /// Queries calendar-grouped buckets directly from `series`'s volume leader.
    pub fn query_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_group(series, start..end, group, opts))
    }

    /// Queries explicit-bounds buckets directly from `series`'s volume leader.
    pub fn query_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds_ms: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_bounds(series, start..end, bounds_ms, opts)
        })
    }

    /// Queries time-weighted averages directly from `series`'s volume leader.
    pub fn query_twa(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_twa(series, start..end, interval_ms, opts))
    }

    /// Queries calendar-grouped time-weighted averages directly from `series`'s volume leader.
    pub fn query_twa_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_twa_group(series, start..end, group, opts))
    }

    /// Queries explicit-bounds time-weighted averages directly from `series`'s volume leader.
    pub fn query_twa_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds_ms: &[i64],
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_twa_bounds(series, start..end, bounds_ms, opts)
        })
    }

    /// Queries aggregated buckets with explicit options directly from `series`'s volume leader.
    pub fn query_agg_ex(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_agg_ex(series, start..end, interval_ms, opts)
        })
    }

    /// Queries fixed-interval spread buckets directly from `series`'s volume leader.
    pub fn query_spread(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::SpreadBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_spread(series, start..end, interval_ms, opts)
        })
    }

    /// Queries calendar-grouped spread buckets directly from `series`'s volume leader.
    pub fn query_spread_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::SpreadBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_spread_group(series, start..end, group, opts)
        })
    }

    /// Queries explicit-bounds spread buckets directly from `series`'s volume leader.
    pub fn query_spread_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds_ms: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::SpreadBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| {
            c.query_spread_bounds(series, start..end, bounds_ms, opts)
        })
    }

    /// Queries fixed-interval buckets with their first and last values directly from `series`'s volume leader.
    pub fn query_first_last(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::FirstLastBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(
            || self.shared.addr_for_volume(vol),
            true,
            |c| c.query_first_last(series, start..end, interval_ms, opts),
        )
    }

    /// Queries calendar-grouped buckets with their first and last values directly from `series`'s volume leader.
    pub fn query_first_last_group(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::FirstLastBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(
            || self.shared.addr_for_volume(vol),
            true,
            |c| c.query_first_last_group(series, start..end, group, opts),
        )
    }

    /// Queries explicit-bounds buckets with their first and last values directly from `series`'s volume leader.
    pub fn query_first_last_bounds(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<crate::types::FirstLastBucket>> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(
            || self.shared.addr_for_volume(vol),
            true,
            |c| c.query_first_last_bounds(series, start..end, bounds, opts),
        )
    }

    /// Queries values on a regular grid directly from `series`'s volume leader.
    pub fn query_resample(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        step_ms: i64,
        opts: crate::types::ResampleOpts,
    ) -> Result<Rows> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_resample(series, start..end, step_ms, opts))
    }

    /// Starts a fluent time-weighted average (TWA) query routed to `series`'s volume leader.
    pub fn time_weighted_average(&self, series: SeriesId) -> crate::fluent::TimeWeightedAverageQuery<'_> {
        crate::fluent::TimeWeightedAverageQuery::for_cluster(self, series)
    }

    /// Starts a fluent aggregate (count/sum/min/max/average) query routed to `series`'s volume leader.
    pub fn aggregate(&self, series: SeriesId) -> crate::fluent::AggregateQuery<'_> {
        crate::fluent::AggregateQuery::for_cluster(self, series)
    }

    /// Starts a fluent spread (variance/std-dev/range) query routed to `series`'s volume leader.
    pub fn spread(&self, series: SeriesId) -> crate::fluent::SpreadQuery<'_> {
        crate::fluent::SpreadQuery::for_cluster(self, series)
    }

    /// Starts a fluent LTTB downsampling query routed to `series`'s volume leader.
    pub fn downsample(&self, series: SeriesId) -> crate::fluent::DownsampleQuery<'_> {
        crate::fluent::DownsampleQuery::for_cluster(self, series)
    }

    /// Starts a fluent raw points query routed to `series`'s volume leader.
    pub fn points(&self, series: SeriesId) -> crate::fluent::PointsQuery<'_> {
        crate::fluent::PointsQuery::for_cluster(self, series)
    }

    /// Queries LTTB-downsampled rows directly from `series`'s volume leader.
    pub fn query_lttb(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        threshold: u64,
        opts: QueryOpts,
    ) -> Result<Rows> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.query_lttb(series, start..end, threshold, opts))
    }

    /// Queries the latest value of one series directly from its volume leader.
    pub fn query_latest(&self, series: SeriesId, opts: &LatestOpts) -> Result<Latest> {
        let vol = volume_of(series);
        let mut v = self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.latest(&[series], opts))?;
        Ok(v.pop().expect("one latest result"))
    }

    /// Queries the latest values of many series, grouping by volume leader and reassembling in input order.
    pub fn query_latest_many(&self, series: &[SeriesId], opts: &LatestOpts) -> Result<Vec<Latest>> {
        if series.is_empty() {
            return Ok(Vec::new());
        }
        let first_vol = volume_of(series[0]);
        if series.iter().all(|&id| volume_of(id) == first_vol) {
            return self.exec(|| self.shared.addr_for_volume(first_vol), true, |c| c.latest(series, opts));
        }
        let mut by_vol: HashMap<u16, Vec<(usize, SeriesId)>> = HashMap::new();
        for (i, &id) in series.iter().enumerate() {
            by_vol.entry(volume_of(id)).or_default().push((i, id));
        }
        let mut out: Vec<Option<Latest>> = vec![None; series.len()];
        for (vol, items) in by_vol {
            let ids: Vec<SeriesId> = items.iter().map(|&(_, id)| id).collect();
            let res = self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.latest(&ids, opts))?;
            for ((idx, _), val) in items.into_iter().zip(res) {
                out[idx] = Some(val);
            }
        }
        Ok(out.into_iter().map(|x| x.expect("every slot filled")).collect())
    }

    // ------------------------------------------------------------ Retention & deletes

    /// Deletes `[start, end)` from `series`, routed directly to its volume leader.
    pub fn delete_range(&self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<()> {
        let (start, end) = crate::client::bounds(&range);
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.delete_range(series, start..end))
    }

    /// Replaces `[start, end)` in `series` with new rows, routed directly to its volume leader.
    pub fn replace_range<'a>(
        &self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let (start, end) = crate::client::bounds(&range);
        let col = values.into();
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.replace_range(series, start..end, ts, col))
    }

    /// Sets per-series retention on `series`, routed directly to its volume leader.
    pub fn set_retention(&self, series: SeriesId, limit_ms: i64) -> Result<()> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.set_retention(series, limit_ms))
    }

    /// Sets persistent default retention for all existing and future series across the cluster.
    pub fn set_retention_all(&self, limit_ms: i64) -> Result<()> {
        self.exec(|| self.shared.pick_any_addr(), false, |c| c.set_retention_all(limit_ms))
    }

    /// Sets retention on a list of specified series, grouped by volume and routed to each volume's leader.
    pub fn set_retention_multi(&self, series: &[SeriesId], limit_ms: i64) -> Result<()> {
        if limit_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        if series.is_empty() {
            return Ok(());
        }
        let first_vol = volume_of(series[0]);
        if series.iter().all(|&id| volume_of(id) == first_vol) {
            return self.exec(
                || self.shared.addr_for_volume(first_vol),
                false,
                |c| c.set_retention_multi(series, limit_ms),
            );
        }
        let mut by_vol: std::collections::BTreeMap<u16, Vec<SeriesId>> = std::collections::BTreeMap::new();
        for &id in series {
            by_vol.entry(volume_of(id)).or_default().push(id);
        }
        for (vol, ids) in by_vol {
            self.exec(|| self.shared.addr_for_volume(vol), false, |c| c.set_retention_multi(&ids, limit_ms))?;
        }
        Ok(())
    }

    /// Reads per-series retention on `series`, routed directly to its volume leader.
    pub fn retention(&self, series: SeriesId) -> Result<i64> {
        let vol = volume_of(series);
        self.exec(|| self.shared.addr_for_volume(vol), true, |c| c.retention(series))
    }

    /// Sets per-series retention using a [`Duration`] (`Duration::ZERO` disables retention).
    pub fn set_retention_duration(&self, series: SeriesId, retention: Duration) -> Result<()> {
        self.set_retention(series, crate::types::duration_to_ms_i64(retention))
    }

    /// Reads per-series retention as a [`Duration`] (`Duration::ZERO` means no limit).
    pub fn retention_duration(&self, series: SeriesId) -> Result<Duration> {
        let ms = self.retention(series)?;
        Ok(Duration::from_millis(ms.max(0) as u64))
    }
}

fn refresh_loop(shared: Arc<Shared>) {
    let interval = shared.opts.topology_refresh;
    let (mu, cv) = &shared.ctrl;
    let mut st = mu.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if st.stop {
            return;
        }
        if !st.requested {
            if interval.is_zero() {
                st = cv.wait(st).unwrap_or_else(|e| e.into_inner());
            } else {
                let (next, _) = cv.wait_timeout(st, interval).unwrap_or_else(|e| e.into_inner());
                st = next;
            }
            if st.stop {
                return;
            }
        }
        // Coalesce bursts of reactive refresh triggers during failovers.
        let elapsed = st.last_refresh.elapsed();
        if st.requested && elapsed < REACTIVE_COALESCE {
            let wait = REACTIVE_COALESCE - elapsed;
            let (next, _) = cv.wait_timeout(st, wait).unwrap_or_else(|e| e.into_inner());
            st = next;
            if st.stop {
                return;
            }
        }
        st.requested = false;
        st.last_refresh = Instant::now();
        drop(st);
        let _ = shared.do_refresh();
        st = mu.lock().unwrap_or_else(|e| e.into_inner());
    }
}
