// SPDX-License-Identifier: Apache-2.0
//! The blocking client: one [`Client`] is one TCP connection.
//!
//! Requests are written as whole frames and replies read in order. The server
//! runs one connection's requests one at a time, so asynchronous inserts can
//! be pipelined and still keep "last write wins"; their acknowledgements are
//! counted and collected by [`Client::wait`] or by the next call that needs a
//! reply. Every reply's id is checked against the request it answers. After an
//! I/O or protocol error the stream may be out of step, so the client refuses
//! further calls rather than misread replies.
//!
//! Inserts go packed and zstd compressed when compression
//! is on (level -1 by default); otherwise as plain arrays. float32
//! inserts too: the packed form is the smaller one.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream, ToSocketAddrs};
use std::ops::{Bound, ControlFlow, RangeBounds};
use std::time::{Duration, Instant};

use crate::SeriesId;
use crate::auth::{self, PASSWORD_MAX, Rights, Scram, Selector, User};
use crate::calendar;
use crate::error::{Error, Result, Status};
use crate::filter::{FilterConfig, SeriesFilter};
use crate::ha::{self, DEFAULT_RETRY_BUDGET, ErrorInfo, MOVED_HANDOFF, Topology};
use crate::keepalive::{self, KeepAlive};
use crate::pack;
use crate::protocol::extend_i64s;
use crate::protocol::{
    BUCKET_ROW, Cursor, EXACT, FIRST_LAST_ROW, FrameBuf, HELLO_AUTH, IDEMP, IDEMP_HEADER, LOSSY_HISTORY_MAX,
    LOSSY_MULTI_MAX, LOSSY_WIRE_REC, MANY_SERIES, MAX_FRAME, MULTI_PREFIX, Op, PACKED, PROTOCOL_MIN, PROTOCOL_VERSION,
    QFIELDS_APPROX, QFIELDS_FILTER, QFIELDS_FIRST_LAST, REPLACE_HEADER, REPLY_HEADER, RESAMPLE_F_APPROX, RESAMPLE_LEN,
    SCRAM_SHA256, SCRAM_SHA256_PLUS, SERIES_LIST_MAX, SPREAD, SPREAD_ROW, TWA_F_APPROX, TWA_HEADER, TWA_ROW,
    USER_SUPERUSER, VALID, VALUES_CHUNK_HEADER,
};
use crate::tls::{self, ReconnectOptions, TlsOptions, Transport};
use crate::types::{
    Bucket, FirstLastBucket, Group, LOSSY_RULE_ALL_VOLUMES, LOSSY_RULE_EXISTING, LOSSY_RULE_PAT_MAX, LOSSY_TS_NOW,
    LossyBound, LossyConfig, LossyMode, LossyRule, LossySelector, Order, Points, QueryOpts, QueryStats, ResampleOpts,
    Rows, SERIES_UNIQUE_TS, SeriesInfo, SeriesListPage, SpreadBucket, Stats, SummaryPolicy, SummaryRule, TwaBucket,
    TwaOpts, WRITE_EXACT,
};
use crate::value::{Bitmap, Column, ColumnRef, Native, Value, ValueType};

mod feed;
mod latest;
mod multi;
mod stats;

/// Rows per INSERT_VALUES frame: 6M rows of the widest layout (8 + 8 bytes,
/// a bit, 4 bytes of series) make about 115 MiB. A multiple of 8, so every
/// frame's part of the validity bitmap starts on a byte.
const INSERT_VALUE_ROWS: usize = 6 << 20;
/// Unacknowledged inserts allowed in flight. Bounded to 64 so every pipelined write stays inside
/// the server's 64-sequence per-session deduplication sliding window (protocol 16).
const MAX_PIPELINE: usize = 64;
const READ_BUF: usize = 1 << 20;

/// The zstd level a new client compresses inserts with, as the C client.
pub const DEFAULT_COMPRESSION: i32 = -1;

/// The packing state: a zstd context and buffers reused between frames.
struct Packer {
    zc: zstd::bulk::Compressor<'static>,
    level: i32,
    raw: Vec<u8>,
    z: Vec<u8>,
}

impl Packer {
    /// Releases memory after a large insert, as `FrameBuf::shrink`.
    fn shrink(&mut self) {
        const KEEP: usize = 1 << 20;
        for b in [&mut self.raw, &mut self.z] {
            if b.capacity() > KEEP {
                *b = Vec::new();
            }
        }
    }
}

/// A connection to tsdbd.
///
/// Methods take `&mut self`: use one client per thread, or put it behind a
/// mutex. Timestamps are `i64` milliseconds since the epoch; time ranges are
/// any [`RangeBounds<i64>`], so `t0..t1` is `[t0, t1)` and `..` is everything.
///
/// ```no_run
/// use tsdb_client::{Client, Group, QueryOpts, Unit};
///
/// let mut c = Client::connect("127.0.0.1:7070")?;
/// let id = c.series("pump7.flow")?;
/// c.insert_series(id, &[1_700_000_000_000, 1_700_000_060_000], &[1.5, 2.5])?;
/// let newest = c.query_points(id, .., QueryOpts::desc().limit(1))?;
/// let per_day = c.query_group(id, .., Some(&Group::new(Unit::Day).timezone("Europe/Oslo")), QueryOpts::asc())?;
/// # let _ = (newest, per_day);
/// # Ok::<(), tsdb_client::Error>(())
/// ```
pub struct Client {
    stream: BufReader<Transport>,
    req: FrameBuf,
    /// The payload of the last reply, after its status.
    body: Vec<u8>,
    next_id: u32,
    /// The id of the oldest request whose reply has not been read completely.
    reply_id: u32,
    /// Insert acknowledgements not yet read.
    pending: usize,
    /// The first error status among the acknowledgements read so far.
    pending_status: i32,
    /// The body of the refusal `refused` names.
    refused_err: ErrorInfo,
    broken: bool,
    /// zstd level of packed inserts; 0 sends plain arrays.
    level: i32,
    /// The server's protocol version, once asked.
    server_version: Option<u32>,
    /// From HELLO: the server requires a login, and offers SCRAM-SHA-256 / SCRAM-SHA-256-PLUS.
    login_required: bool,
    scram: bool,
    scram_plus: bool,
    packer: Option<Packer>,
    bytes_sent: u64,
    /// Protocol 13: the time budget of one request's retries (UNAVAILABLE, MOVED); `None`: no retry.
    retry: Option<Duration>,
    /// The frames of the requests whose reply has not been read (whole, header included), oldest first: UNAVAILABLE
    /// and MOVED mean "not applied", and the request goes again from here.
    kept: VecDeque<Kept>,
    kept_bytes: usize,
    /// When `Some(id)`, the retained frame for request `id` lives directly in `self.req` (no `to_vec()` clone on
    /// single-flight calls); moved zero-copy into `self.kept` if pipelining or a reconnect needs `self.req`.
    req_kept_id: Option<u32>,
    /// The op of the request sent last (where an error reply's body starts).
    last_op: u8,
    /// The body of the latest UNAVAILABLE, MOVED, PARTIAL or DROPPED reply.
    err: ErrorInfo,
    /// The first refused insert among the acknowledgements read since the last drain.
    refused: Option<u32>,
    /// The id of the request a frame of whose reply has been handed to its reader: it cannot be sent again.
    delivered: Option<u32>,
    /// The connect string's nodes, shuffled once, for the reconnect after MOVED; `node_at` is the one in use.
    nodes: Vec<String>,
    node_at: usize,
    /// The address this client originally connected to (for explicit or automatic reconnect).
    target: Option<String>,
    /// The login, TLS, timeout, and reconnect options.
    opts: ConnectOptions,
    /// Names `latest_by_name` has resolved: an id never changes meaning, so an entry is never stale.
    names: std::collections::HashMap<String, SeriesId>,
    /// Count of pipelined inserts whose outcome became unknown when an auto-reconnect replaced a broken socket.
    /// Reported on the next `wait()` until an explicit `reconnect()` resets it.
    unacked_lost: usize,
    /// Protocol 16: non-zero client session id sent in HELLO and preserved across reconnects/failovers.
    session: [u8; 16],
    /// Protocol 16: monotonic per-session write sequence number (starts at 1).
    next_seq: u64,
}

/// A request kept for a resend.
struct Kept {
    id: u32,
    frame: Vec<u8>,
}

/// Requests in flight (with their frames kept) before the next insert collects acknowledgements, and their bytes.
/// Bounded to [`MAX_PIPELINE`] (64) so a retry never resends outside the server's 64-sequence dedup window.
const KEEP_FRAMES: usize = MAX_PIPELINE;
const KEEP_BYTES: usize = 128 << 20;

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("peer", &self.stream.get_ref().as_tcp().peer_addr().ok())
            .field("tls", &self.stream.get_ref().is_tls())
            .field("pending", &self.pending)
            .field("broken", &self.broken)
            .field("compression", &self.level)
            .field("server_version", &self.server_version)
            .finish()
    }
}

/// How long [`Client::connect`] waits for each address before trying the next.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How [`Client::connect_opts`] and [`Pool::connect_opts`](crate::Pool::connect_opts) connect: the login and the
/// timeout.
///
/// ```
/// use tsdb_client::ConnectOptions;
/// let opts = ConnectOptions::new().user("acme/ingest").password("s3cret").require_auth(true);
/// assert!(!format!("{opts:?}").contains("s3cret"));
/// ```
#[derive(Clone, Default)]
pub struct ConnectOptions {
    user: Option<String>,
    password: Option<Secret>,
    password_file: Option<std::path::PathBuf>,
    require_auth: bool,
    timeout: Option<Duration>,
    tls: Option<TlsOptions>,
    pub(crate) reconnect: ReconnectOptions,
}

/// Password bytes, wiped when dropped.
#[derive(Clone)]
pub(crate) struct Secret(pub(crate) Vec<u8>);

impl Drop for Secret {
    fn drop(&mut self) {
        for b in self.0.iter_mut() {
            // volatile, so the stores are not dropped as dead
            unsafe { std::ptr::write_volatile(b, 0) };
        }
    }
}

impl fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "(hidden)"))
            .field("password_file", &self.password_file)
            .field("require_auth", &self.require_auth)
            .field("timeout", &self.timeout)
            .field("tls", &self.tls)
            .field("reconnect", &self.reconnect)
            .finish()
    }
}

impl ConnectOptions {
    /// No login, the default timeouts: what [`Client::connect`] does.
    pub fn new() -> ConnectOptions {
        ConnectOptions::default()
    }

    /// The user to log in as, when the server asks for a login.
    pub fn user(mut self, name: impl Into<String>) -> ConnectOptions {
        self.user = Some(name.into());
        self
    }

    /// The user's password: its UTF-8 bytes, without normalization (ASCII passwords are safest). It stays in
    /// memory for reconnects (a [`Pool`](crate::Pool) replaces broken connections) and is wiped when the options
    /// are dropped. A password is 1 to [`PASSWORD_MAX`](crate::PASSWORD_MAX) bytes without NUL, in every client
    /// and the CLI; another is refused at connect with [`Error::InvalidArgument`].
    pub fn password(mut self, password: impl Into<String>) -> ConnectOptions {
        self.password = Some(Secret(password.into().into_bytes()));
        self
    }

    /// Reads the password from the first line of this file at every login, without the `\n` or `\r\n` that ends
    /// it, when no [`password`](ConnectOptions::password) is given. A file that cannot be read, or whose first line
    /// is not a password (empty, over [`PASSWORD_MAX`](crate::PASSWORD_MAX) bytes), fails the connect with
    /// [`Error::InvalidArgument`] naming the path: a mistake in the setup, not a network error to retry.
    pub fn password_file(mut self, path: impl Into<std::path::PathBuf>) -> ConnectOptions {
        self.password_file = Some(path.into());
        self
    }

    /// Refuses ([`Error::Auth`]) a server that does not ask for a login (`--no-auth`), which would otherwise
    /// be used without one. Off by default.
    pub fn require_auth(mut self, require: bool) -> ConnectOptions {
        self.require_auth = require;
        self
    }

    /// As in [`Client::connect_with`]: bounds the connect to each address, the HELLO and the login, and then
    /// every wait for the server; `None` (the default) gives the connect and the login [`CONNECT_TIMEOUT`] and
    /// lets requests wait forever.
    pub fn timeout(mut self, timeout: Option<Duration>) -> ConnectOptions {
        self.timeout = timeout;
        self
    }

    /// Enables TLS (and optional mTLS / SNI) on this connection.
    pub fn tls(mut self, tls: TlsOptions) -> ConnectOptions {
        self.tls = Some(tls);
        self
    }

    /// Configures automatic reconnect with exponential backoff and jitter.
    pub fn reconnect(mut self, reconnect: ReconnectOptions) -> ConnectOptions {
        self.reconnect = reconnect;
        self
    }

    /// Returns the configured TLS options, if any.
    pub fn tls_options(&self) -> Option<&TlsOptions> {
        self.tls.as_ref()
    }

    /// Returns the configured reconnect policy.
    pub fn reconnect_options(&self) -> &ReconnectOptions {
        &self.reconnect
    }

    /// The password: given, or the first line of the password file.
    fn password_bytes(&self) -> Result<Secret> {
        if let Some(p) = &self.password {
            return Ok(p.clone());
        }
        let Some(path) = &self.password_file else {
            return Err(Error::InvalidArgument("a user without a password or a password file".into()));
        };
        let all = Secret(
            std::fs::read(path)
                .map_err(|e| Error::InvalidArgument(format!("password file {}: {e}", path.display())))?,
        );
        let line = match all.0.iter().position(|&b| b == b'\n') {
            Some(n) => all.0[..n].strip_suffix(b"\r").unwrap_or(&all.0[..n]),
            None => &all.0[..],
        };
        let pw = Secret(line.to_vec());
        check_password(&pw.0).map_err(|_| {
            Error::InvalidArgument(format!(
                "password file {}: no password in its first line (1 to {PASSWORD_MAX} bytes)",
                path.display()
            ))
        })?;
        Ok(pw)
    }
}

/// The password rule of every client and the CLI (design-auth.md §6): 1 to [`PASSWORD_MAX`] bytes, no NUL.
pub(crate) fn check_password(p: &[u8]) -> Result<()> {
    if p.is_empty() || p.len() > PASSWORD_MAX || p.contains(&0) {
        return Err(Error::InvalidArgument(format!("a password is 1 to {PASSWORD_MAX} bytes without NUL")));
    }
    Ok(())
}

impl ConnectOptions {
    /// Refuses, before connecting, what can never log in: a user without a password, or a password outside the rule.
    fn check(&self) -> Result<()> {
        if self.user.is_some() && self.password.is_none() && self.password_file.is_none() {
            return Err(Error::InvalidArgument("a user without a password or a password file".into()));
        }
        if let Some(t) = &self.tls {
            let _ = t.client_config()?;
        }
        match &self.password {
            Some(p) => check_password(&p.0),
            None => Ok(()),
        }
    }
}

/// Connects to the first address of `addr` that answers within `t`.
fn connect_each(addr: impl ToSocketAddrs, t: Duration) -> io::Result<TcpStream> {
    let mut last = io::Error::new(io::ErrorKind::InvalidInput, "the address resolves to nothing");
    for a in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&a, t) {
            Ok(s) => return Ok(s),
            Err(e) => last = e,
        }
    }
    Err(last)
}

impl Client {
    /// Connects to tsdbd, trying each address `addr` resolves to in turn.
    ///
    /// `addr` is anything [`ToSocketAddrs`] takes: `"127.0.0.1:7070"`,
    /// `("db.example", 7070)` or a [`SocketAddr`].
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if no address accepts the connection.
    ///
    /// ```no_run
    /// let mut c = tsdb_client::Client::connect(("127.0.0.1", tsdb_client::DEFAULT_PORT))?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    ///
    /// The connect to each address gives up after [`CONNECT_TIMEOUT`] (10 s, as
    /// in the C, Python and Java clients), so a host that drops packets fails
    /// in seconds rather than after the kernel's two minutes of retries.
    /// Requests have no time limit until [`set_timeout`](Client::set_timeout).
    pub fn connect(addr: impl ToSocketAddrs) -> Result<Client> {
        Client::from_stream(connect_each(addr, CONNECT_TIMEOUT)?)
    }

    /// Connects to one address, giving up after `timeout`.
    ///
    /// Only the connect is bounded; use [`set_timeout`](Client::set_timeout) for
    /// later reads and writes, or [`connect_with`](Client::connect_with) for both.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails or times out.
    pub fn connect_timeout(addr: &SocketAddr, timeout: Duration) -> Result<Client> {
        Client::from_stream(TcpStream::connect_timeout(addr, timeout)?)
    }

    /// Connects like [`connect`](Client::connect) with `timeout` bounding the
    /// connect to each address and, afterwards, every wait for the server.
    ///
    /// `None` is [`connect`](Client::connect): the connect bounded by
    /// [`CONNECT_TIMEOUT`], requests without a limit. This is `connect_timeout`
    /// plus [`set_timeout`](Client::set_timeout) for every address `addr`
    /// resolves to.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if no address accepts the connection in time, or if
    /// `timeout` is zero.
    pub fn connect_with(addr: impl ToSocketAddrs, timeout: Option<Duration>) -> Result<Client> {
        let Some(t) = timeout else {
            return Client::connect(addr);
        };
        let mut c = Client::new(connect_each(addr, t)?)?;
        c.set_timeout(Some(t))?;
        c.handshake(&ConnectOptions::default())?;
        c.opts.timeout = Some(t);
        Ok(c)
    }

    /// Connects with the options `opts`: a login, and the timeout of [`connect_with`](Client::connect_with).
    ///
    /// The HELLO and the login run within the connect timeout ([`CONNECT_TIMEOUT`] when `opts` sets none), so a
    /// server that accepts and then says nothing does not hold the caller. The login is SCRAM-SHA-256: the
    /// password never travels, and the connect fails unless the server proves it holds the user's verifier.
    /// PBKDF2 runs once per process for a user and password (the keys are cached), so a [`Pool`](crate::Pool)
    /// or a reconnect does not pay for it again. A server started with `--no-auth` is used without a login
    /// unless [`require_auth`](ConnectOptions::require_auth) is set.
    ///
    /// ```no_run
    /// use tsdb_client::{Client, ConnectOptions};
    /// let opts = ConnectOptions::new().user("acme/ingest").password_file("/etc/tsdb/ingest.pw");
    /// let mut c = Client::connect_opts("db.example:7070", &opts)?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    ///
    /// Note: `addr` is resolved to socket addresses before the TLS handshake. When connecting with TLS to a
    /// DNS-named server certificate, either set [`TlsOptions::sni_host`](crate::TlsOptions::sni_host) or use
    /// [`Client::connect_addr`].
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a user without a password or password file, or a password file without
    /// a line; [`Error::Auth`] when the login fails (an unknown user and a wrong password look alike), the
    /// server does not prove its signature, it asks for a login and `opts` gives none, or `opts` requires one
    /// and it asks for none; otherwise as [`connect_with`](Client::connect_with).
    pub fn connect_opts(addr: impl ToSocketAddrs, opts: &ConnectOptions) -> Result<Client> {
        opts.check()?;
        let t = opts.timeout.unwrap_or(CONNECT_TIMEOUT);
        let tcp = connect_each(addr, t)?;
        let peer_target = tcp.peer_addr().ok().map(|a| a.to_string());
        Client::finish_connect(tcp, None, peer_target, t, opts)
    }

    /// Connects to an address string `"host:port"` (or `"[::1]:port"` / `"host"`), automatically using the
    /// hostname for TLS Server Name Indication (SNI) and certificate verification unless overridden in
    /// [`TlsOptions::sni_host`]. Also remembers the original hostname for DNS re-resolution on reconnect.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `addr` is not a valid `host[:port]` string; otherwise as
    /// [`connect_opts`](Client::connect_opts).
    pub fn connect_addr(addr: &str, opts: &ConnectOptions) -> Result<Client> {
        Client::connect_addr_with_session(addr, opts, None)
    }

    fn connect_addr_with_session(
        addr: &str,
        opts: &ConnectOptions,
        session: Option<([u8; 16], u64)>,
    ) -> Result<Client> {
        opts.check()?;
        let parsed = ha::parse_node(addr)
            .ok_or_else(|| Error::InvalidArgument(format!("{addr:?} is not a host:port")))?;
        let host_hint = tls::extract_host(&parsed).map(str::to_string);
        let t = opts.timeout.unwrap_or(CONNECT_TIMEOUT);
        let tcp = connect_each(parsed.as_str(), t)?;
        Client::finish_connect_with_session(tcp, host_hint.as_deref(), Some(parsed), t, opts, session)
    }

    fn finish_connect(
        tcp: TcpStream,
        host_hint: Option<&str>,
        target: Option<String>,
        connect_t: Duration,
        opts: &ConnectOptions,
    ) -> Result<Client> {
        Client::finish_connect_with_session(tcp, host_hint, target, connect_t, opts, None)
    }

    fn finish_connect_with_session(
        tcp: TcpStream,
        host_hint: Option<&str>,
        target: Option<String>,
        connect_t: Duration,
        opts: &ConnectOptions,
        session: Option<([u8; 16], u64)>,
    ) -> Result<Client> {
        tcp.set_nodelay(true)?;
        let _ = keepalive::apply(&tcp, Some(KeepAlive::default()));
        tcp.set_read_timeout(Some(connect_t))?;
        tcp.set_write_timeout(Some(connect_t))?;
        let transport = match &opts.tls {
            Some(tls_opts) => tls::wrap_tls(tcp, host_hint, tls_opts)?,
            None => Transport::Tcp(tcp),
        };
        let mut c = Client::from_transport(transport);
        if let Some((sess, seq)) = session {
            c.session = sess;
            c.next_seq = seq;
        }
        c.handshake(opts)?;
        c.set_timeout(opts.timeout)?;
        c.opts = opts.clone();
        c.target = target;
        Ok(c)
    }

    /// Wraps a TCP stream that is already connected to tsdbd.
    ///
    /// Sets `TCP_NODELAY` and turns TCP keepalive on with the
    /// [`KeepAlive`] defaults (a failure to set the probe options is ignored;
    /// see [`set_keepalive`](Client::set_keepalive)). The stream's own timeouts
    /// are kept.
    ///
    /// Then asks the server for its protocol version (HELLO) and refuses a server older than this client
    /// needs (version 12, login). A server that requires a login is refused too: use
    /// [`from_stream_opts`](Client::from_stream_opts).
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if `TCP_NODELAY` cannot be set on the stream or the HELLO fails;
    /// [`Error::Protocol`] if the server speaks a protocol older than 12
    /// ("tsdbd speaks protocol N; this client needs 12: upgrade the server");
    /// [`Error::Auth`] if it requires a login.
    pub fn from_stream(stream: TcpStream) -> Result<Client> {
        Client::from_stream_opts(stream, &ConnectOptions::default())
    }

    /// [`from_stream`](Client::from_stream) with a login: as [`connect_opts`](Client::connect_opts), except
    /// that the stream's timeouts are kept (the options' timeout is not used).
    ///
    /// # Errors
    ///
    /// As [`from_stream`](Client::from_stream) and [`connect_opts`](Client::connect_opts).
    pub fn from_stream_opts(stream: TcpStream, opts: &ConnectOptions) -> Result<Client> {
        opts.check()?;
        let peer_target = stream.peer_addr().ok().map(|a| a.to_string());
        stream.set_nodelay(true)?;
        let _ = keepalive::apply(&stream, Some(KeepAlive::default()));
        let transport = match &opts.tls {
            Some(tls_opts) => tls::wrap_tls(stream, None, tls_opts)?,
            None => Transport::Tcp(stream),
        };
        let mut c = Client::from_transport(transport);
        c.handshake(opts)?;
        c.opts = opts.clone();
        c.target = peer_target;
        Ok(c)
    }

    /// The first HELLO of a connection (the server's version must be at least [`PROTOCOL_MIN`]), then the login.
    fn handshake(&mut self, opts: &ConnectOptions) -> Result<()> {
        self.run_raw(|c| {
            c.hello()?;
            c.login(opts)
        })
    }

    fn new(stream: TcpStream) -> Result<Client> {
        stream.set_nodelay(true)?;
        let _ = keepalive::apply(&stream, Some(KeepAlive::default()));
        let target = stream.peer_addr().ok().map(|a| a.to_string());
        let mut c = Client::from_transport(Transport::Tcp(stream));
        c.target = target;
        Ok(c)
    }

    fn from_transport(transport: Transport) -> Client {
        Client {
            stream: BufReader::with_capacity(READ_BUF, transport),
            req: FrameBuf::default(),
            body: Vec::new(),
            next_id: 0,
            reply_id: 0,
            pending: 0,
            pending_status: 0,
            refused_err: ErrorInfo::default(),
            broken: false,
            level: DEFAULT_COMPRESSION,
            server_version: None,
            login_required: false,
            scram: false,
            scram_plus: false,
            packer: None,
            bytes_sent: 0,
            retry: Some(DEFAULT_RETRY_BUDGET),
            kept: VecDeque::new(),
            kept_bytes: 0,
            req_kept_id: None,
            last_op: 0,
            err: ErrorInfo::default(),
            refused: None,
            delivered: None,
            nodes: Vec::new(),
            node_at: 0,
            target: None,
            opts: ConnectOptions::default(),
            names: std::collections::HashMap::new(),
            unacked_lost: 0,
            session: generate_session(),
            next_seq: 1,
        }
    }

    /// Whether this connection is encrypted with TLS.
    pub fn is_tls(&self) -> bool {
        self.stream.get_ref().is_tls()
    }

    /// Re-establishes the underlying connection (and TLS + SCRAM login) using the configured address(es) and
    /// [`ReconnectOptions`] backoff. Clears [`is_broken`](Client::is_broken) on success and resets any pending
    /// pipelined state from the dead socket.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if no reconnect target is known; [`Error::Auth`] if authentication fails;
    /// otherwise the last [`Error::Io`] encountered.
    pub fn reconnect(&mut self) -> Result<()> {
        self.reconnect_with_backoff(false)
    }

    fn reconnect_with_backoff(&mut self, preserve_lost: bool) -> Result<()> {
        let mut candidates = Vec::new();
        if let Some(t) = &self.target {
            candidates.push(t.clone());
        }
        for n in &self.nodes {
            if !candidates.contains(n) {
                candidates.push(n.clone());
            }
        }
        if candidates.is_empty() {
            return Err(Error::InvalidArgument("no target address available for reconnect".into()));
        }
        let max_attempts = self.opts.reconnect.attempts();
        let old_timeout = self.timeout();
        let old_level = self.level;
        let old_retry = self.retry;
        let lost_pending = if preserve_lost {
            self.unacked_lost.saturating_add(self.pending)
        } else {
            0
        };
        let carried_status = if preserve_lost { self.pending_status } else { 0 };
        let carried_err = if preserve_lost && self.pending_status != 0 {
            Some(self.refused_err.clone())
        } else {
            None
        };
        let opts = self.opts.clone();
        let mut last_err = Error::Io(io::Error::new(io::ErrorKind::NotConnected, "reconnect failed"));
        for attempt in 0..max_attempts {
            if attempt > 0 {
                std::thread::sleep(self.opts.reconnect.delay_for(attempt - 1));
            }
            for addr in &candidates {
                match Client::connect_addr_with_session(addr, &opts, Some((self.session, self.next_seq))) {
                    Ok(mut fresh) => {
                        let _ = fresh.set_timeout(old_timeout);
                        fresh.level = old_level;
                        fresh.retry = old_retry;
                        fresh.nodes = self.nodes.clone();
                        if let Some(idx) = fresh.nodes.iter().position(|n| n == addr) {
                            fresh.node_at = idx;
                        }
                        fresh.names = std::mem::take(&mut self.names);
                        fresh.unacked_lost = lost_pending;
                        if let Some(ei) = carried_err {
                            fresh.pending_status = carried_status;
                            fresh.refused_err = ei;
                        }
                        *self = fresh;
                        return Ok(());
                    }
                    Err(e @ Error::Auth(_)) => return Err(e),
                    Err(e) => last_err = e,
                }
            }
        }
        Err(last_err)
    }

    /// Sets how much inserts are compressed (the zstd level).
    ///
    /// `level` 0 sends plain arrays. Any other level zstd accepts packs and
    /// compresses inserts: -1 (the
    /// default, [`DEFAULT_COMPRESSION`]) is fast, higher levels compress more and
    /// lower negative ones are faster still.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a level outside zstd's range.
    pub fn set_compression(&mut self, level: i32) -> Result<()> {
        if level != 0 && !zstd::compression_level_range().contains(&level) {
            return Err(Error::InvalidArgument(format!(
                "compression level {level} is outside {:?}",
                zstd::compression_level_range()
            )));
        }
        self.level = level;
        Ok(())
    }

    /// The zstd level of inserts (0: off).
    pub fn compression(&self) -> i32 {
        self.level
    }

    /// Bytes this client has written to the socket so far, to measure what
    /// compression saves.
    pub fn bytes_sent(&self) -> u64 {
        self.bytes_sent
    }

    /// Bounds every wait for the server, sending or receiving, to `timeout`;
    /// `None` (the default) waits forever.
    ///
    /// The bound applies to each wait on the socket, not to a whole call: a
    /// reply that arrives in pieces, each within `timeout`, is accepted. A call
    /// that times out fails with [`Error::Io`] of kind
    /// [`TimedOut`](io::ErrorKind::TimedOut) and leaves the client unusable:
    /// the reply may still arrive later, so every later call fails at once
    /// ([`is_broken`](Client::is_broken)). Close the client and connect again.
    ///
    /// A stalled server (a hung disk, a dead peer without a reset) otherwise
    /// parks the caller for good.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the socket refuses the timeout (a zero duration).
    pub fn set_timeout(&self, timeout: Option<Duration>) -> Result<()> {
        let s = self.stream.get_ref().as_tcp();
        s.set_read_timeout(timeout)?;
        s.set_write_timeout(timeout)?;
        Ok(())
    }

    /// The timeout set by [`set_timeout`](Client::set_timeout); `None` waits forever.
    pub fn timeout(&self) -> Option<Duration> {
        self.stream.get_ref().as_tcp().read_timeout().ok().flatten()
    }

    /// Whether an earlier I/O or protocol error (a timeout included) made the
    /// client unusable: every call fails at once.
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    /// Sets the TCP keepalive probes of the connection; `None` turns them off.
    ///
    /// New clients start with [`KeepAlive::default`]: probes after 30 s of
    /// silence, every 10 s, 3 unanswered probes drop the connection. Probes
    /// notice a peer that is gone without a reset while the connection is idle;
    /// they do not bound a request, [`set_timeout`](Client::set_timeout) does.
    /// Only Unix sets the probe values; elsewhere the call does nothing.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the socket refuses the option.
    pub fn set_keepalive(&self, keepalive: Option<KeepAlive>) -> Result<()> {
        keepalive::apply(self.stream.get_ref().as_tcp(), keepalive)?;
        Ok(())
    }

    /// Asks the server for its protocol version (HELLO).
    ///
    /// Version 2 added value types, 3 compressed inserts, 4 bucket bounds
    /// ([`query_bounds`](Client::query_bounds)). The client remembers the answer.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn protocol_version(&mut self) -> Result<u32> {
        self.run(|c| c.hello())
    }

    fn hello(&mut self) -> Result<u32> {
        let session = self.session;
        self.request(Op::Hello, |f| {
            f.u32(PROTOCOL_VERSION).bytes(&session);
        })?;
        let mut r = Cursor::new(&self.body);
        let v = r.u32()?;
        if v < PROTOCOL_MIN {
            return Err(Error::Protocol(format!(
                "tsdbd speaks protocol {v}; this client needs {PROTOCOL_MIN}: upgrade the server"
            )));
        }
        // version 12: u16 flags, u16 n, n x (u8 len, mechanism); a server that does not say whether it wants a
        // login is not talked to
        let flags = r.u16()?;
        let mut scram = false;
        let mut scram_plus = false;
        for _ in 0..r.u16()? {
            let n = r.u8()? as usize;
            let m = r.take(n)?;
            scram |= m == SCRAM_SHA256.as_bytes();
            scram_plus |= m == SCRAM_SHA256_PLUS.as_bytes();
        }
        end(&r)?;
        self.login_required = flags & HELLO_AUTH != 0;
        self.scram = scram;
        self.scram_plus = scram_plus;
        self.server_version = Some(v);
        Ok(v)
    }

    /// After HELLO: logs in when the server asks for it, and refuses a server that does not when the options
    /// require a login. Uses `SCRAM-SHA-256-PLUS` with RFC 5929 `tls-server-end-point` channel binding when on
    /// TLS and offered by the server, and sends GS2 `"y,,"` downgrade detection if on TLS without PLUS.
    fn login(&mut self, o: &ConnectOptions) -> Result<()> {
        if !self.login_required {
            if o.require_auth {
                return Err(Error::Auth(
                    "tsdbd does not ask for a login (--no-auth) and the options require one".into(),
                ));
            }
            return Ok(()); // credentials, if any, are not needed
        }
        let Some(user) = o.user.as_deref() else {
            return Err(Error::Auth("tsdbd requires a login: give a user and a password (ConnectOptions)".into()));
        };
        let cb = self.stream.get_ref().channel_binding();
        let s = if self.scram_plus && cb.is_some() {
            Scram::start_plus(user, cb.as_deref().expect("checked"))?
        } else if self.scram {
            if cb.is_some() {
                Scram::start_downgrade_check(user)?
            } else {
                Scram::start(user)?
            }
        } else {
            return Err(Error::Auth("tsdbd offers no login mechanism this client speaks (SCRAM-SHA-256)".into()));
        };
        let pw = o.password_bytes()?;
        let body = s.start_body();
        login_status(self.request(Op::AuthStart, |f| {
            f.bytes(&body);
        }))?;
        let (cont, server_sig) = s.finish(&pw.0, auth::server_message(&self.body)?)?;
        login_status(self.request(Op::AuthContinue, |f| {
            f.bytes(&cont);
        }))?;
        auth::check_server_final(auth::server_message(&self.body)?, &server_sig)
    }

    /// Whether an insert goes packed: compression is on.
    fn packing(&self) -> bool {
        self.level != 0
    }

    /// Waits for pending inserts, then closes the connection.
    ///
    /// Dropping a client also closes it, without waiting.
    ///
    /// # Errors
    ///
    /// The first error among the pending inserts.
    pub fn close(mut self) -> Result<()> {
        let r = if self.broken { Ok(()) } else { self.wait() };
        let _ = self.stream.get_ref().as_tcp().shutdown(Shutdown::Both);
        r
    }

    // ------------------------------------------------------------ series

    /// Returns the id of series `name`, creating it if needed.
    ///
    /// New series are float32, in the database directory; use
    /// [`series_create`](Client::series_create) for other types.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty name, one longer than 65535 bytes
    /// or with a NUL byte; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn series(&mut self, name: &str) -> Result<SeriesId> {
        self.run(|c| c.series_req(name, true, None))
    }

    /// Returns the id of an existing series.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] if there is no series `name`; otherwise as
    /// [`series`](Client::series).
    pub fn series_lookup(&mut self, name: &str) -> Result<SeriesId> {
        self.run_read(|c| c.series_req(name, false, None))
    }

    /// Returns the id of series `name`, creating it (float32) in the volume
    /// `path` on the server if needed.
    ///
    /// A volume is another directory, such as one on another disk (see
    /// `tsdb_series_at` in `include/tsdb.h`), which the operator added with
    /// `tsdb <dir> volume add`: tsdbd never adds one, and answers NotFound for
    /// any other path. The path only matters when the series is created; an
    /// empty path means the database directory.
    ///
    /// # Errors
    ///
    /// As [`series`](Client::series); [`Status::Invalid`] if the server cannot
    /// use `path`.
    pub fn series_at(&mut self, name: &str, path: &str) -> Result<SeriesId> {
        self.run(|c| c.series_req(name, true, Some(path)))
    }

    /// Returns the name of series `id`. Names that are not UTF-8 are converted
    /// lossily.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] if there is no such series; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn series_name(&mut self, id: SeriesId) -> Result<String> {
        self.run_read(|c| {
            c.request(Op::SeriesName, |f| {
                f.u64(id);
            })?;
            let mut r = Cursor::new(&c.body);
            let n = r.u16()? as usize;
            let name = String::from_utf8_lossy(r.take(n)?).into_owned();
            end(&r)?;
            Ok(name)
        })
    }

    fn series_req(&mut self, name: &str, create: bool, path: Option<&str>) -> Result<SeriesId> {
        self.wait_inner()?;
        self.series_send(name, create, path)?;
        self.series_recv()
    }

    /// Sends a SERIES request without reading its reply (the caller has called `wait_inner`; replies are read in
    /// order by `series_recv`, which `latest_by_name` uses to look many names up together).
    fn series_send(&mut self, name: &str, create: bool, path: Option<&str>) -> Result<()> {
        let name = wire_str("series name", name, false)?;
        let path = path.map(|p| wire_str("path", p, true)).transpose()?;
        self.req_begin(Op::Series).u8(create as u8).u16(name.len() as u16).bytes(name);
        if let Some(p) = path {
            self.req.u16(p.len() as u16).bytes(p);
        }
        self.send()
    }

    /// Reads the reply of the oldest SERIES request not yet read.
    fn series_recv(&mut self) -> Result<SeriesId> {
        let st = self.read_frame()?;
        self.reply_id = self.reply_id.wrapping_add(1);
        self.trim();
        status_result(st)?;
        let mut r = Cursor::new(&self.body);
        let id = r.u64()?;
        end(&r)?;
        Ok(id)
    }

    /// Returns the id of series `name` of value type `ty`, creating it if needed
    /// in the volume `path` (`None`: the database directory).
    ///
    /// By default (`flags = 0`), the series allows duplicate same-millisecond timestamps preserved in
    /// insertion order. Use [`series_create_ex`](Client::series_create_ex) or
    /// [`series_create_unique`](Client::series_create_unique) to opt into unique timestamps (last-write-wins).
    /// [`series`](Client::series) creates float32 series.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] if the series exists with another type or flags; as
    /// [`series`](Client::series) otherwise.
    ///
    /// ```no_run
    /// use tsdb_client::{Client, ValueType};
    ///
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let starts = c.series_create("pump7.starts", ValueType::Int64, None)?;
    /// # let _ = starts;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn series_create(&mut self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, 0)
    }

    /// Returns the id of series `name` of value type `ty` with series `flags`, creating it if needed
    /// in the volume `path` (`None`: the database directory).
    ///
    /// Pass `0` for duplicate-allowing timestamps (the default) or [`SERIES_UNIQUE_TS`] for unique
    /// timestamps (last-write-wins). [`SERIES_UNIQUE_TS`] is rejected for [`ValueType::Counter`].
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] if the series exists with another type or flags, if `flags` contains
    /// unknown bits, or if [`SERIES_UNIQUE_TS`] is set on a [`ValueType::Counter`] series.
    pub fn series_create_ex(&mut self, name: &str, ty: ValueType, path: Option<&str>, flags: u32) -> Result<SeriesId> {
        if flags > u8::MAX as u32 {
            return Err(Error::InvalidArgument(format!("unknown series flags: {flags:#x}")));
        }
        self.run(|c| {
            let name = wire_str("series name", name, false)?;
            let path = wire_str("path", path.unwrap_or(""), true)?;
            c.request(Op::SeriesCreate, |f| {
                f.u8(ty.code())
                    .u8(flags as u8)
                    .u16(name.len() as u16)
                    .bytes(name)
                    .u16(path.len() as u16)
                    .bytes(path);
            })?;
            let mut r = Cursor::new(&c.body);
            let id = r.u64()?;
            end(&r)?;
            Ok(id)
        })
    }

    /// Convenience wrapper for [`series_create_ex`](Client::series_create_ex) with [`SERIES_UNIQUE_TS`]
    /// (last-write-wins overwrite semantics for duplicate timestamps).
    pub fn series_create_unique(&mut self, name: &str, ty: ValueType, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ty, path, SERIES_UNIQUE_TS)
    }

    /// Returns the immutable series flags (`TSDB_SERIES_*`, e.g. [`SERIES_UNIQUE_TS`]) of series `id`.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] if there is no such series; [`Status::Denied`] without `read` right.
    pub fn series_flags(&mut self, id: SeriesId) -> Result<u32> {
        self.run_read(|c| {
            c.request(Op::SeriesFlags, |f| {
                f.u64(id);
            })?;
            let mut r = Cursor::new(&c.body);
            let flags = r.u32()?;
            end(&r)?;
            Ok(flags)
        })
    }

    /// Lists series visible to the caller (filtered by `read` grants) whose names start with `prefix`,
    /// in ascending `(volume, local_id)` order.
    ///
    /// `limit` is capped by the server (`0` uses the server default of 1000, max `65536`).
    /// `cursor` is the inclusive minimum [`SeriesId`] to return (`0` starts at the beginning; pass
    /// [`SeriesListPage::next_cursor`] to continue until `0`).
    pub fn series_list(&mut self, prefix: &str, limit: u32, cursor: u64) -> Result<SeriesListPage> {
        if limit > SERIES_LIST_MAX {
            return Err(Error::InvalidArgument(format!("series_list limit {limit} exceeds {SERIES_LIST_MAX}")));
        }
        self.run_read(|c| {
            let prefix = wire_str("prefix", prefix, true)?;
            c.request(Op::SeriesList, |f| {
                f.u32(limit).u16(prefix.len() as u16).u16(0).u64(cursor).bytes(prefix);
            })?;
            let mut r = Cursor::new(&c.body);
            let next_cursor = r.u64()?;
            let count = r.u32()? as usize;
            let mut series = Vec::with_capacity(count.min(SERIES_LIST_MAX as usize));
            for _ in 0..count {
                let id = r.u64()?;
                let ty_code = r.u8()?;
                let value_type = ValueType::from_code(ty_code)
                    .ok_or_else(|| Error::Protocol(format!("unknown value type {ty_code} in SERIES_LIST")))?;
                let flags = u32::from(r.u8()?);
                let nlen = r.u16()? as usize;
                let name = std::str::from_utf8(r.take(nlen)?)
                    .map_err(|_| Error::Protocol("invalid UTF-8 series name in SERIES_LIST".into()))?
                    .to_owned();
                series.push(SeriesInfo { id, value_type, flags, name });
            }
            end(&r)?;
            Ok(SeriesListPage { series, next_cursor })
        })
    }

    /// Creates or opens a fast persistent counter series ([`ValueType::Counter`]).
    ///
    /// Same-millisecond increments coalesce by summing their `i64` deltas.
    pub fn counter_create(&mut self, name: &str, path: Option<&str>) -> Result<SeriesId> {
        self.series_create_ex(name, ValueType::Counter, path, 0)
    }

    /// Adds `delta` to counter `series` at timestamp `ts` (ms since the epoch) and waits.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `delta == i64::MIN` (reserved null sentinel); [`Status::Invalid`] if
    /// `series` is not a [`ValueType::Counter`] series.
    pub fn counter_add(&mut self, series: SeriesId, ts: i64, delta: i64) -> Result<()> {
        if delta == i64::MIN {
            return Err(Error::InvalidArgument("counter delta cannot be i64::MIN (reserved for null)".into()));
        }
        self.insert_series_values(series, &[ts], ColumnRef::counters(&[delta]))
    }

    /// Increments counter `series` by `+1` at timestamp `ts` (ms since the epoch) and waits.
    pub fn counter_increment(&mut self, series: SeriesId, ts: i64) -> Result<()> {
        self.counter_add(series, ts, 1)
    }

    /// Adds a batch of `deltas` to counter `series` at timestamps `ts` and waits.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `ts` and `deltas` differ in length or any delta is `i64::MIN`.
    pub fn counter_add_batch(&mut self, series: SeriesId, ts: &[i64], deltas: &[i64]) -> Result<()> {
        if deltas.contains(&i64::MIN) {
            return Err(Error::InvalidArgument("counter delta cannot be i64::MIN (reserved for null)".into()));
        }
        self.insert_series_values(series, ts, ColumnRef::counters(deltas))
    }

    /// Sends a batch of counter `deltas` without waiting for the reply; call [`wait`](Client::wait) to collect.
    pub fn counter_add_batch_async(&mut self, series: SeriesId, ts: &[i64], deltas: &[i64]) -> Result<()> {
        if deltas.contains(&i64::MIN) {
            return Err(Error::InvalidArgument("counter delta cannot be i64::MIN (reserved for null)".into()));
        }
        self.insert_series_values_async(series, ts, ColumnRef::counters(deltas))
    }

    /// Returns the total (clamped `i64` sum) of counter `series` over `range`, or `0` if empty.
    pub fn counter_total(&mut self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<i64> {
        let buckets = self.query_agg(series, range, 0)?;
        Ok(buckets.first().map_or(0, |b| b.isum))
    }

    /// Returns the value type of series `id`.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] if there is no such series; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn series_type(&mut self, id: SeriesId) -> Result<ValueType> {
        self.run_read(|c| {
            c.request(Op::SeriesType, |f| {
                f.u64(id);
            })?;
            let mut r = Cursor::new(&c.body);
            let code = r.u8()?;
            end(&r)?;
            ValueType::from_code(code).ok_or_else(|| Error::Protocol(format!("unknown value type {code}")))
        })
    }

    /// Returns the code of state `name` for a state series, creating it if needed.
    ///
    /// State series store small integer codes (`u32`); the server keeps their
    /// names, in a dictionary per volume, so `series` only picks the volume.
    /// Codes start at 1 and never change.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty name; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn state(&mut self, series: SeriesId, name: &str) -> Result<u32> {
        self.run(|c| c.state_req(series, name, true))
    }

    /// Returns the code of an existing state name.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] if `name` has no code; as [`state`](Client::state)
    /// otherwise.
    pub fn state_lookup(&mut self, series: SeriesId, name: &str) -> Result<u32> {
        self.run_read(|c| c.state_req(series, name, false))
    }

    /// Returns the name of state `code` in the dictionary of `series`'s volume.
    ///
    /// # Errors
    ///
    /// [`Status::NotFound`] for an unknown code; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn state_name(&mut self, series: SeriesId, code: u32) -> Result<String> {
        self.run_read(|c| {
            c.request(Op::StateName, |f| {
                f.u64(series).u32(code);
            })?;
            let mut r = Cursor::new(&c.body);
            let n = r.u16()? as usize;
            let name = String::from_utf8_lossy(r.take(n)?).into_owned();
            end(&r)?;
            Ok(name)
        })
    }

    fn state_req(&mut self, series: SeriesId, name: &str, create: bool) -> Result<u32> {
        let name = wire_str("state name", name, false)?;
        self.request(Op::State, |f| {
            f.u64(series).u8(create as u8).u16(name.len() as u16).bytes(name);
        })?;
        let mut r = Cursor::new(&self.body);
        let code = r.u32()?;
        end(&r)?;
        Ok(code)
    }

    // ------------------------------------------------------------ inserts

    /// Inserts float32 rows into one series and waits until the server has
    /// applied them (durable as the server's sync settings say, and visible to
    /// queries).
    ///
    /// `ts[i]` (ms since the epoch) and `values[i]` make row `i`. Writing a
    /// timestamp that already has a value adds a second row; in a series with
    /// [`SERIES_UNIQUE_TS`] it replaces the value: the last write wins, and
    /// within one call the later row. A call is applied all or nothing, except
    /// that more than 8 Mi rows go as several requests.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the slices differ in length;
    /// [`Status::Invalid`] if the series is not float32; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    ///
    /// ```no_run
    /// # let mut c = tsdb_client::Client::connect("127.0.0.1:7070")?;
    /// let id = c.series("tank.level_bar")?;
    /// c.insert_series(id, &[1_700_000_000_000, 1_700_000_001_000], &[4.2, 4.3])?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn insert_series(&mut self, series: SeriesId, ts: &[i64], values: &[Value]) -> Result<()> {
        self.run(|c| {
            c.insert_frames(None, series, ts, values)?;
            c.wait_inner()
        })
    }

    /// Inserts float32 rows into many series and waits; `series[i]` is the series
    /// of row `i`.
    ///
    /// # Errors
    ///
    /// As [`insert_series`](Client::insert_series), and
    /// [`Error::InvalidArgument`] if `series` has another length.
    pub fn insert(&mut self, series: &[SeriesId], ts: &[i64], values: &[Value]) -> Result<()> {
        self.run(|c| {
            c.insert_frames(Some(series), 0, ts, values)?;
            c.wait_inner()
        })
    }

    /// Sends float32 rows of one series without waiting for the answer.
    ///
    /// Many small inserts go much faster this way. The answers are collected by
    /// [`wait`](Client::wait), or by the next call that needs a reply; the first
    /// error among them is returned there (and that call is not sent). The server
    /// runs one connection's requests in order, so the last write still wins.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the slices differ in length; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn insert_series_async(&mut self, series: SeriesId, ts: &[i64], values: &[Value]) -> Result<()> {
        self.run(|c| c.insert_frames(None, series, ts, values))
    }

    /// Sends float32 rows of many series without waiting; see
    /// [`insert_series_async`](Client::insert_series_async).
    ///
    /// # Errors
    ///
    /// As [`insert_series_async`](Client::insert_series_async).
    pub fn insert_async(&mut self, series: &[SeriesId], ts: &[i64], values: &[Value]) -> Result<()> {
        self.run(|c| c.insert_frames(Some(series), 0, ts, values))
    }

    /// Inserts typed values, with nulls, into one series and waits.
    ///
    /// `values` is anything that turns into a [`ColumnRef`]: a slice or `Vec` of
    /// `f32`, `f64`, `i64`, `bool` or `u32` (state codes), or a [`Column`], whose
    /// validity [`Bitmap`] marks nulls. Its type must be the series' type.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] if the column's type is not the series' type;
    /// [`Error::InvalidArgument`] if the lengths differ; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, Column};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let (id, t0) = (1, 0);
    /// c.insert_series_values(id, &[t0, t0 + 1000], &[10i64, 20])?;
    /// c.insert_series_values(id, &[t0 + 2000, t0 + 3000], &Column::from_options([Some(30i64), None]))?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn insert_series_values<'a>(
        &mut self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        self.insert_series_values_ex(series, ts, values, 0)
    }

    /// Inserts typed values into one series with explicit write flags (`0` or [`WRITE_EXACT`]).
    /// `WRITE_EXACT` requires protocol >= 17 and the `retention` right in addition to `insert`.
    pub fn insert_series_values_ex<'a>(
        &mut self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let col = values.into();
        self.run(|c| {
            c.insert_values_frames(None, series, ts, col, write_flags)?;
            c.wait_inner()
        })
    }

    /// Inserts typed values into many series of the column's type and waits;
    /// `series[i]` is the series of row `i`.
    ///
    /// # Errors
    ///
    /// As [`insert_series_values`](Client::insert_series_values).
    pub fn insert_values<'a>(
        &mut self,
        series: &[SeriesId],
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        self.insert_values_ex(series, ts, values, 0)
    }

    /// Inserts typed values into many series with explicit write flags (`0` or [`WRITE_EXACT`]).
    pub fn insert_values_ex<'a>(
        &mut self,
        series: &[SeriesId],
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let col = values.into();
        self.run(|c| {
            c.insert_values_frames(Some(series), 0, ts, col, write_flags)?;
            c.wait_inner()
        })
    }

    /// Sends typed values of one series without waiting; see
    /// [`insert_series_async`](Client::insert_series_async).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the lengths differ; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn insert_series_values_async<'a>(
        &mut self,
        series: SeriesId,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let col = values.into();
        self.run(|c| c.insert_values_frames(None, series, ts, col, 0))
    }

    /// Sends typed values of many series without waiting; see
    /// [`insert_series_async`](Client::insert_series_async).
    ///
    /// # Errors
    ///
    /// As [`insert_series_values_async`](Client::insert_series_values_async).
    pub fn insert_values_async<'a>(
        &mut self,
        series: &[SeriesId],
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        let col = values.into();
        self.run(|c| c.insert_values_frames(Some(series), 0, ts, col, 0))
    }

    /// Waits for the answers to all inserts sent without waiting.
    ///
    /// # Errors
    ///
    /// The first error among them; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn wait(&mut self) -> Result<()> {
        if self.unacked_lost > 0 {
            let n = self.unacked_lost;
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::ConnectionReset,
                format!("connection broke with {n} pipelined insert(s) unacknowledged; outcome unknown"),
            )));
        }
        if self.broken && (self.pending > 0 || self.pending_status != 0) {
            let n = self.pending.max(1);
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::ConnectionReset,
                format!("connection broke with {n} pipelined insert(s) unacknowledged; outcome unknown"),
            )));
        }
        self.run(|c| c.wait_inner())
    }

    /// Number of inserts sent but not yet answered.
    pub fn pending(&self) -> usize {
        self.pending
    }

    fn insert_frames(
        &mut self,
        series: Option<&[SeriesId]>,
        one: SeriesId,
        ts: &[i64],
        values: &[Value],
    ) -> Result<()> {
        // Protocol 16: route all float32 inserts through INSERT_VALUES with TSDB_IDEMP so every
        // write carries (session, seq, attempt) and is safe against duplicate-by-default retries.
        self.insert_values_frames(series, one, ts, ColumnRef::from(values), 0)
    }

    /// INSERT_VALUES frames: header, idemp header, timestamps, values, the validity bitmap
    /// if any, then (aligned to 8) the series of each row.
    fn insert_values_frames(
        &mut self,
        series: Option<&[SeriesId]>,
        one: SeriesId,
        ts: &[i64],
        col: ColumnRef<'_>,
        write_flags: u32,
    ) -> Result<()> {
        if write_flags & !WRITE_EXACT != 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let exact_flag = if write_flags & WRITE_EXACT != 0 {
            if self.server_version.unwrap_or(0) < 17 {
                return Err(Error::Server(Status::Invalid));
            }
            EXACT
        } else {
            0
        };
        check_lengths(series, one, ts, col.len())?;
        if let Some(v) = col.valid
            && v.len() != col.len()
        {
            return Err(Error::InvalidArgument(format!(
                "validity bitmap of {} bits for {} values",
                v.len(),
                col.len()
            )));
        }
        let n = ts.len();
        let packed = n > 0 && self.packing();
        let flags = IDEMP | exact_flag | if col.valid.is_some() { VALID } else { 0 } | if packed { PACKED } else { 0 };
        let mut off = 0;
        loop {
            // INSERT_VALUE_ROWS is a multiple of 8, so each frame's bitmap starts on a byte
            let m = (n - off).min(INSERT_VALUE_ROWS);
            if self.refused.is_some() {
                self.drain()?;
            }
            if self.pending >= MAX_PIPELINE {
                self.collect_ack()?;
                if self.refused.is_some() {
                    self.drain()?;
                }
            }
            if self.retry.is_some()
                && self.pending > 0
                && (self.kept.len() >= KEEP_FRAMES || self.kept_bytes_total() >= KEEP_BYTES)
            {
                self.drain()?;
            }
            let seq = self.take_seq();
            self.req_begin(Op::InsertValues)
                .u32(m as u32)
                .u8(col.value_type().code())
                .u8(flags)
                .u16(0)
                .u64(series.map_or(one, |_| MANY_SERIES))
                .u64(seq)
                .u32(0)
                .u32(0);
            if packed {
                let p = match &mut self.packer {
                    Some(p) => p,
                    p @ None => p.insert(Packer {
                        zc: zstd::bulk::Compressor::new(self.level)?,
                        level: self.level,
                        raw: Vec::new(),
                        z: Vec::new(),
                    }),
                };
                if p.level != self.level {
                    p.zc.set_compression_level(self.level)?;
                    p.level = self.level;
                }
                p.raw.clear();
                let valid = col.valid.map(Bitmap::as_bytes);
                pack::reshape(ts, col.values, valid, series, off, off + m, &mut p.raw);
                debug_assert!(p.raw.len() <= pack::raw_bound(m, col.value_type(), valid.is_some(), series.is_some()));
                p.z.clear();
                p.z.reserve(zstd::zstd_safe::compress_bound(p.raw.len()));
                p.zc.compress_to_buffer(&p.raw, &mut p.z)?;
                self.req.u32(p.raw.len() as u32).bytes(&p.z);
                p.shrink();
            } else {
                self.req.i64s(&ts[off..off + m]);
                col.values.put(self.req.raw(), off, off + m);
                if let Some(v) = col.valid {
                    self.req.bytes(&v.as_bytes()[off / 8..(off + m).div_ceil(8)]);
                }
                if let Some(s) = series {
                    self.req.align8().sids(&s[off..off + m]);
                }
            }
            self.send_insert()?;
            off += m;
            if off >= n {
                return Ok(());
            }
        }
    }

    fn send_insert(&mut self) -> Result<()> {
        let sent = self.send();
        if self.req_kept_id.is_none() {
            self.req.shrink();
        }
        sent?;
        self.pending += 1;
        Ok(())
    }

    /// Reads one pipelined acknowledgement. A refused one (UNAVAILABLE, MOVED) that can go again is remembered
    /// (`drain` sends it and everything after it again, in order); any other error status is kept for `wait`.
    fn collect_ack(&mut self) -> Result<()> {
        let id = self.reply_id;
        let st = self.read_frame_raw()?;
        self.reply_id = self.reply_id.wrapping_add(1);
        self.pending -= 1;
        let is_kept = self.req_kept_id == Some(id) || self.kept.iter().any(|k| k.id == id);
        if retryable(st) && self.retry.is_some() && is_kept {
            if self.refused.is_none() {
                self.refused = Some(id);
                self.refused_err = self.err.clone();
            }
        } else if st != 0 && self.pending_status == 0 {
            self.pending_status = st;
        }
        Ok(())
    }

    /// Reads every pending acknowledgement; frames the server refused before doing anything are sent again, in
    /// order from the first refused one (also those acknowledged after it: a later frame of the same series must
    /// not be overtaken by the earlier one's resend), after what the refusal says, within the time budget.
    fn drain(&mut self) -> Result<()> {
        let (mut deadline, mut moved_tries) = (None, 0u32);
        loop {
            while self.pending > 0 {
                self.collect_ack()?;
            }
            let Some(first) = self.refused.take() else { break };
            let e = std::mem::take(&mut self.refused_err);
            if !self.retry_step(&e, &mut deadline, &mut moved_tries) {
                if self.pending_status == 0 {
                    self.pending_status = e.status;
                }
                break;
            }
            self.reply_id = first;
            if self.kept.is_empty() && self.req_kept_id == Some(first) {
                self.write_req_kept()?;
                self.pending += 1;
            } else {
                self.promote_req_kept();
                let from = self.kept.iter().position(|k| k.id == first).unwrap_or(0);
                for i in from..self.kept.len() {
                    self.write_kept(i)?;
                    self.pending += 1;
                }
            }
        }
        self.trim();
        Ok(())
    }

    fn wait_inner(&mut self) -> Result<()> {
        self.drain()?;
        status_result(std::mem::take(&mut self.pending_status))
    }

    // ------------------------------------------------------------ queries

    /// Returns the rows of a float32 `series` in `range`, as two columns.
    ///
    /// `range` is any range of ms timestamps: `t0..t1` is `[t0, t1)`, `..` is
    /// everything. `opts` sets the order and a limit. Nulls read as NaN; use
    /// [`query_rows`](Client::query_rows) for other types and nulls.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] if the series is not float32; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls. An unknown series
    /// has no rows.
    ///
    /// ```no_run
    /// use tsdb_client::{Client, QueryOpts};
    ///
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let id = c.series("tank.level_bar")?;
    /// let newest = c.query_points(id, .., QueryOpts::desc().limit(10))?;
    /// for (ts, v) in newest.iter() {
    ///     println!("{ts} {v}");
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_points(&mut self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Points> {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let mut p = Points::default();
            c.raw_stream(series, start, end, opts, |ts, v| {
                extend_i64s(&mut p.ts, ts);
                Native::extend(&mut p.values, v);
                ControlFlow::Continue(())
            })?;
            Ok(p)
        })
    }

    /// Streams the rows of a float32 `series` in `range` to `f`, a chunk (up to
    /// 16384 rows) at a time, without collecting them all.
    ///
    /// Return [`ControlFlow::Break`] from `f` to stop early; the rest of the
    /// answer is then read and dropped, since a query cannot be cancelled.
    ///
    /// # Errors
    ///
    /// As [`query_points`](Client::query_points).
    pub fn query_raw<F>(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        opts: QueryOpts,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[i64], &[Value]) -> ControlFlow<()>,
    {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let (mut ts, mut vs) = (Vec::new(), Vec::new());
            c.raw_stream(series, start, end, opts, |tb, vb| {
                ts.clear();
                vs.clear();
                extend_i64s(&mut ts, tb);
                Native::extend(&mut vs, vb);
                f(&ts, &vs)
            })
        })
    }

    /// Sends a QUERY_RAW and passes the timestamp and value bytes of each chunk to `sink`.
    fn raw_stream<F>(&mut self, series: SeriesId, start: i64, end: i64, opts: QueryOpts, mut sink: F) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    {
        self.wait_inner()?;
        let Some(limit) = opts.wire_limit() else {
            return Ok(());
        };
        self.check_v18(&opts, 0)?;
        self.send_range_query(Op::QueryRaw, series, start, end, &opts, limit)?;
        let (mut status, mut stopped) = (0, false);
        loop {
            let st = self.read_frame()?;
            if status == 0 {
                status = st;
            }
            let mut r = Cursor::new(&self.body);
            let last = r.u8()? != 0;
            let n = r.u32()? as usize;
            if !r.holds(n, 12, 0) {
                return Err(Error::Protocol(format!("raw chunk of {n} rows has {} bytes", r.remaining())));
            }
            if n > 0 && !stopped {
                let cols = r.take(r.remaining())?;
                let (ts, vs) = cols.split_at(n * 8);
                stopped = sink(ts, vs).is_break();
            }
            if last {
                break;
            }
        }
        self.reply_id = self.reply_id.wrapping_add(1);
        status_result(status)
    }

    /// Returns the rows of `series` (any type, with nulls) in `range`, in
    /// `opts.order`, at most `opts.limit` of them.
    ///
    /// An unknown series has no rows (and reads as float32).
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    ///
    /// ```no_run
    /// use tsdb_client::{Client, QueryOpts};
    ///
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let id = c.series_lookup("pump7.starts")?;
    /// let rows = c.query_rows(id, .., QueryOpts::asc())?;
    /// for (ts, v) in rows.ts.iter().zip(rows.values.iter::<i64>().unwrap()) {
    ///     println!("{ts} {v:?}"); // None for a null
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_rows(&mut self, series: SeriesId, range: impl RangeBounds<i64>, opts: QueryOpts) -> Result<Rows> {
        let (start, end) = bounds(&range);
        self.run_read(|c| c.rows_stream(series, start, end, opts, RowsOp::Values))
    }

    /// LTTB downsampling: at most `threshold` points of `series` in
    /// `range` that keep the shape of its line (the first and last always), with their
    /// stored values. `opts` returns them newest first or only the first `limit` of them in
    /// that order; the choice of points does not change.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a threshold below 3 and for a state series.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, QueryOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// let chart = c.query_lttb(id, .., 1000, QueryOpts::asc())?; // 1000 points for a chart
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_lttb(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        threshold: u64,
        opts: QueryOpts,
    ) -> Result<Rows> {
        let (start, end) = bounds(&range);
        self.run_read(|c| c.rows_stream(series, start, end, opts, RowsOp::Lttb(threshold)))
    }

    /// The value of `series` at each time `range.start`, `+ step_ms`, ... below the end (step 0: at the start alone),
    /// made from the readings around it (protocol version 18; tsdb.h, `tsdb_query_resample`, has the rules).
    ///
    /// It rebuilds a regular series from one stored on change, and puts series of different rates on one time axis.
    /// Every time is returned, with a null where there is no value. Previous and nearest give values of the series' type,
    /// the other methods float64.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative step, an open range start, a bool or state series with a method that computes,
    /// and a server older than protocol version 18; [`Status::TooManyBuckets`] for more than 4 Mi times.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, ResampleMethod, ResampleOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// // a value per minute, null where the readings are more than ten minutes apart
    /// let o = ResampleOpts::new(ResampleMethod::Linear).max_gap(600_000);
    /// let grid = c.query_resample(id, 1_700_000_000_000..1_700_003_600_000, 60_000, o)?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_resample(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        step_ms: i64,
        opts: ResampleOpts,
    ) -> Result<Rows> {
        let (start, end) = bounds(&range);
        self.run_read(|c| c.rows_stream(series, start, end, opts.query_opts(), RowsOp::Resample(step_ms, opts)))
    }

    /// Refuses what a server before version 18 does not know: a filter, and the first and last values.
    fn check_v18(&self, opts: &QueryOpts, fields: u8) -> Result<()> {
        if (opts.filter.is_some() || fields & QFIELDS_FIRST_LAST != 0) && self.server_version() < 18 {
            return Err(Error::Server(Status::Invalid));
        }
        Ok(())
    }

    /// The rows of QUERY_VALUES, QUERY_LTTB or QUERY_RESAMPLE.
    fn rows_stream(&mut self, series: SeriesId, start: i64, end: i64, opts: QueryOpts, op: RowsOp) -> Result<Rows> {
        {
            let c = self;
            let mut rows = Rows { ts: Vec::new(), values: Column::empty(ValueType::Float32) };
            let mut first = true;
            c.chunk_stream(series, start, end, opts, op, |chunk| {
                let col = &mut rows.values;
                if first {
                    *col = Column::empty(chunk.ty);
                    first = false;
                } else if chunk.ty != col.value_type() {
                    return Err(Error::Protocol(format!("chunk of {} in a {} series", chunk.ty, col.value_type())));
                }
                let before = rows.ts.len();
                extend_i64s(&mut rows.ts, chunk.ts);
                col.values.extend_wire(chunk.values);
                match (chunk.valid, &mut col.valid) {
                    (Some(bits), valid) => {
                        valid.get_or_insert_with(|| Bitmap::all_valid(before)).extend_from_wire(bits, chunk.n)
                    }
                    (None, Some(valid)) => valid.extend_valid(chunk.n),
                    (None, None) => {}
                }
                Ok(ControlFlow::Continue(()))
            })?;
            Ok(rows)
        }
    }

    /// Streams the rows of `series` (any type, with nulls) in `range` to `f`, a
    /// chunk of up to 16384 rows at a time.
    ///
    /// A chunk's [`Column`] has a validity bitmap only if the chunk has nulls.
    /// Return [`ControlFlow::Break`] to stop early, as with
    /// [`query_raw`](Client::query_raw).
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn query_values<F>(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        opts: QueryOpts,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[i64], &Column) -> ControlFlow<()>,
    {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let (mut ts, mut col) = (Vec::new(), Column::empty(ValueType::Float32));
            c.values_stream(series, start, end, opts, |chunk| {
                if chunk.n == 0 {
                    return Ok(ControlFlow::Continue(()));
                }
                ts.clear();
                extend_i64s(&mut ts, chunk.ts);
                if col.value_type() == chunk.ty {
                    col.clear();
                } else {
                    col = Column::empty(chunk.ty);
                }
                col.values.extend_wire(chunk.values);
                col.valid = chunk.valid.map(|b| {
                    let mut v = Bitmap::default();
                    v.extend_from_wire(b, chunk.n);
                    v
                });
                Ok(f(&ts, &col))
            })
        })
    }

    /// Sends a QUERY_VALUES and passes every chunk, empty ones included (they
    /// still carry the type), to `sink` until it breaks. A limit of `Some(0)`
    /// asks for one row and passes none, so the type still arrives.
    fn values_stream<F>(&mut self, series: SeriesId, start: i64, end: i64, opts: QueryOpts, sink: F) -> Result<()>
    where
        F: FnMut(Chunk<'_>) -> Result<ControlFlow<()>>,
    {
        self.chunk_stream(series, start, end, opts, RowsOp::Values, sink)
    }

    /// The chunks of QUERY_VALUES, QUERY_LTTB or QUERY_RESAMPLE to `sink` as [`values_stream`](Client::values_stream).
    fn chunk_stream<F>(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        opts: QueryOpts,
        op: RowsOp,
        mut sink: F,
    ) -> Result<()>
    where
        F: FnMut(Chunk<'_>) -> Result<ControlFlow<()>>,
    {
        self.wait_inner()?;
        let (limit, mut stopped) = match opts.wire_limit() {
            Some(l) => (l, false),
            None => (1, true),
        };
        self.check_v18(&opts, 0)?;
        match op {
            RowsOp::Values => self.send_range_query(Op::QueryValues, series, start, end, &opts, limit)?,
            RowsOp::Resample(step, o) => {
                if self.server_version() < 18 {
                    return Err(Error::Server(Status::Invalid));
                }
                let q = resample_req(series, start, end, step, &o, limit);
                self.req_begin(Op::QueryResample).bytes(&q);
                self.send()?;
            }
            RowsOp::Lttb(t) => {
                // order and limit only when they change something: the 32-byte form is the shortest
                let f = self.req_begin(Op::QueryLttb).u64(series).i64(start).i64(end).u64(t);
                if opts.order == Order::Desc || opts.limit.is_some() || opts.filter.is_some() {
                    f.u8((opts.order == Order::Desc) as u8).u64(limit);
                }
                if let Some(v) = opts.filter {
                    f.bytes(&v.wire());
                }
                self.send()?;
            }
        }
        let mut status = 0;
        let mut first = true;
        loop {
            let st = self.read_frame()?;
            if status == 0 {
                status = st;
            }
            let mut r = Cursor::new(&self.body);
            let h = r.take(VALUES_CHUNK_HEADER)?;
            let last = h[0] != 0;
            let ty = ValueType::from_code(h[1]).ok_or_else(|| Error::Protocol(format!("value type {}", h[1])))?;
            let n = u32::from_le_bytes(h[4..8].try_into().expect("4 bytes")) as usize;
            let valid = if h[2] & VALID != 0 { n.div_ceil(8) } else { 0 };
            if !r.holds(n, 8 + ty.wire_width(), valid) {
                return Err(Error::Protocol(format!("values chunk of {n} rows has {} bytes", r.remaining())));
            }
            if !stopped || first {
                let ts = r.take(n * 8)?;
                let values = r.take(n * ty.wire_width())?;
                let bits = (valid > 0).then(|| r.take(valid)).transpose()?;
                let chunk = if stopped {
                    Chunk { ty, n: 0, ts: &[], values: &[], valid: None }
                } else {
                    Chunk { ty, n, ts, values, valid: bits }
                };
                stopped |= sink(chunk)?.is_break();
                first = false;
            }
            if last {
                break;
            }
        }
        self.reply_id = self.reply_id.wrapping_add(1);
        status_result(status)
    }

    fn send_range_query(
        &mut self,
        op: Op,
        series: SeriesId,
        start: i64,
        end: i64,
        opts: &QueryOpts,
        limit: u64,
    ) -> Result<()> {
        let f = self.req_begin(op).u64(series).i64(start).i64(end).u8((opts.order == Order::Desc) as u8).u64(limit);
        if let Some(v) = opts.filter {
            f.bytes(&v.wire());
        }
        self.send()
    }

    /// Aggregates `series` over `range` into buckets of `interval_ms`, aligned to
    /// the epoch (UTC); 0 gives one bucket for the whole range.
    ///
    /// Only non-empty buckets are returned, oldest first.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative interval,
    /// [`Status::TooManyBuckets`] if the range holds too many buckets; [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    ///
    /// ```no_run
    /// # let mut c = tsdb_client::Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// for b in c.query_agg(id, 1_700_000_000_000..1_700_086_400_000, 3_600_000)? {
    ///     println!("{} count {} avg {}", b.start, b.count, b.avg());
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_agg(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
    ) -> Result<Vec<Bucket>> {
        self.query_agg_ex(series, range, interval_ms, QueryOpts::asc())
    }

    /// As [`query_agg`](Client::query_agg), in `opts.order` and at most
    /// `opts.limit` buckets (QUERY_BUCKETS, which every server version takes).
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, QueryOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// let last_hour = c.query_agg_ex(id, .., 3_600_000, QueryOpts::desc().limit(1))?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_agg_ex(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        self.run_read(|c| c.buckets(series, start, end, interval_ms, None, opts))
    }

    /// Aggregates `series` over `range` by calendar periods, such as days in a
    /// time zone, in `opts.order`, at most `opts.limit` buckets. `group` `None`
    /// gives one bucket for the whole range.
    ///
    /// In UTC the server does the grouping. For another zone the client computes
    /// where the local periods begin ([`calendar_bounds`](crate::calendar_bounds),
    /// over the first to the last row in the range) and sends those instants
    /// ([`query_bounds`](Client::query_bounds)). A bucket's `start` is the UTC
    /// instant its period begins.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an unknown time zone (even on a series
    /// without rows); [`Status::TooManyBuckets`] if the range holds too many
    /// periods (more than one request carries); [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    ///
    /// ```no_run
    /// use tsdb_client::{Client, Group, QueryOpts, Unit};
    ///
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let id = c.series("pump7.flow")?;
    /// let days = Group::new(Unit::Day).timezone("Europe/Oslo");
    /// for b in c.query_group(id, .., Some(&days), QueryOpts::asc())? {
    ///     println!("{} {}", b.start, b.sum); // 23:00 or 22:00 UTC: midnight in Oslo
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_group(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = bounds(&range);
        self.run_read(|c| match group {
            Some(g) if g.timezone.as_deref().is_some_and(|z| z != "UTC") => {
                if !c.group_local(series, start, end, g, opts, 0)? {
                    return Ok(Vec::new());
                }
                c.read_buckets()
            }
            // UTC, or no group: the server does the grouping
            _ => c.buckets(series, start, end, 0, group, opts),
        })
    }

    /// Calendar groups in a time zone: their UTC
    /// bounds, computed over the rows there are (an open range would be
    /// millennia of periods), go out in QUERY_BOUNDS.
    /// The reply is left in `self.body`; `false`: there is none (no rows, or a limit of 0).
    fn group_local(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        g: &Group,
        opts: QueryOpts,
        fields: u8,
    ) -> Result<bool> {
        let zone = g.timezone.as_deref().unwrap_or("");
        calendar::zone(zone)?; // an unknown zone is an error even for a series without rows
        self.check_v18(&opts, fields)?; // and so is an older server
        let Some(_) = opts.wire_limit() else {
            self.wait_inner()?;
            return Ok(false);
        };
        let (Some(first), Some(last)) =
            (self.edge_ts(series, start, end, Order::Asc)?, self.edge_ts(series, start, end, Order::Desc)?)
        else {
            // the server has not seen the filter: one that the series' type refuses is refused here too, as with rows
            if opts.filter.is_some() {
                let o = QueryOpts { limit: Some(1), filter: opts.filter, ..QueryOpts::default() };
                self.values_stream(series, start, end, o, |_| Ok(ControlFlow::Break(())))?;
            }
            return Ok(false);
        };
        let b = calendar::calendar_bounds(zone, g.unit, g.count, first..last.saturating_add(1))?;
        fits_request(&b, (MAX_FRAME - 64) / 8)?;
        self.bounds_send(series, start, end, &b, opts, fields)
    }

    /// The timestamp of the first (`Asc`) or last (`Desc`) row of `series` in `[start, end)`.
    fn edge_ts(&mut self, series: SeriesId, start: i64, end: i64, order: Order) -> Result<Option<i64>> {
        let mut ts = None;
        self.values_stream(series, start, end, QueryOpts { order, limit: Some(1), ..QueryOpts::default() }, |chunk| {
            if chunk.n > 0 {
                ts = Some(i64::from_le_bytes(chunk.ts[..8].try_into().expect("8 bytes")));
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(ts)
    }

    /// Aggregates `series` over `range` into buckets with the given bounds:
    /// bucket `i` holds the rows from `bounds[i]` up to `bounds[i + 1]`, the
    /// last one up to the end of `range`. Rows before `bounds[0]` belong to
    /// no bucket. Only non-empty buckets are returned, in `opts.order`, at
    /// most `opts.limit` of them; a bucket's `start` is its bound.
    ///
    /// This is how calendar periods in a time zone reach a server, which
    /// knows UTC only: [`calendar_bounds`](crate::calendar_bounds) computes
    /// them, and [`query_group`](Client::query_group) does both steps.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `bounds` is empty, does not strictly
    /// increase, or has more than 32 Mi entries (the largest request).
    ///
    /// ```no_run
    /// use tsdb_client::{Client, QueryOpts, Unit, calendar_bounds};
    ///
    /// let mut c = Client::connect("127.0.0.1:7070")?;
    /// let id = c.series("pump7.flow")?;
    /// let (t0, t1) = (1_711_756_800_000, 1_711_929_600_000);
    /// let days = calendar_bounds("Europe/Oslo", Unit::Day, 1, t0..t1)?;
    /// for b in c.query_bounds(id, t0..t1, &days, QueryOpts::asc())? {
    ///     println!("{} {} {}", b.start, b.count, b.avg());
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_bounds(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        let (start, end) = self::bounds(&range);
        self.run_read(
            |c| if c.bounds_send(series, start, end, bounds, opts, 0)? { c.read_buckets() } else { Ok(Vec::new()) },
        )
    }

    /// QUERY_BOUNDS; the reply is left in `self.body`, `false` when there is none (a limit of 0).
    /// The fields byte goes out only when it asks for something: without it the request is the one
    /// every server version takes.
    fn bounds_send(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        b: &[i64],
        opts: QueryOpts,
        mut fields: u8,
    ) -> Result<bool> {
        check_bounds(b)?;
        if opts.approximate {
            if self.server_version() < 17 {
                return Err(Error::Server(Status::Invalid));
            }
            fields |= QFIELDS_APPROX;
        }
        self.check_v18(&opts, fields)?;
        let Some(limit) = opts.wire_limit() else {
            self.wait_inner()?;
            return Ok(false);
        };
        self.request(Op::QueryBounds, |f| {
            f.u64(series)
                .i64(start)
                .i64(end)
                .u8((opts.order == Order::Desc) as u8)
                .u64(limit)
                .u32(b.len() as u32)
                .i64s(b);
            put_fields(f.raw(), fields, &opts);
        })?;
        self.req.shrink();
        Ok(true)
    }

    /// QUERY_BUCKETS: fixed intervals (no group) or calendar groups.
    fn buckets(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        interval: i64,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<Bucket>> {
        if self.buckets_send(series, start, end, interval, group, opts, 0)? {
            self.read_buckets()
        } else {
            Ok(Vec::new())
        }
    }

    /// QUERY_BUCKETS with a fields byte; the reply is left in `self.body`, `false` when there is
    /// none (a limit of 0). The byte goes out only when it asks for something.
    #[allow(clippy::too_many_arguments)]
    fn buckets_send(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        interval: i64,
        group: Option<&Group>,
        opts: QueryOpts,
        mut fields: u8,
    ) -> Result<bool> {
        if opts.approximate {
            if self.server_version() < 17 {
                return Err(Error::Server(Status::Invalid));
            }
            fields |= QFIELDS_APPROX;
        }
        self.check_v18(&opts, fields)?;
        let tz = wire_str("time zone", group.and_then(|g| g.timezone.as_deref()).unwrap_or(""), true)?;
        let Some(limit) = opts.wire_limit() else {
            self.wait_inner()?;
            return Ok(false);
        };
        self.request(Op::QueryBuckets, |f| {
            f.u64(series)
                .i64(start)
                .i64(end)
                .i64(interval)
                .u8(group.map_or(0, |g| g.unit as u8))
                .u32(group.map_or(0, |g| g.count))
                .u8((opts.order == Order::Desc) as u8)
                .u64(limit)
                .u16(tz.len() as u16)
                .bytes(tz);
            put_fields(f.raw(), fields, &opts);
        })?;
        Ok(true)
    }

    /// A QUERY_BUCKETS or QUERY_BOUNDS reply.
    fn read_buckets(&self) -> Result<Vec<Bucket>> {
        parse_buckets(&self.body)
    }

    /// A QUERY_BUCKETS or QUERY_BOUNDS reply with the spread.
    fn read_spread(&self) -> Result<Vec<SpreadBucket>> {
        parse_spread(&self.body)
    }

    // ------------------------------------------------------------- spread

    /// The spread of `series` over `range` in buckets of `interval_ms` (0: one
    /// bucket): count, sum, min and max as [`query_agg_ex`](Client::query_agg_ex),
    /// and the range, variances and standard deviations of the known values.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative interval; otherwise as `query_agg`.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, QueryOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// for b in c.query_spread(id, .., 3_600_000, QueryOpts::asc())? {
    ///     println!("{} mean {} stddev {}", b.bucket.start, b.bucket.avg(), b.stddev_samp);
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_spread(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        self.run_read(|c| {
            if c.buckets_send(series, start, end, interval_ms, None, opts, SPREAD)? {
                c.read_spread()
            } else {
                Ok(Vec::new())
            }
        })
    }

    /// The spread by calendar periods, as [`query_group`](Client::query_group): the client
    /// turns periods in a time zone other than UTC into bounds.
    pub fn query_spread_group(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let sent = match group {
                Some(g) if g.timezone.as_deref().is_some_and(|z| z != "UTC") => {
                    c.group_local(series, start, end, g, opts, SPREAD)?
                }
                _ => c.buckets_send(series, start, end, 0, group, opts, SPREAD)?,
            };
            if sent { c.read_spread() } else { Ok(Vec::new()) }
        })
    }

    /// The spread in buckets with the given bounds, as [`query_bounds`](Client::query_bounds).
    pub fn query_spread_bounds(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<SpreadBucket>> {
        let (start, end) = self::bounds(&range);
        self.run_read(|c| {
            if c.bounds_send(series, start, end, bounds, opts, SPREAD)? { c.read_spread() } else { Ok(Vec::new()) }
        })
    }

    // ------------------------------------------------- first and last value

    /// The first and last value of `series` in buckets of `interval_ms` (0: one bucket) over `range`, with the
    /// aggregates of [`query_agg_ex`](Client::query_agg_ex): candles, and the change of a meter
    /// ([`FirstLastBucket::delta`]). Needs a server of protocol version 18.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative interval and an older server; otherwise as `query_agg`.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, QueryOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// for b in c.query_first_last(id, .., 3_600_000, QueryOpts::asc())? {
    ///     println!("{} {} {} {} {}", b.bucket.start, b.first, b.bucket.max, b.bucket.min, b.last);
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_first_last(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        self.run_read(|c| {
            if c.buckets_send(series, start, end, interval_ms, None, opts, QFIELDS_FIRST_LAST)? {
                parse_first_last(&c.body)
            } else {
                Ok(Vec::new())
            }
        })
    }

    /// The first and last values by calendar periods, as [`query_group`](Client::query_group): the client turns periods
    /// in a time zone other than UTC into bounds.
    pub fn query_first_last_group(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let sent = match group {
                Some(g) if g.timezone.as_deref().is_some_and(|z| z != "UTC") => {
                    c.group_local(series, start, end, g, opts, QFIELDS_FIRST_LAST)?
                }
                _ => c.buckets_send(series, start, end, 0, group, opts, QFIELDS_FIRST_LAST)?,
            };
            if sent { parse_first_last(&c.body) } else { Ok(Vec::new()) }
        })
    }

    /// The first and last values in buckets with the given bounds, as [`query_bounds`](Client::query_bounds).
    pub fn query_first_last_bounds(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: QueryOpts,
    ) -> Result<Vec<FirstLastBucket>> {
        let (start, end) = self::bounds(&range);
        self.run_read(|c| {
            if c.bounds_send(series, start, end, bounds, opts, QFIELDS_FIRST_LAST)? {
                parse_first_last(&c.body)
            } else {
                Ok(Vec::new())
            }
        })
    }

    // ------------------------------------------------ time-weighted averages

    /// Time-weighted averages of `series` over `range` in buckets of `interval_ms`
    /// (0: one bucket), with the method, staleness limit, order and limit of
    /// `opts` (tsdb.h, `tsdb_query_twa`, has the rules).
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative interval and for a state series.
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, TwaOpts};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let id = 1;
    /// for b in c.query_twa(id, 0..86_400_000, 3_600_000, TwaOpts::step().max_gap(600_000))? {
    ///     println!("{} {} over {} ms", b.start, b.twa, b.covered_ms);
    /// }
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn query_twa(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        interval_ms: i64,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = bounds(&range);
        if interval_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        self.run_read(|c| c.twa_req(series, start, end, interval_ms, 0, 0, &[], opts))
    }

    /// Time-weighted averages by calendar periods (`None`: one bucket). Periods in a time
    /// zone other than UTC become bounds here, over the range, or over the rows there are
    /// where the range is open.
    pub fn query_twa_group(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        group: Option<&Group>,
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = bounds(&range);
        self.run_read(|c| {
            let Some(g) = group else {
                return c.twa_req(series, start, end, 0, 0, 0, &[], opts);
            };
            let zone = match g.timezone.as_deref() {
                None | Some("UTC") => return c.twa_req(series, start, end, 0, g.unit as u8, g.count, &[], opts),
                Some(z) => z,
            };
            calendar::zone(zone)?;
            if opts.query_opts().wire_limit().is_none() {
                // a limit of 0 asks for nothing: no reads for the edges either (as query_group and the multi form)
                c.wait_inner()?;
                return Ok(Vec::new());
            }
            let (mut lo, mut hi) = (start, if end == i64::MAX { i64::MIN } else { end - 1 });
            if start == i64::MIN {
                match c.edge_ts(series, start, end, Order::Asc)? {
                    Some(t) => lo = t,
                    None => return Ok(Vec::new()),
                }
            }
            if end == i64::MAX {
                match c.edge_ts(series, start, end, Order::Desc)? {
                    Some(t) => hi = t,
                    None => return Ok(Vec::new()),
                }
            }
            if lo > hi {
                return Ok(Vec::new());
            }
            let b = calendar::calendar_bounds(zone, g.unit, g.count, lo..hi.saturating_add(1))?;
            fits_request(&b, (MAX_FRAME - 64 - TWA_HEADER) / 8)?;
            check_bounds(&b)?;
            c.twa_req(series, start, end, 0, 0, 0, &b, opts)
        })
    }

    /// Time-weighted averages in buckets with the given bounds: segments before `bounds[0]`
    /// do not count, the last bucket ends at the end of the range.
    pub fn query_twa_bounds(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        bounds: &[i64],
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        let (start, end) = self::bounds(&range);
        check_bounds(bounds)?;
        self.run_read(|c| c.twa_req(series, start, end, 0, 0, 0, bounds, opts))
    }

    /// QUERY_TWA.
    #[allow(clippy::too_many_arguments)]
    fn twa_req(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        interval: i64,
        unit: u8,
        count: u32,
        b: &[i64],
        opts: TwaOpts,
    ) -> Result<Vec<TwaBucket>> {
        if b.len() > (MAX_FRAME - 64 - TWA_HEADER) / 8 {
            return Err(Error::InvalidArgument(format!("{} bucket bounds", b.len())));
        }
        if opts.approximate && self.server_version() < 17 {
            return Err(Error::Server(Status::Invalid));
        }
        self.wait_inner()?;
        let Some(limit) = opts.query_opts().wire_limit() else {
            return Ok(Vec::new());
        };
        self.request(Op::QueryTwa, |f| {
            f.u64(series)
                .i64(start)
                .i64(end)
                .u8(opts.method as u8)
                .u8((opts.order == Order::Desc) as u8)
                .u8(unit)
                .u8(if opts.approximate { TWA_F_APPROX } else { 0 })
                .i64(opts.max_gap_ms)
                .u64(limit)
                .i64(interval)
                .u32(count)
                .u32(b.len() as u32)
                .i64s(b);
        })?;
        self.req.shrink();
        parse_twa(&self.body)
    }

    // ------------------------------------------------ deletes and retention

    /// Deletes the rows of a series in `range`.
    ///
    /// A delete is a write like any other: a row of the range inserted after it returned is
    /// kept, one acknowledged before it started is gone. Queries stop returning the rows at once,
    /// merges remove them from disk later.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if
    /// the reply makes no sense; after either the client refuses further calls.
    ///
    /// ```no_run
    /// # use tsdb_client::Client;
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let (id, t0) = (1, 1_700_000_000_000);
    /// c.delete_range(id, t0..t0 + 3_600_000)?; // one hour, its end excluded
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn delete_range(&mut self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<()> {
        let (start, end) = self::bounds(&range);
        self.run(|c| {
            let seq = c.take_seq();
            c.request(Op::DeleteRange, |f| {
                f.u64(series).i64(start).i64(end).u64(seq).u32(0).u32(0);
            })
        })
    }

    /// Replaces the rows of a series in `range` by `ts` and `values`, atomically:
    /// a reader sees either the old rows or the new ones. Every timestamp must lie in
    /// `range`; no rows make it a delete. The values are a column of the series' type, with nulls
    /// where its validity bitmap says so. It travels as one plain frame of at most 256 MiB.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if the lengths differ or the rows do not fit in one frame;
    /// [`Status::Invalid`] for a timestamp outside `range`, a column of another type than the
    /// series; otherwise as [`delete_range`](Client::delete_range).
    ///
    /// ```no_run
    /// # use tsdb_client::{Client, Column};
    /// # let mut c = Client::connect("127.0.0.1:7070")?;
    /// # let (id, t0) = (1, 1_700_000_000_000);
    /// c.replace_range(id, t0..t0 + 3000, &[t0, t0 + 2000], &Column::from_options([Some(1i64), None]))?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    pub fn replace_range<'a>(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
    ) -> Result<()> {
        self.replace_range_ex(series, range, ts, values, 0)
    }

    /// Replaces `[start, end)` with explicit write flags (`0` or [`WRITE_EXACT`]).
    pub fn replace_range_ex<'a>(
        &mut self,
        series: SeriesId,
        range: impl RangeBounds<i64>,
        ts: &[i64],
        values: impl Into<ColumnRef<'a>>,
        write_flags: u32,
    ) -> Result<()> {
        let (start, end) = self::bounds(&range);
        let col = values.into();
        self.run(|c| c.replace_req(series, start, end, ts, col, write_flags))
    }

    /// REPLACE_RANGE.
    fn replace_req(
        &mut self,
        series: SeriesId,
        start: i64,
        end: i64,
        ts: &[i64],
        col: ColumnRef<'_>,
        write_flags: u32,
    ) -> Result<()> {
        if write_flags & !WRITE_EXACT != 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let exact_flag = if write_flags & WRITE_EXACT != 0 {
            if self.server_version.unwrap_or(0) < 17 {
                return Err(Error::Server(Status::Invalid));
            }
            EXACT
        } else {
            0
        };
        let n = ts.len();
        check_lengths(None, series, ts, col.len())?;
        if let Some(v) = col.valid
            && v.len() != n
        {
            return Err(Error::InvalidArgument(format!("validity bitmap of {} bits for {n} values", v.len())));
        }
        let ty = col.value_type();
        let valid = if col.valid.is_some() { n.div_ceil(8) } else { 0 };
        if REPLACE_HEADER + IDEMP_HEADER + n * (8 + ty.wire_width()) + valid > MAX_FRAME - 16 {
            return Err(Error::InvalidArgument(format!("{n} rows do not fit in one request")));
        }
        let seq = self.take_seq();
        self.request(Op::ReplaceRange, |f| {
            f.u32(n as u32)
                .u8(ty.code())
                .u8(IDEMP | exact_flag | if col.valid.is_some() { VALID } else { 0 })
                .u16(0)
                .u64(series)
                .i64(start)
                .i64(end)
                .u64(seq)
                .u32(0)
                .u32(0)
                .i64s(ts);
            col.values.put(f.raw(), 0, n);
            if let Some(v) = col.valid {
                f.bytes(&v.as_bytes()[..valid]);
            }
        })
    }

    // ---------------------------------------------------------------- lossy (protocol 17)

    pub(crate) fn server_version(&self) -> u32 {
        self.server_version.unwrap_or(0)
    }

    fn require_v17(&mut self) -> Result<()> {
        if self.server_version.unwrap_or(0) < 17 {
            return Err(Error::Server(Status::Invalid));
        }
        Ok(())
    }

    fn write_lossy_rec(f: &mut FrameBuf, cfg: &LossyConfig) -> Result<()> {
        if cfg.exp < i8::MIN as i32 || cfg.exp > i8::MAX as i32 {
            return Err(Error::Server(Status::Invalid));
        }
        let is_flt = matches!(cfg.mode, LossyMode::Deadband | LossyMode::SwingDoor);
        let band = if cfg.mode == LossyMode::Bound || is_flt { cfg.band } else { 0.0 };
        if cfg.mode == LossyMode::Bound && (!band.is_finite() || band <= 0.0) {
            return Err(Error::Server(Status::Invalid));
        }
        if is_flt {
            if cfg.exp != 0 || cfg.max_gap_ms < 0 || !band.is_finite() || band < 0.0 {
                return Err(Error::Server(Status::Invalid));
            }
            if band == 0.0 && band.to_bits() != 0 {
                return Err(Error::Server(Status::Invalid));
            }
        } else if cfg.max_gap_ms != 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let mg = if is_flt { cfg.max_gap_ms } else { 0 };
        f.u8(cfg.mode as u8)
            .u8(cfg.exp as i8 as u8)
            .u16(0)
            .u32(0)
            .i64(cfg.from_ts)
            .u64(band.to_bits())
            .i64(mg);
        Ok(())
    }

    fn read_lossy_rec(r: &mut Cursor<'_>) -> Result<LossyConfig> {
        let mode_b = r.u8()?;
        let exp = r.u8()? as i8 as i32;
        let _r0 = r.u16()?;
        let _r1 = r.u32()?;
        let from_ts = r.i64()?;
        let band = r.f64()?;
        let max_gap_ms = r.i64()?;
        let mode = LossyMode::from_code(mode_b)
            .ok_or_else(|| Error::Protocol(format!("unknown lossy mode {mode_b}")))?;
        let is_flt = matches!(mode, LossyMode::Deadband | LossyMode::SwingDoor);
        if mode == LossyMode::Bound && (!band.is_finite() || band <= 0.0) {
            return Err(Error::Protocol("invalid lossy bound band".into()));
        }
        if is_flt && (exp != 0 || max_gap_ms < 0 || !band.is_finite() || band < 0.0) {
            return Err(Error::Protocol("invalid lossy filter params".into()));
        }
        if !is_flt && max_gap_ms != 0 {
            return Err(Error::Protocol("nonzero max_gap_ms on non-filter lossy mode".into()));
        }
        Ok(LossyConfig { mode, exp, band, from_ts, max_gap_ms })
    }

    /// Creates a series with opt-in error-bounded lossy compression (`SERIES_CREATE_LOSSY`, protocol 17).
    /// Standard series creation methods remain 100% lossless (`LossyMode::None`).
    pub fn create_lossy_series(
        &mut self,
        name: &str,
        value_type: ValueType,
        path: Option<&str>,
        flags: u32,
        lossy: &LossyConfig,
    ) -> Result<SeriesId> {
        self.create_lossy_series_history(name, value_type, path, flags, std::slice::from_ref(lossy))
    }

    /// Creates a series atomically with a full timestamp-ordered lossy history (`1..=64` entries).
    pub fn create_lossy_series_history(
        &mut self,
        name: &str,
        value_type: ValueType,
        path: Option<&str>,
        flags: u32,
        hist: &[LossyConfig],
    ) -> Result<SeriesId> {
        if name.is_empty()
            || name.len() > u16::MAX as usize
            || path.is_some_and(|p| p.len() > u16::MAX as usize)
            || flags > u8::MAX as u32
            || hist.is_empty()
            || hist.len() > LOSSY_HISTORY_MAX
        {
            return Err(Error::Server(Status::Invalid));
        }
        self.require_v17()?;
        let mut check = FrameBuf::default();
        for h in hist {
            Self::write_lossy_rec(&mut check, h)?;
        }
        let path_bytes = path.unwrap_or("").as_bytes();
        self.run(|c| {
            c.request(Op::SeriesCreateLossy, |f| {
                f.u8(value_type.code())
                    .u8(flags as u8)
                    .u16(name.len() as u16)
                    .bytes(name.as_bytes())
                    .u16(path_bytes.len() as u16)
                    .bytes(path_bytes)
                    .u32(hist.len() as u32)
                    .u32(0);
                for h in hist {
                    let _ = Self::write_lossy_rec(f, h);
                }
            })?;
            let mut r = Cursor::new(&c.body);
            let id = r.u64()?;
            end(&r)?;
            Ok(id)
        })
    }

    /// Changes an existing float series' lossy setting (`SERIES_LOSSY_SET`, protocol 17).
    /// Returns the durable effective `from_ts`.
    pub fn set_lossy(&mut self, series: SeriesId, lossy: &LossyConfig) -> Result<i64> {
        self.require_v17()?;
        // Pre-validate before sending.
        let mut check = FrameBuf::default();
        Self::write_lossy_rec(&mut check, lossy)?;
        self.run(|c| {
            c.request(Op::SeriesLossySet, |f| {
                f.u64(series);
                let _ = Self::write_lossy_rec(f, lossy);
            })?;
            let mut r = Cursor::new(&c.body);
            let eff = r.i64()?;
            end(&r)?;
            Ok(eff)
        })
    }

    /// Creates a float32/float64 series declaring a client-side deadband or swinging-door filter
    /// (`SERIES_CREATE_LOSSY`, protocol 17).
    pub fn create_series_filtered(
        &mut self,
        name: &str,
        value_type: ValueType,
        path: Option<&str>,
        flags: u32,
        filter: &FilterConfig,
    ) -> Result<SeriesId> {
        self.create_lossy_series(name, value_type, path, flags, &filter.to_lossy_config())
    }

    /// Declares a client-side deadband or swinging-door filter on an existing float series
    /// (`SERIES_LOSSY_SET` with `LOSSY_TS_NOW`, protocol 17). Returns the durable effective `from_ts`.
    pub fn declare_filter(&mut self, series: SeriesId, filter: &FilterConfig) -> Result<i64> {
        let cfg = filter.to_lossy_config().from_ts(LOSSY_TS_NOW);
        self.set_lossy(series, &cfg)
    }

    /// Filters a float32/float64 column through `filter` (optionally flushing the pending swinging-door
    /// sample at the end) and inserts the kept rows into `series`. Returns the number of kept rows sent.
    ///
    /// Filter state is only committed if the insert succeeds, so failed inserts can be retried cleanly
    /// without losing pending or anchor samples.
    pub fn insert_series_filtered<'a>(
        &mut self,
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

    /// Sends one `SERIES_LOSSY_SET_MULTI` frame (`<= LOSSY_MULTI_MAX`, already duplicate-checked).
    pub(crate) fn set_lossy_multi_frame(&mut self, series: &[SeriesId], lossy: &LossyConfig) -> Result<Vec<i64>> {
        self.require_v17()?;
        if series.is_empty() || series.len() > LOSSY_MULTI_MAX {
            return Err(Error::Server(Status::Invalid));
        }
        let mut rec = FrameBuf::default();
        Self::write_lossy_rec(&mut rec, lossy)?;
        let is_flt = matches!(lossy.mode, LossyMode::Deadband | LossyMode::SwingDoor);
        let band = if lossy.mode == LossyMode::Bound || is_flt { lossy.band } else { 0.0 };
        let mg = if is_flt { lossy.max_gap_ms } else { 0 };
        self.run(|c| {
            c.request(Op::SeriesLossySetMulti, |f| {
                f.u32(series.len() as u32)
                    .u8(lossy.mode as u8)
                    .u8(lossy.exp as i8 as u8)
                    .u16(0)
                    .i64(lossy.from_ts)
                    .u64(band.to_bits())
                    .i64(mg)
                    .sids(series);
            })?;
            if c.body.len() != series.len() * 8 {
                return Err(Error::Protocol(format!(
                    "SERIES_LOSSY_SET_MULTI reply of {} bytes for {} series",
                    c.body.len(),
                    series.len()
                )));
            }
            let mut r = Cursor::new(&c.body);
            let mut out = Vec::with_capacity(series.len());
            for _ in 0..series.len() {
                out.push(r.i64()?);
            }
            end(&r)?;
            Ok(out)
        })
    }

    /// Changes the lossy setting of `series` in list order (`SERIES_LOSSY_SET_MULTI`, protocol 17, W14).
    /// Rejects duplicate IDs across the full list before sending; splits lists over [`LOSSY_MULTI_MAX`]
    /// into per-frame requests, returning `Status::Partial` if a later frame fails cleanly after an earlier
    /// frame succeeded.
    pub fn set_lossy_multi(&mut self, series: &[SeriesId], lossy: &LossyConfig) -> Result<Vec<i64>> {
        self.require_v17()?;
        let mut check = FrameBuf::default();
        Self::write_lossy_rec(&mut check, lossy)?;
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
        let mut out = Vec::with_capacity(series.len());
        for chunk in series.chunks(LOSSY_MULTI_MAX) {
            match self.set_lossy_multi_frame(chunk, lossy) {
                Ok(mut v) => out.append(&mut v),
                Err(e) => {
                    if !out.is_empty() && !matches!(e, Error::Io(_) | Error::Protocol(_)) {
                        return Err(Error::Server(Status::Partial));
                    }
                    return Err(e);
                }
            }
        }
        Ok(out)
    }

    /// Reads a series' active (newest) lossy configuration (`SERIES_LOSSY_GET`, protocol 17).
    pub fn series_lossy(&mut self, series: SeriesId) -> Result<LossyConfig> {
        self.require_v17()?;
        self.run_read(|c| {
            c.request(Op::SeriesLossyGet, |f| {
                f.u64(series);
            })?;
            if c.body.len() != LOSSY_WIRE_REC {
                return Err(Error::Protocol(format!("SERIES_LOSSY_GET reply of {} bytes", c.body.len())));
            }
            let mut r = Cursor::new(&c.body);
            let cfg = Self::read_lossy_rec(&mut r)?;
            end(&r)?;
            Ok(cfg)
        })
    }

    /// Reads a series' full timestamp-ordered lossy setting history (`SERIES_LOSSY_HISTORY`, protocol 17).
    pub fn series_lossy_history(&mut self, series: SeriesId) -> Result<Vec<LossyConfig>> {
        self.require_v17()?;
        self.run_read(|c| {
            c.request(Op::SeriesLossyHistory, |f| {
                f.u64(series);
            })?;
            let mut r = Cursor::new(&c.body);
            let cnt = r.u32()? as usize;
            let _pad = r.u32()?;
            if cnt > LOSSY_HISTORY_MAX || c.body.len() != 8 + cnt * LOSSY_WIRE_REC {
                return Err(Error::Protocol(format!(
                    "SERIES_LOSSY_HISTORY count {cnt} for {} bytes",
                    c.body.len()
                )));
            }
            let mut out = Vec::with_capacity(cnt);
            for _ in 0..cnt {
                out.push(Self::read_lossy_rec(&mut r)?);
            }
            end(&r)?;
            Ok(out)
        })
    }

    /// Reads the conservative error bound for `series` over `range` (`SERIES_LOSSY_BOUND`, protocol 17).
    pub fn series_lossy_bound(&mut self, series: SeriesId, range: impl RangeBounds<i64>) -> Result<LossyBound> {
        self.require_v17()?;
        let (start, end_ts) = self::bounds(&range);
        self.run_read(|c| {
            c.request(Op::SeriesLossyBound, |f| {
                f.u64(series).i64(start).i64(end_ts);
            })?;
            let mut r = Cursor::new(&c.body);
            let max_abs_error = r.f64()?;
            let max_rel_error = r.f64()?;
            let flags = r.u32()?;
            let _pad = r.u32()?;
            end(&r)?;
            Ok(LossyBound { max_abs_error, max_rel_error, flags })
        })
    }

    /// Adds a rule-based lossy default (`LOSSY_RULE_ADD`, protocol 17).
    /// Pass `volume = LOSSY_RULE_ALL_VOLUMES` for all volumes (`0` targets the root volume).
    pub fn lossy_rule_add(
        &mut self,
        volume: u32,
        selector: &LossySelector,
        cfg: &LossyConfig,
        flags: u32,
    ) -> Result<u64> {
        self.require_v17()?;
        if (flags & !LOSSY_RULE_EXISTING) != 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let pat = selector.pattern().as_bytes();
        if pat.len() >= LOSSY_RULE_PAT_MAX || pat.contains(&0) {
            return Err(Error::Server(Status::Invalid));
        }
        let kind = selector.kind();
        let cfg = *cfg;
        let mut check = FrameBuf::default();
        Self::write_lossy_rec(&mut check, &cfg)?;
        self.run(|c| {
            c.request(Op::LossyRuleAdd, |f| {
                f.u32(volume).u32(kind).u32(flags).u16(pat.len() as u16).u16(0);
                let _ = Self::write_lossy_rec(f, &cfg);
                f.raw().extend_from_slice(pat);
            })?;
            let mut r = Cursor::new(&c.body);
            let rid = r.u64()?;
            end(&r)?;
            Ok(rid)
        })
    }

    /// Drops an active lossy rule by id on `volume` (`LOSSY_RULE_DROP`, protocol 17).
    pub fn lossy_rule_drop(&mut self, volume: u32, rule_id: u64) -> Result<()> {
        self.require_v17()?;
        if rule_id == 0 || volume >= LOSSY_RULE_ALL_VOLUMES {
            return Err(Error::Server(Status::Invalid));
        }
        self.run(|c| {
            c.request(Op::LossyRuleDrop, |f| {
                f.u32(volume).u32(0).u64(rule_id);
            })
        })
    }

    /// Lists active lossy rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`) (`LOSSY_RULE_LIST`, protocol 17).
    pub fn lossy_rule_list(&mut self, volume: u32) -> Result<Vec<LossyRule>> {
        self.require_v17()?;
        self.run_read(|c| {
            c.request(Op::LossyRuleList, |f| {
                f.u32(volume).u32(0);
            })?;
            let mut r = Cursor::new(&c.body);
            let cnt = r.u32()? as usize;
            let z = r.u32()?;
            if z != 0 {
                return Err(Error::Protocol("LOSSY_RULE_LIST reserved field nonzero".into()));
            }
            let mut out = Vec::with_capacity(cnt.min(4096));
            for _ in 0..cnt {
                let id = r.u64()?;
                let vol = r.u32()?;
                let flags = r.u32()?;
                let sel_kind = r.u32()?;
                let first_id = r.u32()?;
                let config = Self::read_lossy_rec(&mut r)?;
                let pat_len = r.u16()? as usize;
                let z16 = r.u16()?;
                let z32 = r.u32()?;
                if z16 != 0 || z32 != 0 || pat_len >= LOSSY_RULE_PAT_MAX {
                    return Err(Error::Protocol("LOSSY_RULE_LIST bad rule header".into()));
                }
                let padded = (pat_len + 7) & !7;
                let raw = r.take(padded)?;
                let pat = String::from_utf8(raw[..pat_len].to_vec())
                    .map_err(|_| Error::Protocol("LOSSY_RULE_LIST non-UTF8 pattern".into()))?;
                let selector = LossySelector::from_parts(sel_kind, pat)
                    .ok_or_else(|| Error::Protocol("LOSSY_RULE_LIST bad selector kind".into()))?;
                out.push(LossyRule { id, volume: vol, flags, selector, first_id, config });
            }
            end(&r)?;
            Ok(out)
        })
    }

    // --------------------------------------------------------- age summaries (protocol 17)

    /// Sets or disables (`summarize_after_ms == 0 && interval_ms == 0`) the age-based summary policy
    /// of `series` (`SERIES_SUMMARY_SET`, protocol 17).
    pub fn series_set_summary(&mut self, series: SeriesId, policy: &SummaryPolicy) -> Result<()> {
        self.require_v17()?;
        let policy = *policy;
        self.run(|c| {
            c.request(Op::SeriesSummarySet, |f| {
                f.u64(series).i64(policy.summarize_after_ms).i64(policy.interval_ms);
            })?;
            end(&Cursor::new(&c.body))
        })
    }

    /// Returns the active age-based summary policy of `series` (`SERIES_SUMMARY_GET`, protocol 17).
    pub fn series_summary(&mut self, series: SeriesId) -> Result<SummaryPolicy> {
        self.require_v17()?;
        self.run_read(|c| {
            c.request(Op::SeriesSummaryGet, |f| {
                f.u64(series);
            })?;
            let mut r = Cursor::new(&c.body);
            let summarize_after_ms = r.i64()?;
            let interval_ms = r.i64()?;
            end(&r)?;
            Ok(SummaryPolicy { summarize_after_ms, interval_ms })
        })
    }

    /// Adds a rule-based age summary policy (`SUMMARY_RULE_ADD`, protocol 17).
    /// Pass `volume = LOSSY_RULE_ALL_VOLUMES` for all volumes (`0` targets the root volume).
    /// Returns the created rule id when adding to a single volume, or `0` for `LOSSY_RULE_ALL_VOLUMES`.
    pub fn summary_rule_add(
        &mut self,
        volume: u32,
        selector: &LossySelector,
        policy: &SummaryPolicy,
        flags: u32,
    ) -> Result<u64> {
        self.require_v17()?;
        if (flags & !LOSSY_RULE_EXISTING) != 0 {
            return Err(Error::Server(Status::Invalid));
        }
        let pat = selector.pattern().as_bytes();
        if pat.len() >= LOSSY_RULE_PAT_MAX || pat.contains(&0) {
            return Err(Error::Server(Status::Invalid));
        }
        let kind = selector.kind();
        let policy = *policy;
        self.run(|c| {
            c.request(Op::SummaryRuleAdd, |f| {
                f.u32(volume)
                    .u32(kind)
                    .u32(flags)
                    .u32(pat.len() as u32)
                    .i64(policy.summarize_after_ms)
                    .i64(policy.interval_ms)
                    .bytes(pat);
            })?;
            let mut r = Cursor::new(&c.body);
            let cnt = r.u32()? as usize;
            let mut rid = 0u64;
            for i in 0..cnt {
                let _vol = r.u32()?;
                let id = r.u64()?;
                if i == 0 && volume != LOSSY_RULE_ALL_VOLUMES && cnt == 1 {
                    rid = id;
                }
            }
            end(&r)?;
            Ok(rid)
        })
    }

    /// Drops an active summary rule by id on `volume` (`SUMMARY_RULE_DROP`, protocol 17).
    pub fn summary_rule_drop(&mut self, volume: u32, rule_id: u64) -> Result<()> {
        self.require_v17()?;
        if rule_id == 0 || volume >= LOSSY_RULE_ALL_VOLUMES {
            return Err(Error::Server(Status::Invalid));
        }
        self.run(|c| {
            c.request(Op::SummaryRuleDrop, |f| {
                f.u32(volume).u64(rule_id);
            })?;
            end(&Cursor::new(&c.body))
        })
    }

    /// Lists active summary rules on `volume` (or `LOSSY_RULE_ALL_VOLUMES`) (`SUMMARY_RULE_LIST`, protocol 17).
    pub fn summary_rule_list(&mut self, volume: u32) -> Result<Vec<SummaryRule>> {
        self.require_v17()?;
        self.run_read(|c| {
            c.request(Op::SummaryRuleList, |f| {
                f.u32(volume);
            })?;
            let mut r = Cursor::new(&c.body);
            let cnt = r.u32()? as usize;
            let mut out = Vec::with_capacity(cnt.min(4096));
            for _ in 0..cnt {
                let id = r.u64()?;
                let vol = r.u32()?;
                let sel_kind = r.u32()?;
                let flags = r.u32()?;
                let pat_len = r.u32()? as usize;
                let summarize_after_ms = r.i64()?;
                let interval_ms = r.i64()?;
                if pat_len >= LOSSY_RULE_PAT_MAX {
                    return Err(Error::Protocol("SUMMARY_RULE_LIST bad pattern length".into()));
                }
                let raw = r.take(pat_len)?;
                let pat = String::from_utf8(raw.to_vec())
                    .map_err(|_| Error::Protocol("SUMMARY_RULE_LIST non-UTF8 pattern".into()))?;
                let selector = LossySelector::from_parts(sel_kind, pat)
                    .ok_or_else(|| Error::Protocol("SUMMARY_RULE_LIST bad selector kind".into()))?;
                out.push(SummaryRule {
                    id,
                    volume: vol,
                    flags,
                    selector,
                    first_id: 0,
                    policy: SummaryPolicy { summarize_after_ms, interval_ms },
                });
            }
            end(&r)?;
            Ok(out)
        })
    }

    /// Sets how long a series keeps its rows, in ms: rows older than the
    /// server's clock minus `limit_ms` disappear from queries at once and from disk as merges get
    /// to them. 0 keeps them forever. Set it right after creating a series to never show older rows.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] for a negative limit; otherwise as
    /// [`delete_range`](Client::delete_range).
    pub fn set_retention(&mut self, series: SeriesId, limit_ms: i64) -> Result<()> {
        self.run(|c| {
            c.request(Op::SetRetention, |f| {
                f.u64(series).i64(limit_ms);
            })
        })
    }

    /// Sets a persistent default retention limit in ms for all existing and future series across all existing volumes.
    /// Requires the `retention` right on `all`. In a cluster, fans out to existing volumes (partial on error,
    /// idempotent to retry; re-run after adding new volumes).
    pub fn set_retention_all(&mut self, limit_ms: i64) -> Result<()> {
        self.set_retention_all_vol(crate::protocol::VOL_ANY, limit_ms)
    }

    /// Sets a persistent default retention limit in ms for all existing and future series in one volume
    /// (or all existing volumes when `vol == 0xffff`).
    pub fn set_retention_all_vol(&mut self, vol: u32, limit_ms: i64) -> Result<()> {
        if limit_ms < 0 || vol > crate::protocol::VOL_ANY {
            return Err(Error::Server(Status::Invalid));
        }
        self.run(|c| {
            c.request(Op::SetRetentionAll, |f| {
                f.i64(limit_ms).u32(vol).u32(0);
            })
        })
    }

    /// Sets retention in ms on a list of specified series. Requires the `retention` right on every listed series.
    /// Validates all IDs before applying in order (not atomic across series or chunks; idempotent to retry).
    /// Against a cluster on a single connection, all IDs must belong to volumes led by the connected node
    /// (otherwise `Status::Invalid`); use [`crate::ClusterClient::set_retention_multi`] to span leaders.
    pub fn set_retention_multi(&mut self, series: &[SeriesId], limit_ms: i64) -> Result<()> {
        if limit_ms < 0 {
            return Err(Error::Server(Status::Invalid));
        }
        if series.is_empty() {
            return Ok(());
        }
        for chunk in series.chunks(crate::protocol::RETENTION_MULTI_MAX) {
            self.run(|c| {
                c.request(Op::SetRetentionMulti, |f| {
                    f.u32(chunk.len() as u32).u32(0).i64(limit_ms);
                    for &id in chunk {
                        f.u64(id);
                    }
                })
            })?;
        }
        Ok(())
    }

    /// The retention limit of a series in ms, 0 for none.
    ///
    /// # Errors
    ///
    /// As [`set_retention`](Client::set_retention).
    pub fn retention(&mut self, series: SeriesId) -> Result<i64> {
        self.run_read(|c| {
            c.request(Op::GetRetention, |f| {
                f.u64(series);
            })?;
            let mut r = Cursor::new(&c.body);
            let v = r.i64()?;
            end(&r)?;
            Ok(v)
        })
    }

    /// Sets the per-series retention limit using a [`Duration`] (`Duration::ZERO` disables retention).
    pub fn set_retention_duration(&mut self, series: SeriesId, retention: Duration) -> Result<()> {
        self.set_retention(series, crate::types::duration_to_ms_i64(retention))
    }

    /// Reads the per-series retention limit as a [`Duration`] (`Duration::ZERO` means no limit).
    pub fn retention_duration(&mut self, series: SeriesId) -> Result<Duration> {
        let ms = self.retention(series)?;
        Ok(Duration::from_millis(ms.max(0) as u64))
    }

    // -------------------------------------------------------- fluent queries

    /// Starts a fluent time-weighted average (TWA) query for `series`.
    pub fn time_weighted_average(&mut self, series: SeriesId) -> crate::fluent::TimeWeightedAverageQuery<'_> {
        crate::fluent::TimeWeightedAverageQuery::for_client(self, series)
    }

    /// Starts a fluent aggregate (count/sum/min/max/average) query for `series`.
    pub fn aggregate(&mut self, series: SeriesId) -> crate::fluent::AggregateQuery<'_> {
        crate::fluent::AggregateQuery::for_client(self, series)
    }

    /// Starts a fluent spread (variance/std-dev/range) query for `series`.
    pub fn spread(&mut self, series: SeriesId) -> crate::fluent::SpreadQuery<'_> {
        crate::fluent::SpreadQuery::for_client(self, series)
    }

    /// Starts a fluent LTTB downsampling query for `series`.
    pub fn downsample(&mut self, series: SeriesId) -> crate::fluent::DownsampleQuery<'_> {
        crate::fluent::DownsampleQuery::for_client(self, series)
    }

    /// Starts a fluent raw points query for `series`.
    pub fn points(&mut self, series: SeriesId) -> crate::fluent::PointsQuery<'_> {
        crate::fluent::PointsQuery::for_client(self, series)
    }

    // -------------------------------------------------------- maintenance

    /// Makes everything written so far durable on the server, without writing
    /// parts.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn commit(&mut self) -> Result<()> {
        self.run(|c| c.request(Op::Commit, |_| {}))
    }

    /// Commits, then writes the rows the server holds in memory to parts on disk.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn flush(&mut self) -> Result<()> {
        self.run(|c| c.request(Op::Flush, |_| {}))
    }

    /// Merges every partition down to one part (slow on a big database).
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn optimize(&mut self) -> Result<()> {
        self.run(|c| c.request(Op::Optimize, |_| {}))
    }

    /// Returns database statistics: parts, rows, bytes, merges.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn stats(&mut self) -> Result<Stats> {
        self.run_read(|c| {
            c.request(Op::Stats, |_| {})?;
            let mut r = Cursor::new(&c.body);
            Ok(Stats {
                parts: r.u64()?,
                partitions: r.u64()?,
                rows: r.u64()?,
                bytes: r.u64()?,
                merges: r.u64()?,
                merged_rows: r.u64()?,
                passthrough_granules: r.u64()?,
                memtable_rows: r.u64()?,
            })
        })
    }

    /// Returns what the server did for this connection's previous query: rows
    /// covered, decoded or answered from granule statistics, bytes and time.
    ///
    /// A query this client answered without asking the server (a limit of
    /// `Some(0)`) does not count; all zero before any query.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the connection fails, [`Error::Protocol`] if the reply makes no sense;
    /// after either the client refuses further calls.
    pub fn last_query_stats(&mut self) -> Result<QueryStats> {
        self.run(|c| {
            c.request(Op::LastStats, |_| {})?;
            let mut r = Cursor::new(&c.body);
            let mut st = QueryStats {
                elapsed_s: r.f64()?,
                rows: r.u64()?,
                rows_decoded: r.u64()?,
                rows_from_stats: r.u64()?,
                memtable_rows: r.u64()?,
                bytes: r.u64()?,
                bytes_read: r.u64()?,
                parts: r.u64()?,
                granules: r.u64()?,
                granules_from_stats: r.u64()?,
                result_rows: r.u64()?,
                max_abs_error: 0.0,
                max_rel_error: 0.0,
                lossy_flags: 0,
                rows_from_summary: 0,
                granules_from_summary: 0,
            };
            // P7: protocol 17 servers return 128 bytes; protocol 16 servers return 88 bytes.
            if c.body.len() == 128 {
                st.max_abs_error = r.f64()?;
                st.max_rel_error = r.f64()?;
                st.lossy_flags = r.u32()?;
                let _pad = r.u32()?;
                st.rows_from_summary = r.u64()?;
                st.granules_from_summary = r.u64()?;
            }
            end(&r)?;
            Ok(st)
        })
    }

    // ---------------------------------------------------------------- users

    /// The user this connection is logged in as, with its grants; "" with every right (superuser) on a server
    /// started with `--no-auth`.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] and [`Error::Protocol`] as any call.
    pub fn whoami(&mut self) -> Result<User> {
        self.run_read(|c| {
            c.request(Op::Whoami, |_| {})?;
            let mut r = Cursor::new(&c.body);
            let u = auth::read_user(&mut r)?;
            end(&r)?;
            Ok(u)
        })
    }

    /// The users this one may see: itself, and the users it manages (every user, for a superuser).
    ///
    /// # Errors
    ///
    /// [`Status::Denied`] on a server started with `--no-auth` (users are managed there with the offline
    /// `tsdb <dir> user` verbs).
    pub fn user_list(&mut self) -> Result<Vec<User>> {
        self.run(|c| {
            c.wait_inner()?;
            c.req_begin(Op::UserList);
            c.send()?;
            let mut users = Vec::new();
            // chunks of one reply: u8 last, u32 n, n users; an error status ends it
            loop {
                let st = c.read_frame()?;
                if st != 0 {
                    c.reply_id = c.reply_id.wrapping_add(1);
                    return Err(Error::Server(Status::from_code(st)));
                }
                let mut r = Cursor::new(&c.body);
                let last = match r.u8()? {
                    0 => false,
                    1 => true,
                    x => return Err(Error::Protocol(format!("USER_LIST chunk with last = {x}"))),
                };
                let n = r.u32()? as usize;
                if n > r.remaining() / 7 {
                    return Err(Error::Protocol(format!("{n} users in {} bytes", r.remaining())));
                }
                for _ in 0..n {
                    users.push(auth::read_user(&mut r)?);
                }
                end(&r)?;
                if last {
                    break;
                }
            }
            c.reply_id = c.reply_id.wrapping_add(1);
            Ok(users)
        })
    }

    /// Creates user `name` with `password`, a superuser if `superuser`.
    ///
    /// The password does not travel: the client sends its verifier (a fresh 16-byte salt, StoredKey and
    /// ServerKey) computed with `iterations` of PBKDF2 (`None`: [`SCRAM_ITERATIONS`](crate::SCRAM_ITERATIONS),
    /// 4096; at most 100,000,000).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty password or an iteration count out of range;
    /// [`Status::Denied`] unless this user is a superuser, or holds `admin` on a prefix that `name` starts with
    /// (only a superuser creates superusers), and on a `--no-auth` server; [`Status::Invalid`] for a name
    /// that exists or that USERS refuses.
    pub fn user_create(&mut self, name: &str, password: &str, superuser: bool, iterations: Option<u32>) -> Result<()> {
        let mut rest = vec![if superuser { USER_SUPERUSER } else { 0 }];
        rest.extend(auth::verifier(password, iterations)?);
        self.user_call(Op::UserCreate, name, &rest)
    }

    /// Sets the password of user `name` (its own, or one of a user it manages), as
    /// [`user_create`](Client::user_create) sends it.
    ///
    /// # Errors
    ///
    /// As [`user_create`](Client::user_create); [`Status::Denied`] also for a user holding a grant outside this
    /// one's `admin` selectors.
    pub fn user_password(&mut self, name: &str, password: &str, iterations: Option<u32>) -> Result<()> {
        let v = auth::verifier(password, iterations)?;
        self.user_call(Op::UserPassword, name, &v)
    }

    /// Drops user `name`; its open connections are answered [`Status::Auth`] and closed.
    ///
    /// # Errors
    ///
    /// [`Status::Denied`] for a user this one does not manage, and for the last superuser.
    pub fn user_drop(&mut self, name: &str) -> Result<()> {
        self.user_call(Op::UserDrop, name, &[])
    }

    /// Makes user `name` a superuser or takes that away (superusers only).
    ///
    /// # Errors
    ///
    /// [`Status::Denied`] unless this user is a superuser, and for taking it from the last superuser.
    pub fn user_alter(&mut self, name: &str, superuser: bool) -> Result<()> {
        self.user_call(Op::UserAlter, name, &[if superuser { USER_SUPERUSER } else { 0 }])
    }

    /// Gives user `name` `rights` on the series `selector` matches. Grants only add.
    ///
    /// ```no_run
    /// # let mut c = tsdb_client::Client::connect("127.0.0.1:7070")?;
    /// use tsdb_client::{Rights, Selector};
    /// c.grant("acme/ingest", &Selector::Prefix("acme/".into()), Rights::INSERT)?;
    /// c.grant("acme/dash", &"glob:acme/*/temp".parse()?, "read".parse()?)?;
    /// # Ok::<(), tsdb_client::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`Status::Denied`] unless this user is a superuser or `selector` lies inside its own `admin`
    /// selectors and it manages `name`; [`Status::Invalid`] for a malformed selector (a glob over 256 bytes, a
    /// 65th glob grant).
    pub fn grant(&mut self, name: &str, selector: &Selector, rights: Rights) -> Result<()> {
        self.user_call(Op::Grant, name, &auth::grant_body(selector, rights)?)
    }

    /// Takes `rights` on `selector` from user `name` (the grant with exactly this selector).
    ///
    /// # Errors
    ///
    /// As [`grant`](Client::grant).
    pub fn revoke(&mut self, name: &str, selector: &Selector, rights: Rights) -> Result<()> {
        self.user_call(Op::Revoke, name, &auth::grant_body(selector, rights)?)
    }

    /// u16 len, `name` and `rest`, sent as one request with no reply body.
    fn user_call(&mut self, op: Op, name: &str, rest: &[u8]) -> Result<()> {
        let name = wire_str("user name", name, false)?;
        self.run(|c| {
            c.request(op, |f| {
                f.u16(name.len() as u16).bytes(name).bytes(rest);
            })?;
            end(&Cursor::new(&c.body))
        })
    }

    // ---------------------------------------------------------------- I/O

    /// Runs one public call without auto-reconnect (used by handshake).
    fn run_raw<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.broken {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::NotConnected,
                "connection unusable after an earlier error",
            )));
        }
        let r = f(self);
        match r {
            Err(Error::Io(e)) => {
                self.broken = true;
                Err(Error::Io(if e.kind() == io::ErrorKind::WouldBlock {
                    io::Error::new(io::ErrorKind::TimedOut, "timed out waiting for the server")
                } else {
                    e
                }))
            }
            Err(Error::Protocol(_)) => {
                self.broken = true;
                r
            }
            r => r,
        }
    }

    /// Runs one public call; when [`ReconnectOptions`] is enabled and the connection was already broken
    /// before sending, reconnects transparently first. Never silently duplicates an in-flight write whose
    /// outcome became uncertain after an I/O break.
    fn run<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.broken && self.opts.reconnect.is_enabled() {
            self.reconnect_with_backoff(true)?;
        }
        self.run_raw(f)
    }

    /// Runs an idempotent read call; when [`ReconnectOptions`] is enabled, reconnects with backoff and retries
    /// once on I/O failure if no pending writes were in flight and no reply chunk (of any request in this call)
    /// had been delivered yet.
    fn run_read<T>(&mut self, mut f: impl FnMut(&mut Self) -> Result<T>) -> Result<T> {
        if self.broken && self.opts.reconnect.is_enabled() {
            self.reconnect_with_backoff(true)?;
        }
        let had_pending = self.pending > 0;
        let start_id = self.reply_id;
        self.delivered = None;
        match self.run_raw(&mut f) {
            Err(Error::Io(e))
                if self.opts.reconnect.is_enabled()
                    && !had_pending
                    && self.delivered.is_none()
                    && self.reply_id == start_id =>
            {
                if self.reconnect_with_backoff(true).is_ok() {
                    self.delivered = None;
                    self.run_raw(&mut f)
                } else {
                    Err(Error::Io(e))
                }
            }
            r => r,
        }
    }

    /// Total bytes retained for retry across `self.kept` and any single-flight frame still in `self.req`.
    fn kept_bytes_total(&self) -> usize {
        self.kept_bytes + self.req_kept_id.map_or(0, |_| self.req.len())
    }

    /// Moves a single-flight frame held in `self.req` into `self.kept` (zero-copy).
    fn promote_req_kept(&mut self) {
        if let Some(id) = self.req_kept_id.take() {
            let frame = self.req.take_vec();
            self.kept_bytes += frame.len();
            self.kept.push_back(Kept { id, frame });
        }
    }

    /// Starts a new request frame in `self.req`, promoting any still-in-flight single-flight frame to `self.kept` first.
    fn req_begin(&mut self, op: Op) -> &mut FrameBuf {
        self.trim();
        self.promote_req_kept();
        self.req.begin(self.next_id, op)
    }

    /// Sends a request after collecting pending inserts, and reads its reply into `body`.
    fn request(&mut self, op: Op, build: impl FnOnce(&mut FrameBuf)) -> Result<()> {
        self.wait_inner()?;
        build(self.req_begin(op));
        self.send()?;
        let st = self.read_frame()?;
        self.reply_id = self.reply_id.wrapping_add(1);
        self.trim();
        status_result(st)
    }

    fn send(&mut self) -> Result<()> {
        if self.req.len() - 4 > MAX_FRAME {
            return Err(Error::InvalidArgument(format!("request of {} bytes is too large", self.req.len())));
        }
        self.last_op = self.req.op();
        if self.retry.is_some() && retained_op(self.last_op) {
            // the window: past it the acknowledgements are collected (and refused frames sent again) first
            if self.pending > 0 && (self.kept.len() >= KEEP_FRAMES || self.kept_bytes >= KEEP_BYTES) {
                let cur = self.req.take_vec();
                let r = self.drain();
                *self.req.raw() = cur;
                r?;
            }
            self.trim();
            if self.kept.is_empty() && self.req_kept_id.is_none() {
                // Single-flight: keep the frame in `self.req` without cloning `frame.to_vec()`.
                self.req_kept_id = Some(self.next_id);
            } else {
                debug_assert!(self.req_kept_id.is_none());
                let frame = self.req.finish();
                self.kept_bytes += frame.len();
                self.kept.push_back(Kept { id: self.next_id, frame: frame.to_vec() });
            }
        }
        let frame = self.req.finish();
        self.stream.get_mut().write_all(frame)?;
        self.bytes_sent += frame.len() as u64;
        self.next_id = self.next_id.wrapping_add(1);
        Ok(())
    }

    /// Drops the kept frames of requests whose reply has been read.
    fn trim(&mut self) {
        while let Some(k) = self.kept.front() {
            // a refused insert stays, with everything after it, until `drain` has sent it again
            if (k.id.wrapping_sub(self.reply_id) as i32) >= 0 || self.refused == Some(k.id) {
                break;
            }
            self.kept_bytes -= k.frame.len();
            self.kept.pop_front();
        }
        if self.kept.is_empty() {
            self.kept_bytes = 0;
        }
        if let Some(id) = self.req_kept_id
            && (id.wrapping_sub(self.reply_id) as i32) < 0
            && self.refused != Some(id)
        {
            self.req_kept_id = None;
            self.req.shrink();
        }
    }

    /// Allocates the next monotonic non-zero write sequence number for this session.
    fn take_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        s
    }

    /// Sends the kept frame number `i` again (same id, incrementing idempotency attempt if present).
    fn write_kept(&mut self, i: usize) -> Result<()> {
        bump_frame_attempt(&mut self.kept[i].frame);
        let frame = &self.kept[i].frame;
        self.stream.get_mut().write_all(frame)?;
        self.bytes_sent += frame.len() as u64;
        Ok(())
    }

    /// Sends the single-flight kept frame in `self.req` again (same id, incrementing idempotency attempt if present).
    fn write_req_kept(&mut self) -> Result<()> {
        bump_frame_attempt(self.req.raw());
        let frame = self.req.as_bytes();
        self.stream.get_mut().write_all(frame)?;
        self.bytes_sent += frame.len() as u64;
        Ok(())
    }

    // ------------------------------------------------- HA: retry, other nodes

    /// How long [`Client::set_retry`] allows one request's retries; the default is [`DEFAULT_RETRY_BUDGET`] (30 s).
    pub fn retry(&self) -> Option<Duration> {
        self.retry
    }

    /// Sets the time budget of one request's retries. The server answers UNAVAILABLE when a volume's storage is
    /// down and MOVED when another node owns it: both mean the request was not applied, so the client waits what the
    /// reply asks for (`retry_after`), follows a MOVED to the node it names (or the next node of the connect
    /// string) and sends the request again, until the budget is spent; then the call fails with
    /// [`Status::Unavailable`] or [`Status::Moved`] and [`last_error`](Client::last_error) says why. `None` turns
    /// retries off: the first refusal is the answer.
    pub fn set_retry(&mut self, budget: Option<Duration>) {
        self.retry = budget;
        if budget.is_none() {
            self.kept.clear();
            self.kept_bytes = 0;
            if self.req_kept_id.take().is_some() {
                self.req.shrink();
            }
        }
    }

    /// The body of the latest UNAVAILABLE, MOVED, PARTIAL or DROPPED reply (status 0 before any).
    pub fn last_error(&self) -> &ErrorInfo {
        &self.err
    }

    /// The nodes and volumes the server lists (TOPOLOGY, protocol 13). A single server lists itself.
    ///
    /// # Errors
    ///
    /// [`Status::Invalid`] from a server older than 13; otherwise as every call.
    pub fn topology(&mut self) -> Result<Topology> {
        self.run_read(|c| {
            c.request(Op::Topology, |_| {})?;
            ha::decode_topology_v(&c.body, c.server_version())
        })
    }

    /// The server's status as `key=value` lines (STATUS, a superuser, protocol 13).
    ///
    /// # Errors
    ///
    /// [`Status::Denied`] for a user who is no superuser; [`Status::Invalid`] from a server older than 13.
    pub fn server_status(&mut self) -> Result<String> {
        self.run_read(|c| {
            c.request(Op::Status, |_| {})?;
            // u32 length of the text, then the text: the length must be exactly what follows it
            match c.body.split_first_chunk::<4>() {
                Some((n, text)) if u32::from_le_bytes(*n) as usize == text.len() => {
                    Ok(String::from_utf8_lossy(text).into_owned())
                }
                _ => Err(Error::Protocol(format!("STATUS body of {} bytes does not match its length", c.body.len()))),
            }
        })
    }

    /// Connects to the first of the nodes `"host:port,host:port,..."` that answers (IPv6 as `[::1]:7070`, a node
    /// without a port is on 7070). The list is shuffled once, so a fleet of clients spreads over the nodes. A MOVED
    /// without an address, or one whose address cannot be reached, goes on to the next node of the list.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for an empty list or a node that makes no sense; the last connect error when no
    /// node answers; [`Error::Auth`] as [`connect_opts`](Client::connect_opts).
    pub fn connect_nodes(nodes: &str, opts: &ConnectOptions) -> Result<Client> {
        let mut list = Vec::new();
        for n in nodes.split(',').map(str::trim).filter(|n| !n.is_empty()) {
            list.push(
                ha::parse_node(n).ok_or_else(|| Error::InvalidArgument(format!("{n:?} is not a host:port")))?,
            );
        }
        if list.is_empty() {
            return Err(Error::InvalidArgument("no nodes".into()));
        }
        // Fisher-Yates with the hasher's per-process random keys
        let mut x = {
            use std::hash::{BuildHasher, Hasher};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_usize(list.len());
            h.finish() | 1
        };
        for i in (1..list.len()).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            list.swap(i, (x % (i as u64 + 1)) as usize);
        }
        let mut last = Error::InvalidArgument("no nodes".into());
        for (i, a) in list.iter().enumerate() {
            match Client::connect_addr(a.as_str(), opts) {
                Ok(mut c) => {
                    c.nodes = list;
                    c.node_at = i;
                    return Ok(c);
                }
                Err(e @ Error::Auth(_)) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Moves the connection to `addr` (the requests kept stay kept: the caller sends them again). On failure the
    /// old connection is as it was. The connect and the handshake take at most the time left until `deadline`
    /// (the retry budget), so following a MOVED cannot spend a connect timeout per node past it.
    fn reconnect_to(&mut self, addr: &str, deadline: Instant) -> Result<()> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        let connect_t = self.opts.timeout.unwrap_or(CONNECT_TIMEOUT).min(left);
        let tcp = connect_each(addr, connect_t)?;
        tcp.set_nodelay(true)?;
        let _ = keepalive::apply(&tcp, Some(KeepAlive::default()));
        tcp.set_read_timeout(Some(connect_t))?;
        tcp.set_write_timeout(Some(connect_t))?;
        let host_hint = tls::extract_host(addr);
        let transport = match &self.opts.tls {
            Some(tls_opts) => tls::wrap_tls(tcp, host_hint, tls_opts)?,
            None => Transport::Tcp(tcp),
        };
        let old_timeout = self.timeout();
        let old = std::mem::replace(&mut self.stream, BufReader::with_capacity(READ_BUF, transport));
        // the handshake's own ids: the server only echoes them; its calls trim the kept frames: hide them meanwhile
        self.promote_req_kept();
        let (saved_reply, saved_pending, saved_next) = (self.reply_id, self.pending, self.next_id);
        let kept = std::mem::take(&mut self.kept);
        let kept_bytes = std::mem::take(&mut self.kept_bytes);
        let (saved_err, saved_last) = (self.err.clone(), self.last_op);
        self.reply_id = self.next_id;
        self.pending = 0;
        let opts = self.opts.clone();
        let r = self.set_timeout(Some(connect_t)).and_then(|()| {
            self.hello()?;
            self.login(&opts)
        });
        self.kept = kept;
        self.kept_bytes = kept_bytes;
        self.reply_id = saved_reply;
        self.next_id = saved_next;
        self.pending = saved_pending;
        self.err = saved_err;
        self.last_op = saved_last;
        match r {
            Ok(()) => {
                let _ = self.set_timeout(old_timeout);
                self.target = Some(addr.to_string());
                Ok(())
            }
            Err(e) => {
                self.stream = old;
                Err(e)
            }
        }
    }

    /// After MOVED: to the address it names, else to another node of the connect string. True when connected
    /// somewhere new; false when there is nowhere to go (the status stands).
    fn follow_moved(&mut self, e: &ErrorInfo, deadline: Instant) -> bool {
        for m in &e.moved {
            if let Some(a) = (!m.addr.is_empty()).then(|| ha::parse_node(&m.addr)).flatten()
                && self.reconnect_to(&a, deadline).is_ok()
            {
                return true;
            }
        }
        for k in 1..self.nodes.len() {
            let i = (self.node_at + k) % self.nodes.len();
            let a = self.nodes[i].clone();
            if self.reconnect_to(&a, deadline).is_ok() {
                self.node_at = i;
                return true;
            }
        }
        false
    }

    /// One step of retrying a request whose reply was UNAVAILABLE or MOVED (`e` describes it): waits what the reply
    /// asks for and follows a MOVED. True: send the request again; false: give up, the status stands (the budget
    /// would be over, or a MOVED with nowhere to go). `deadline` is None until the request's first refusal.
    fn retry_step(&mut self, e: &ErrorInfo, deadline: &mut Option<Instant>, moved_tries: &mut u32) -> bool {
        let Some(budget) = self.retry else { return false };
        if e.lost() {
            return false; // the data will not come back (design-cluster-data.md E15)
        }
        let now = Instant::now();
        let dl = *deadline.get_or_insert(now + budget);
        let moved = e.status == -10;
        let mut delay = if moved {
            if e.moved.first().is_some_and(|m| m.flags & MOVED_HANDOFF != 0) {
                200
            } else {
                0
            }
        } else if !e.has_body || e.unavailable.is_empty() {
            1000 // a server without the body (protocol 12)
        } else {
            u64::from(e.retry_after_ms().clamp(1, 60_000))
        };
        if moved && *moved_tries > 0 {
            // a MOVED that keeps coming: not a tight loop
            delay = delay.max((50 * u64::from(*moved_tries)).min(1000));
        }
        if now + Duration::from_millis(delay) > dl {
            return false;
        }
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        if moved {
            *moved_tries += 1;
            if !self.follow_moved(e, dl) {
                return false;
            }
        }
        true
    }

    /// `read_frame_raw`, and a request the server refused before doing anything (UNAVAILABLE, MOVED) is sent
    /// again, after what the reply says, while it is the only one in flight and no frame of its reply has been
    /// handed to a reader (a request, or a streamed reply that has not begun). Past the time budget
    /// ([`set_retry`](Client::set_retry)) the status is returned and [`last_error`](Client::last_error) says why.
    fn read_frame(&mut self) -> Result<i32> {
        let (mut deadline, mut moved_tries) = (None, 0u32);
        loop {
            let id = self.reply_id;
            let st = self.read_frame_raw()?;
            if !retryable(st) || self.retry.is_none() || self.delivered == Some(id) {
                self.delivered = Some(id);
                return Ok(st);
            }
            let alone = self.kept.iter().all(|k| k.id == id || (k.id.wrapping_sub(id) as i32) < 0)
                && self.req_kept_id.is_none_or(|rid| rid == id || (rid.wrapping_sub(id) as i32) < 0);
            if !alone {
                self.delivered = Some(id);
                return Ok(st);
            }
            let has_kept = self.req_kept_id == Some(id) || self.kept.iter().any(|k| k.id == id);
            if !has_kept {
                self.delivered = Some(id);
                return Ok(st);
            }
            let e = self.err.clone();
            if !self.retry_step(&e, &mut deadline, &mut moved_tries) {
                self.delivered = Some(id);
                return Ok(st);
            }
            if self.req_kept_id == Some(id) {
                self.write_req_kept()?;
            } else if let Some(at) = self.kept.iter().position(|k| k.id == id) {
                self.write_kept(at)?;
            }
        }
    }

    /// Reads `need` bytes into `self.body` without zero-filling spare capacity first.
    fn read_body(&mut self, need: usize) -> io::Result<()> {
        self.body.clear();
        if need == 0 {
            return Ok(());
        }
        self.body.reserve(need);
        let mut rem = need;
        let buffered = self.stream.buffer();
        if !buffered.is_empty() {
            let take = buffered.len().min(rem);
            self.body.extend_from_slice(&buffered[..take]);
            self.stream.consume(take);
            rem -= take;
        }
        #[cfg(unix)]
        if rem >= READ_BUF && !self.stream.get_ref().is_tls() {
            debug_assert!(self.stream.buffer().is_empty());
            return read_exact_uninit_unix(self.stream.get_ref().as_tcp(), &mut self.body, rem);
        }
        while rem > 0 {
            let buf = match self.stream.fill_buf() {
                Ok(b) => b,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if buf.is_empty() {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            let take = buf.len().min(rem);
            self.body.extend_from_slice(&buf[..take]);
            self.stream.consume(take);
            rem -= take;
        }
        Ok(())
    }

    /// Reads the next reply frame, which must answer request `reply_id`, into
    /// `body`, and returns its status. The body of an UNAVAILABLE, MOVED, PARTIAL or DROPPED reply goes to
    /// `err`, and is cut from `body` (a streamed op's reader sees the empty chunk it expects).
    fn read_frame_raw(&mut self) -> Result<i32> {
        let mut h = [0u8; REPLY_HEADER];
        self.stream.read_exact(&mut h)?;
        let word = |i: usize| u32::from_le_bytes(h[i..i + 4].try_into().expect("4 bytes"));
        let (len, id, op) = (word(0) as usize, word(4), h[8]);
        // a QUERY_MULTI reply frame may be MULTI_PREFIX longer than the single op's largest
        if !(9..=MAX_FRAME + MULTI_PREFIX).contains(&len) || op != Op::Reply as u8 {
            return Err(Error::Protocol(format!("bad reply frame: length {len}, op {op}")));
        }
        if id != self.reply_id {
            return Err(Error::Protocol(format!("reply for request {id}, expected {}", self.reply_id)));
        }
        self.read_body(len - 9)?;
        let st = word(9) as i32;
        if (-13..=-10).contains(&st) {
            let op = if self.req_kept_id == Some(id) {
                self.req.op()
            } else {
                self.kept.iter().find(|k| k.id == id).map_or(self.last_op, |k| k.frame[8])
            };
            self.err = ha::error_info(st, &self.body, op);
            let shape = ha::error_shape(op);
            if op != Op::QueryMulti as u8 && shape > 0 && self.body.len() >= shape {
                self.body.truncate(shape);
            }
        }
        Ok(st)
    }
}

/// Reads `rem` bytes straight from `stream` into `dst`'s uninitialized spare capacity.
/// On error or EOF, `dst` only exposes the bytes actually written by `recv`.
#[cfg(unix)]
fn read_exact_uninit_unix(stream: &TcpStream, dst: &mut Vec<u8>, mut rem: usize) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = stream.as_raw_fd();
    while rem > 0 {
        let spare = dst.spare_capacity_mut();
        debug_assert!(spare.len() >= rem);
        let want = rem.min(spare.len()).min(i32::MAX as usize);
        // SAFETY: `spare` is valid writable memory of at least `want` bytes owned by `dst`,
        // `fd` is an open socket, and `dst.set_len` below advances only by the bytes `recv` wrote.
        let r = unsafe { libc::recv(fd, spare.as_mut_ptr().cast(), want, 0) };
        if r > 0 {
            let n = r as usize;
            debug_assert!(n <= want);
            let new_len = dst.len() + n;
            // SAFETY: `recv` initialized `spare[..n]` and `new_len <= dst.capacity()`.
            unsafe { dst.set_len(new_len) };
            rem -= n;
        } else if r == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        } else {
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    }
    Ok(())
}

/// A QUERY_BUCKETS or QUERY_BOUNDS reply.
fn parse_buckets(body: &[u8]) -> Result<Vec<Bucket>> {
    let mut r = Cursor::new(body);
    let n = r.u32()? as usize;
    if !r.holds(n, BUCKET_ROW, 0) {
        return Err(Error::Protocol(format!("{n} buckets in {} bytes", r.remaining())));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(read_bucket(&mut r)?);
    }
    Ok(out)
}

/// A QUERY_BUCKETS or QUERY_BOUNDS reply with the spread.
fn parse_spread(body: &[u8]) -> Result<Vec<SpreadBucket>> {
    let mut r = Cursor::new(body);
    let n = r.u32()? as usize;
    if !r.holds(n, SPREAD_ROW, 0) {
        return Err(Error::Protocol(format!("{n} spread buckets in {} bytes", r.remaining())));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(SpreadBucket {
            bucket: read_bucket(&mut r)?,
            range: r.f64()?,
            var_pop: r.f64()?,
            var_samp: r.f64()?,
            stddev_pop: r.f64()?,
            stddev_samp: r.f64()?,
        });
    }
    Ok(out)
}

/// A QUERY_BUCKETS or QUERY_BOUNDS reply with the first and last values.
fn parse_first_last(body: &[u8]) -> Result<Vec<FirstLastBucket>> {
    let mut r = Cursor::new(body);
    let n = r.u32()? as usize;
    if !r.holds(n, FIRST_LAST_ROW, 0) {
        return Err(Error::Protocol(format!("{n} first/last buckets in {} bytes", r.remaining())));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(FirstLastBucket {
            bucket: read_bucket(&mut r)?,
            first_ts: r.i64()?,
            last_ts: r.i64()?,
            first: r.f64()?,
            last: r.f64()?,
            ifirst: r.i64()?,
            ilast: r.i64()?,
        });
    }
    Ok(out)
}

/// Which request a stream of rows is.
#[derive(Clone, Copy)]
enum RowsOp {
    Values,
    /// At most this many points.
    Lttb(u64),
    /// The step.
    Resample(i64, ResampleOpts),
}

/// The end of a QUERY_BUCKETS or QUERY_BOUNDS request: the fields byte and the filter record, or nothing when neither
/// asks for anything (the request every server version takes).
fn put_fields(out: &mut Vec<u8>, fields: u8, opts: &QueryOpts) {
    match opts.filter {
        Some(v) => {
            out.push(fields | QFIELDS_FILTER);
            out.extend_from_slice(&v.wire());
        }
        None if fields != 0 => out.push(fields),
        None => {}
    }
}

/// A QUERY_RESAMPLE request, for a series or as the template of a QUERY_MULTI.
fn resample_req(series: SeriesId, start: i64, end: i64, step: i64, o: &ResampleOpts, limit: u64) -> [u8; RESAMPLE_LEN] {
    let mut q = [0; RESAMPLE_LEN];
    q[..8].copy_from_slice(&series.to_le_bytes());
    q[8..16].copy_from_slice(&start.to_le_bytes());
    q[16..24].copy_from_slice(&end.to_le_bytes());
    q[24..32].copy_from_slice(&step.to_le_bytes());
    q[32] = o.method as u8;
    q[33] = (o.order == Order::Desc) as u8;
    q[34] = if o.approximate { RESAMPLE_F_APPROX } else { 0 };
    q[36..44].copy_from_slice(&o.max_gap_ms.to_le_bytes());
    q[44..].copy_from_slice(&limit.to_le_bytes());
    q
}

/// A QUERY_TWA reply.
fn parse_twa(body: &[u8]) -> Result<Vec<TwaBucket>> {
    let mut r = Cursor::new(body);
    let n = r.u32()? as usize;
    if !r.holds(n, TWA_ROW, 0) {
        return Err(Error::Protocol(format!("{n} TWA buckets in {} bytes", r.remaining())));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(TwaBucket { start: r.i64()?, twa: r.f64()?, area: r.f64()?, covered_ms: r.i64()?, count: r.u64()? });
    }
    Ok(out)
}

/// The 64 bytes of a bucket in a QUERY_BUCKETS or QUERY_BOUNDS reply.
fn read_bucket(r: &mut Cursor<'_>) -> Result<Bucket> {
    Ok(Bucket {
        start: r.i64()?,
        count: r.u64()?,
        sum: r.f64()?,
        min: r.f64()?,
        max: r.f64()?,
        isum: r.i64()?,
        imin: r.i64()?,
        imax: r.i64()?,
    })
}

/// Local periods beyond what one request carries fail with [`Status::TooManyBuckets`], as
/// more periods than the calendar computes do, and as in the C and Java clients.
fn fits_request(b: &[i64], max: usize) -> Result<()> {
    if b.len() > max {
        return Err(Error::Server(Status::TooManyBuckets));
    }
    Ok(())
}

/// Bucket bounds a request can carry: some, strictly increasing.
fn check_bounds(b: &[i64]) -> Result<()> {
    if b.is_empty() || b.len() > (MAX_FRAME - 64) / 8 {
        return Err(Error::InvalidArgument(format!("{} bucket bounds", b.len())));
    }
    if let Some(i) = b.windows(2).position(|w| w[0] >= w[1]) {
        return Err(Error::InvalidArgument(format!("bucket bounds do not increase at index {}", i + 1)));
    }
    Ok(())
}

fn status_result(status: i32) -> Result<()> {
    match status {
        0 => Ok(()),
        s => Err(Error::Server(Status::from_code(s))),
    }
}

/// A refused AUTH_START or AUTH_CONTINUE: the server answers every failure alike (A4), and INVALID only to a
/// connection that logged in already, which a connect never is.
fn login_status(r: Result<()>) -> Result<()> {
    match r {
        Err(Error::Server(Status::Auth | Status::Invalid)) => {
            Err(Error::Auth("tsdbd refused the login (an unknown user or a wrong password)".into()))
        }
        r => r,
    }
}

fn end(r: &Cursor<'_>) -> Result<()> {
    match r.remaining() {
        0 => Ok(()),
        n => Err(Error::Protocol(format!("{n} unexpected bytes at the end of a reply"))),
    }
}

/// Checks a string field: u16-length-prefixed, and without NUL bytes, which
/// the server would silently cut the string at.
fn wire_str<'a>(what: &str, s: &'a str, allow_empty: bool) -> Result<&'a [u8]> {
    if s.is_empty() && !allow_empty {
        return Err(Error::InvalidArgument(format!("{what} is empty")));
    }
    if s.len() > u16::MAX as usize {
        return Err(Error::InvalidArgument(format!("{what} is longer than 65535 bytes")));
    }
    if s.contains('\0') {
        return Err(Error::InvalidArgument(format!("{what} contains a NUL byte")));
    }
    Ok(s.as_bytes())
}

/// One QUERY_VALUES chunk, still in wire form.
struct Chunk<'a> {
    ty: ValueType,
    n: usize,
    ts: &'a [u8],
    values: &'a [u8],
    valid: Option<&'a [u8]>,
}

/// Also refuses `MANY_SERIES` as a single id: it is the marker of the many-series layout, never an id.
fn check_lengths(series: Option<&[SeriesId]>, one: SeriesId, ts: &[i64], values: usize) -> Result<()> {
    if ts.len() != values || series.is_some_and(|s| s.len() != ts.len()) {
        return Err(Error::InvalidArgument(format!(
            "column lengths differ: {} timestamps, {values} values{}",
            ts.len(),
            series.map_or(String::new(), |s| format!(", {} series", s.len()))
        )));
    }
    // a MANY_SERIES in the array itself is refused by tsdbd (unknown series); only the single id is the marker
    if series.is_none() && one == MANY_SERIES {
        return Err(Error::InvalidArgument(format!("series id {one} is reserved")));
    }
    Ok(())
}

/// Converts a range to the protocol's `[start, end)`.
pub fn bounds(r: &impl RangeBounds<i64>) -> (i64, i64) {
    let start = match r.start_bound() {
        Bound::Included(&s) => s,
        Bound::Excluded(&s) => s.saturating_add(1),
        Bound::Unbounded => i64::MIN,
    };
    let end = match r.end_bound() {
        Bound::Included(&e) => e.saturating_add(1),
        Bound::Excluded(&e) => e,
        Bound::Unbounded => i64::MAX,
    };
    (start, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(bounds(&(..)), (i64::MIN, i64::MAX));
        assert_eq!(bounds(&(5..10)), (5, 10));
        assert_eq!(bounds(&(5..=10)), (5, 11));
        assert_eq!(bounds(&(5..)), (5, i64::MAX));
        assert_eq!(bounds(&(Bound::Excluded(5), Bound::Unbounded)), (6, i64::MAX));
    }

    #[test]
    fn strings() {
        assert!(wire_str("x", "", false).is_err());
        assert!(wire_str("x", "", true).is_ok());
        assert!(wire_str("x", "a\0b", false).is_err());
        assert!(wire_str("x", &"a".repeat(65536), false).is_err());
    }

    #[test]
    fn limits() {
        assert_eq!(QueryOpts::asc().wire_limit(), Some(0));
        assert_eq!(QueryOpts::desc().limit(3).wire_limit(), Some(3));
        assert_eq!(QueryOpts::asc().limit(0).wire_limit(), None);
    }

    #[test]
    fn idemp_attempt_bump() {
        assert_ne!(generate_session(), [0u8; 16]);
        // INSERT_VALUES with IDEMP: attempt at 9 + 16 + 8 = 33
        let mut f = FrameBuf::default();
        f.begin(1, Op::InsertValues)
            .u32(1)
            .u8(ValueType::Counter.code())
            .u8(IDEMP)
            .u16(0)
            .u64(42)
            .u64(7)
            .u32(0)
            .u32(0)
            .i64(1000)
            .i64(5);
        f.finish();
        bump_frame_attempt(f.raw());
        assert_eq!(u32::from_le_bytes(f.as_bytes()[33..37].try_into().unwrap()), 1);
        bump_frame_attempt(f.raw());
        assert_eq!(u32::from_le_bytes(f.as_bytes()[33..37].try_into().unwrap()), 2);

        // DELETE_RANGE (40-byte payload): attempt at 9 + 24 + 8 = 41
        f.begin(2, Op::DeleteRange).u64(42).i64(0).i64(100).u64(8).u32(0).u32(0);
        f.finish();
        bump_frame_attempt(f.raw());
        assert_eq!(u32::from_le_bytes(f.as_bytes()[41..45].try_into().unwrap()), 1);

        // REPLACE_RANGE with IDEMP: attempt at 9 + 32 + 8 = 49
        f.begin(3, Op::ReplaceRange)
            .u32(0)
            .u8(ValueType::Int64.code())
            .u8(IDEMP)
            .u16(0)
            .u64(42)
            .i64(0)
            .i64(100)
            .u64(9)
            .u32(0)
            .u32(0);
        f.finish();
        bump_frame_attempt(f.raw());
        assert_eq!(u32::from_le_bytes(f.as_bytes()[49..53].try_into().unwrap()), 1);
    }
}

/// Statuses that mean "not applied, ask again" (and, for MOVED, elsewhere).
fn retryable(st: i32) -> bool {
    st == Status::Unavailable.code() || st == Status::Moved.code()
}

/// Generates a random non-zero 16-byte client session id for protocol 16 write idempotency.
fn generate_session() -> [u8; 16] {
    let mut s = [0u8; 16];
    if auth::random(&mut s).is_err() || s == [0u8; 16] {
        use std::hash::{BuildHasher, Hasher};
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(1, |d| d.as_nanos());
        h.write_u128(now);
        let a = h.finish();
        h.write_u64(a ^ 0x9e37_79b9_7f4a_7c15);
        let b = h.finish() | 1;
        s[..8].copy_from_slice(&a.to_le_bytes());
        s[8..].copy_from_slice(&b.to_le_bytes());
    }
    if s == [0u8; 16] {
        s[0] = 1;
    }
    s
}

/// Increments the `attempt` u32 in a kept idempotent write frame before resending.
fn bump_frame_attempt(frame: &mut [u8]) {
    if frame.len() < 9 {
        return;
    }
    let op = frame[8];
    let attempt_off = if op == Op::InsertValues as u8
        && frame.len() >= 9 + 16 + IDEMP_HEADER
        && (frame[9 + 5] & IDEMP) != 0
    {
        Some(9 + 16 + 8)
    } else if op == Op::ReplaceRange as u8
        && frame.len() >= 9 + REPLACE_HEADER + IDEMP_HEADER
        && (frame[9 + 5] & IDEMP) != 0
    {
        Some(9 + REPLACE_HEADER + 8)
    } else if op == Op::DeleteRange as u8 && frame.len() == 9 + 24 + IDEMP_HEADER {
        Some(9 + 24 + 8)
    } else {
        None
    };
    if let Some(off) = attempt_off {
        let cur = u32::from_le_bytes(frame[off..off + 4].try_into().expect("4 bytes"));
        frame[off..off + 4].copy_from_slice(&cur.saturating_add(1).to_le_bytes());
    }
}

/// Requests that are sent again after a refusal: not the handshake, the login, QUERY_MULTI and
/// FEED_SUBSCRIBE (their replies are delivered as they come) or CANCEL.
fn retained_op(op: u8) -> bool {
    ![Op::Hello, Op::AuthStart, Op::AuthContinue, Op::QueryMulti, Op::FeedSubscribe, Op::Cancel]
        .iter()
        .any(|o| *o as u8 == op)
}
