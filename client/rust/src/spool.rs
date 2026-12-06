// SPDX-License-Identifier: Apache-2.0
//! Opt-in store-and-forward offline write queue (disk spool).
//!
//! [`Spool`] accepts writes without blocking on the network, buffering them in a bounded in-memory ring
//! and spilling in FIFO order to a CRC32C-framed local disk spool directory (`spool_dir`). A background
//! drainer thread connects to `nodes`, resolves series names on every fresh connection (never relying on
//! stale session state), and drains queued writes in order (safe under tsdb's last-write-wins semantics).
//!
//! The on-disk format is identical across the C, Rust, Python, and Java clients.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(unix)]
use std::os::unix::io::AsRawFd;

use crate::SeriesId;
use crate::client::{Client, ConnectOptions, DEFAULT_COMPRESSION};
use crate::error::{Error, Result, Status};
use crate::value::{Bitmap, ColumnRef, ValueType, Values, ValuesRef};

const SEG_MAGIC: &[u8; 8] = b"TSDBSPL1";
const CUR_MAGIC: &[u8; 8] = b"TSDBCUR1";
const SEG_HDR_LEN: u64 = 16;
const FRAME_HDR_LEN: usize = 8;
const PAYLOAD_HDR_LEN: usize = 20;
const CUR_LEN: usize = 24;
const FLAG_VALID: u8 = 0x01;
const MAX_RECORD_PAYLOAD: usize = 64 << 20;
const MIN_SEG_BYTES: u64 = 4096;
const AUTO_SEG_MIN: u64 = 64 << 10;
const AUTO_SEG_MAX: u64 = 16 << 20;
const COALESCE_RECORDS: usize = 64;
const COALESCE_ROWS: usize = 65_536;
const COALESCE_BYTES: usize = 4 << 20;
const CURSOR_EVERY: u64 = 64;

/// Default maximum total queued bytes (in-memory ring + disk spool): 64 MiB.
pub const DEFAULT_SPOOL_MAX_BYTES: u64 = 64 << 20;
/// Default maximum in-memory ring bytes before spilling to disk: 4 MiB.
pub const DEFAULT_SPOOL_MEM_BYTES: u64 = 4 << 20;
/// Default initial reconnect/retry backoff for the background drainer: 100 ms.
pub const DEFAULT_SPOOL_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
/// Default maximum reconnect/retry backoff for the background drainer: 10 s.
pub const DEFAULT_SPOOL_MAX_BACKOFF: Duration = Duration::from_secs(10);
/// Default per-request retry budget on the drainer connection: 2 s.
pub const DEFAULT_SPOOL_RETRY_BUDGET: Duration = Duration::from_secs(2);

/// Behavior when total queued bytes (in-memory ring + disk spool) would exceed `max_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FullPolicy {
    /// Drop the oldest queued records so writes never block.
    #[default]
    DropOldest,
    /// Block writers until the background drainer frees enough space or [`Spool::close`] is called.
    Block,
}

/// Configuration for [`Spool::open`].
#[derive(Debug, Clone)]
pub struct SpoolOptions {
    spool_dir: PathBuf,
    max_bytes: u64,
    mem_bytes: Option<u64>,
    segment_bytes: Option<u64>,
    full_policy: FullPolicy,
    fsync: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
    retry_budget: Option<Duration>,
    compression: i32,
    connect: ConnectOptions,
}

impl SpoolOptions {
    /// Creates spool options storing spilled segments in `spool_dir` with default limits:
    /// 64 MiB `max_bytes`, 4 MiB `mem_bytes`, [`FullPolicy::DropOldest`], 100 ms..10 s backoff.
    pub fn new(spool_dir: impl Into<PathBuf>) -> SpoolOptions {
        SpoolOptions {
            spool_dir: spool_dir.into(),
            max_bytes: DEFAULT_SPOOL_MAX_BYTES,
            mem_bytes: None,
            segment_bytes: None,
            full_policy: FullPolicy::DropOldest,
            fsync: false,
            initial_backoff: DEFAULT_SPOOL_INITIAL_BACKOFF,
            max_backoff: DEFAULT_SPOOL_MAX_BACKOFF,
            retry_budget: Some(DEFAULT_SPOOL_RETRY_BUDGET),
            compression: DEFAULT_COMPRESSION,
            connect: ConnectOptions::new(),
        }
    }

    /// Maximum total queued bytes across the in-memory ring and on-disk spool segments. Must be > 0.
    pub fn max_bytes(mut self, bytes: u64) -> SpoolOptions {
        self.max_bytes = bytes;
        self
    }

    /// Maximum bytes buffered in the in-memory ring before spilling to disk (0 spills every write directly to disk).
    pub fn mem_bytes(mut self, bytes: u64) -> SpoolOptions {
        self.mem_bytes = Some(bytes);
        self
    }

    /// Target size per on-disk segment file before rotating.
    pub fn segment_bytes(mut self, bytes: u64) -> SpoolOptions {
        self.segment_bytes = Some(bytes);
        self
    }

    /// Overflow policy when total queued bytes would exceed `max_bytes` (default [`FullPolicy::DropOldest`]).
    pub fn full_policy(mut self, policy: FullPolicy) -> SpoolOptions {
        self.full_policy = policy;
        self
    }

    /// Whether to `fsync` every disk append (default `false`; combine with `mem_bytes(0)` for per-write crash
    /// durability, otherwise writes stay in the in-memory ring until spilled or `close()`). Segment rotation,
    /// cursor checkpoints, and `close()` always `fsync`.
    pub fn fsync(mut self, fsync: bool) -> SpoolOptions {
        self.fsync = fsync;
        self
    }

    /// Initial backoff delay before reconnecting or retrying after a transient failure (default 100 ms).
    pub fn initial_backoff(mut self, backoff: Duration) -> SpoolOptions {
        self.initial_backoff = backoff;
        self
    }

    /// Maximum backoff delay for exponential reconnect backoff (default 10 s).
    pub fn max_backoff(mut self, backoff: Duration) -> SpoolOptions {
        self.max_backoff = backoff;
        self
    }

    /// Per-request retry budget (`UNAVAILABLE`/`MOVED`) on the drainer connection (default `Some(2s)`).
    pub fn retry_budget(mut self, budget: Option<Duration>) -> SpoolOptions {
        self.retry_budget = budget;
        self
    }

    /// Zstd compression level for drained inserts (default [`DEFAULT_COMPRESSION`]; 0 sends plain arrays).
    pub fn compression(mut self, level: i32) -> SpoolOptions {
        self.compression = level;
        self
    }

    /// Connection options (authentication, TLS/mTLS/SNI, timeouts) used by the drainer.
    pub fn connect(mut self, connect: ConnectOptions) -> SpoolOptions {
        self.connect = connect;
        self
    }
}

/// Snapshot of a [`Spool`]'s queue depth, counters, and connection state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolStats {
    /// Records currently buffered (memory + disk) awaiting server acknowledgement.
    pub queued_records: u64,
    /// Framed bytes currently buffered (memory + disk).
    pub queued_bytes: u64,
    /// Framed bytes currently held in the in-memory ring.
    pub mem_bytes: u64,
    /// Unread framed bytes currently stored in on-disk segments.
    pub disk_bytes: u64,
    /// Number of on-disk segment files currently present.
    pub disk_segments: u64,
    /// Records successfully acknowledged by the server since open.
    pub drained_records: u64,
    /// Framed bytes successfully acknowledged by the server since open.
    pub drained_bytes: u64,
    /// Records dropped due to [`FullPolicy::DropOldest`].
    pub dropped_records: u64,
    /// Framed bytes dropped due to [`FullPolicy::DropOldest`].
    pub dropped_bytes: u64,
    /// Records permanently rejected by the server (`DROPPED` or `INVALID`); other server/network errors retry
    /// with backoff and appear in `last_error`.
    pub rejected_records: u64,
    /// Corrupt or truncated tail frames recovered on open.
    pub corrupt_frames: u64,
    /// Number of successful connections established by the drainer.
    pub reconnects: u64,
    /// Whether the drainer currently holds a live connection.
    pub connected: bool,
    /// Last error code observed by the drainer (0 when healthy).
    pub last_error_code: i32,
    /// Human-readable description of the last drainer error, if any.
    pub last_error: Option<String>,
}

// ------------------------------------------------------------------ CRC32C (Castagnoli)

fn crc32c_table() -> &'static [u32; 256] {
    static TAB: OnceLock<[u32; 256]> = OnceLock::new();
    TAB.get_or_init(|| {
        let mut t = [0u32; 256];
        for i in 0..256u32 {
            let mut c = i;
            for _ in 0..8 {
                c = if c & 1 != 0 { 0x82f6_3b78 ^ (c >> 1) } else { c >> 1 };
            }
            t[i as usize] = c;
        }
        t
    })
}

fn crc32c_update(crc: u32, data: &[u8]) -> u32 {
    let tab = crc32c_table();
    let mut c = !crc;
    for &b in data {
        c = tab[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c_update(0, data)
}

fn frame_crc32c(payload_len: u32, payload: &[u8]) -> u32 {
    let c = crc32c_update(0, &payload_len.to_le_bytes());
    crc32c_update(c, payload)
}

// ------------------------------------------------------------------ file I/O helpers

fn pread_exact_or_eof(f: &File, mut buf: &mut [u8], mut off: u64) -> io::Result<usize> {
    let mut total = 0usize;
    while !buf.is_empty() {
        #[cfg(unix)]
        let r = f.read_at(buf, off);
        #[cfg(not(unix))]
        let r = {
            use std::io::{Read, Seek, SeekFrom};
            let mut fref = f;
            fref.seek(SeekFrom::Start(off))?;
            fref.read(buf)
        };
        match r {
            Ok(0) => break,
            Ok(n) => {
                total += n;
                off += n as u64;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

fn pwrite_all(f: &File, mut buf: &[u8], mut off: u64) -> io::Result<()> {
    while !buf.is_empty() {
        #[cfg(unix)]
        let r = f.write_at(buf, off);
        #[cfg(not(unix))]
        let r = {
            use std::io::{Seek, SeekFrom, Write};
            let mut fref = f;
            fref.seek(SeekFrom::Start(off))?;
            fref.write(buf)
        };
        match r {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "short write")),
            Ok(n) => {
                off += n as u64;
                buf = &buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn fsync_dir(dir: &Path) {
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
}

#[cfg(unix)]
struct DirLock {
    _file: File,
    local_key: Option<(u64, u64)>,
}

#[cfg(not(unix))]
struct DirLock {
    _file: File,
}

#[cfg(unix)]
fn local_lock_set() -> &'static Mutex<std::collections::HashSet<(u64, u64)>> {
    static SET: OnceLock<Mutex<std::collections::HashSet<(u64, u64)>>> = OnceLock::new();
    SET.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

#[cfg(unix)]
impl Drop for DirLock {
    fn drop(&mut self) {
        if let Some(key) = self.local_key.take() {
            local_lock_set().lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
        }
    }
}

fn try_lock_exclusive(f: File) -> Result<DirLock> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let fl = libc::flock {
            l_type: libc::F_WRLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        #[cfg(target_os = "linux")]
        {
            let rc = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_OFD_SETLK, &fl) };
            if rc == 0 {
                return Ok(DirLock { _file: f, local_key: None });
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EACCES) || err.raw_os_error() == Some(libc::EAGAIN) {
                return Err(Error::Server(Status::Locked));
            }
            if err.raw_os_error() != Some(libc::EINVAL) {
                return Err(Error::Io(err));
            }
        }
        let meta = f.metadata()?;
        let key = (meta.dev(), meta.ino());
        {
            let mut set = local_lock_set().lock().unwrap_or_else(|e| e.into_inner());
            if !set.insert(key) {
                return Err(Error::Server(Status::Locked));
            }
        }
        let rc = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_SETLK, &fl) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            local_lock_set().lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
            if err.raw_os_error() == Some(libc::EACCES) || err.raw_os_error() == Some(libc::EAGAIN) {
                return Err(Error::Server(Status::Locked));
            }
            return Err(Error::Io(err));
        }
        Ok(DirLock { _file: f, local_key: Some(key) })
    }
    #[cfg(not(unix))]
    {
        Ok(DirLock { _file: f })
    }
}

// ------------------------------------------------------------------ record encoding / decoding

struct ParsedHeader {
    seq: u64,
    value_type: ValueType,
    has_valid: bool,
    name_range: (usize, usize),
    path_range: (usize, usize),
    row_count: usize,
    ts_off: usize,
    vals_off: usize,
    valid_off: usize,
}

fn parse_payload(payload: &[u8]) -> Option<ParsedHeader> {
    if payload.len() < PAYLOAD_HDR_LEN {
        return None;
    }
    let seq = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let vt = ValueType::from_code(payload[8])?;
    let flags = payload[9];
    let name_len = u16::from_le_bytes(payload[10..12].try_into().ok()?) as usize;
    let path_len = u16::from_le_bytes(payload[12..14].try_into().ok()?) as usize;
    let reserved = u16::from_le_bytes(payload[14..16].try_into().ok()?);
    let row_count = u32::from_le_bytes(payload[16..20].try_into().ok()?) as usize;

    if seq == 0 || (flags & !FLAG_VALID) != 0 || reserved != 0 || name_len == 0 || row_count == 0 {
        return None;
    }
    let has_valid = (flags & FLAG_VALID) != 0;
    let ts_bytes = row_count.checked_mul(8)?;
    let val_bytes = row_count.checked_mul(vt.wire_width())?;
    let valid_bytes = if has_valid { row_count.div_ceil(8) } else { 0 };
    let need = PAYLOAD_HDR_LEN
        .checked_add(name_len)?
        .checked_add(path_len)?
        .checked_add(ts_bytes)?
        .checked_add(val_bytes)?
        .checked_add(valid_bytes)?;
    if need != payload.len() {
        return None;
    }
    let name_start = PAYLOAD_HDR_LEN;
    let name_end = name_start + name_len;
    let path_start = name_end;
    let path_end = path_start + path_len;
    let name_bytes = &payload[name_start..name_end];
    if name_bytes.contains(&0) || std::str::from_utf8(name_bytes).is_err() {
        return None;
    }
    let path_bytes = &payload[path_start..path_end];
    if path_bytes.contains(&0) || std::str::from_utf8(path_bytes).is_err() {
        return None;
    }
    let ts_off = path_end;
    let vals_off = ts_off + ts_bytes;
    let valid_off = vals_off + val_bytes;
    Some(ParsedHeader {
        seq,
        value_type: vt,
        has_valid,
        name_range: (name_start, name_end),
        path_range: (path_start, path_end),
        row_count,
        ts_off,
        vals_off,
        valid_off,
    })
}

fn encode_frame_unseq(series: &str, path: Option<&str>, ts: &[i64], col: ColumnRef<'_>) -> Result<Vec<u8>> {
    let n = ts.len();
    let vt = col.values.value_type();
    let name_bytes = series.as_bytes();
    let path_bytes = path.unwrap_or("").as_bytes();
    let has_valid = col.valid.is_some();
    let ts_bytes = n.checked_mul(8).ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    let val_bytes =
        n.checked_mul(vt.wire_width()).ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    let valid_bytes = if has_valid { n.div_ceil(8) } else { 0 };
    let payload_len = PAYLOAD_HDR_LEN
        .checked_add(name_bytes.len())
        .and_then(|v| v.checked_add(path_bytes.len()))
        .and_then(|v| v.checked_add(ts_bytes))
        .and_then(|v| v.checked_add(val_bytes))
        .and_then(|v| v.checked_add(valid_bytes))
        .ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    if payload_len > MAX_RECORD_PAYLOAD || n > u32::MAX as usize {
        return Err(Error::InvalidArgument(format!("record payload {payload_len} exceeds limit")));
    }

    let mut frame = Vec::with_capacity(FRAME_HDR_LEN + payload_len);
    frame.extend_from_slice(&(payload_len as u32).to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes()); // crc32c placeholder
    frame.extend_from_slice(&0u64.to_le_bytes()); // seq placeholder
    frame.push(vt.code());
    frame.push(if has_valid { FLAG_VALID } else { 0 });
    frame.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    frame.extend_from_slice(&(path_bytes.len() as u16).to_le_bytes());
    frame.extend_from_slice(&0u16.to_le_bytes());
    frame.extend_from_slice(&(n as u32).to_le_bytes());
    frame.extend_from_slice(name_bytes);
    frame.extend_from_slice(path_bytes);
    for &t in ts {
        frame.extend_from_slice(&t.to_le_bytes());
    }
    col.values.put(&mut frame, 0, n);
    if let Some(bm) = col.valid {
        let b = bm.as_bytes();
        frame.extend_from_slice(&b[..valid_bytes]);
        let rem = n & 7;
        if rem != 0 {
            let last = frame.len() - 1;
            frame[last] &= (1u8 << rem) - 1;
        }
    }
    Ok(frame)
}

fn stamp_frame_seq(frame: &mut [u8], seq: u64) {
    let payload_len = (frame.len() - FRAME_HDR_LEN) as u32;
    frame[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].copy_from_slice(&seq.to_le_bytes());
    let crc = frame_crc32c(payload_len, &frame[FRAME_HDR_LEN..]);
    frame[4..8].copy_from_slice(&crc.to_le_bytes());
}

// ------------------------------------------------------------------ internal state

struct MemRec {
    seq: u64,
    frame: Vec<u8>,
}

struct DiskSeg {
    id: u64,
    read_off: u64,
    write_off: u64,
    records: u64,
}

struct PeekRec {
    seq: u64,
    payload: Vec<u8>,
    hdr: ParsedHeader,
}

impl PeekRec {
    fn name(&self) -> &str {
        std::str::from_utf8(&self.payload[self.hdr.name_range.0..self.hdr.name_range.1]).unwrap_or("")
    }

    fn path(&self) -> &str {
        std::str::from_utf8(&self.payload[self.hdr.path_range.0..self.hdr.path_range.1]).unwrap_or("")
    }

    fn same_series(&self, other: &PeekRec) -> bool {
        self.hdr.value_type == other.hdr.value_type && self.name() == other.name() && self.path() == other.path()
    }
}

struct SpoolState {
    closed: bool,
    flush_nudge: bool,
    lock_file: Option<DirLock>,

    ring: VecDeque<MemRec>,
    mem_bytes: u64,

    segs: VecDeque<DiskSeg>,
    read_file: Option<File>,
    write_file: Option<File>,
    disk_bytes: u64,
    next_seg_id: u64,

    next_seq: u64,
    acked_seq: u64,
    persisted_acked_seq: u64,
    acks_since_cursor: u64,
    cursor_dirty: bool,

    queued_records: u64,
    drained_records: u64,
    drained_bytes: u64,
    dropped_records: u64,
    dropped_bytes: u64,
    rejected_records: u64,
    corrupt_frames: u64,
    reconnects: u64,
    connected: bool,
    last_error_code: i32,
    last_error: Option<String>,
}

struct SpoolInner {
    nodes: String,
    spool_dir: PathBuf,
    max_bytes: u64,
    mem_limit: u64,
    segment_bytes: u64,
    full_policy: FullPolicy,
    fsync_writes: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
    retry_budget: Option<Duration>,
    compression: i32,
    connect: ConnectOptions,

    state: Mutex<SpoolState>,
    drain_cv: Condvar,
    space_cv: Condvar,
    flush_cv: Condvar,
}

impl SpoolInner {
    fn seg_path(&self, id: u64) -> PathBuf {
        self.spool_dir.join(format!("seg-{id:016x}.spool"))
    }

    fn write_cursor(&self, acked_seq: u64) -> io::Result<()> {
        let tmp = self.spool_dir.join("cursor.spool.tmp");
        let cur = self.spool_dir.join("cursor.spool");
        let mut buf = [0u8; CUR_LEN];
        buf[0..8].copy_from_slice(CUR_MAGIC);
        buf[8..16].copy_from_slice(&acked_seq.to_le_bytes());
        buf[16..20].copy_from_slice(&0u32.to_le_bytes());
        let crc = crc32c(&buf[0..20]);
        buf[20..24].copy_from_slice(&crc.to_le_bytes());

        let f = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp)?;
        pwrite_all(&f, &buf, 0)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, &cur)?;
        fsync_dir(&self.spool_dir);
        Ok(())
    }

    fn read_cursor(&self) -> u64 {
        let cur = self.spool_dir.join("cursor.spool");
        let Ok(bytes) = fs::read(&cur) else { return 0 };
        if bytes.len() != CUR_LEN || &bytes[0..8] != CUR_MAGIC {
            return 0;
        }
        if u32::from_le_bytes(bytes[16..20].try_into().unwrap()) != 0 {
            return 0;
        }
        let want = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
        if crc32c(&bytes[0..20]) != want {
            return 0;
        }
        u64::from_le_bytes(bytes[8..16].try_into().unwrap())
    }

    fn ensure_read_file<'a>(&self, st: &'a mut SpoolState) -> io::Result<Option<&'a File>> {
        if st.segs.is_empty() {
            return Ok(None);
        }
        if st.segs.len() == 1 {
            return Ok(st.write_file.as_ref());
        }
        if st.read_file.is_none() {
            let p = self.seg_path(st.segs[0].id);
            st.read_file = Some(File::open(&p)?);
        }
        Ok(st.read_file.as_ref())
    }

    fn create_new_segment(&self, st: &mut SpoolState) -> io::Result<()> {
        // Create and initialize the new segment BEFORE releasing st.write_file so a failure (e.g. ENOSPC)
        // leaves the existing active segment handle intact and usable.
        let id = st.next_seg_id;
        let p = self.seg_path(id);
        let f = OpenOptions::new().create(true).read(true).write(true).truncate(true).open(&p)?;
        let mut hdr = [0u8; SEG_HDR_LEN as usize];
        hdr[0..8].copy_from_slice(SEG_MAGIC);
        hdr[8..12].copy_from_slice(&0u32.to_le_bytes());
        let crc = crc32c(&hdr[0..12]);
        hdr[12..16].copy_from_slice(&crc.to_le_bytes());
        if let Err(e) = pwrite_all(&f, &hdr, 0) {
            drop(f);
            let _ = fs::remove_file(&p);
            return Err(e);
        }
        if self.fsync_writes {
            if let Err(e) = f.sync_all() {
                drop(f);
                let _ = fs::remove_file(&p);
                return Err(e);
            }
            fsync_dir(&self.spool_dir);
        }
        if let Some(wf) = st.write_file.replace(f) {
            let _ = wf.sync_all();
        }
        st.next_seg_id = id + 1;
        st.segs.push_back(DiskSeg { id, read_off: SEG_HDR_LEN, write_off: SEG_HDR_LEN, records: 0 });
        Ok(())
    }

    fn unlink_oldest_segment(&self, st: &mut SpoolState) {
        let Some(seg) = st.segs.pop_front() else { return };
        st.read_file = None;
        if st.segs.is_empty() {
            st.write_file = None;
        }
        let _ = fs::remove_file(self.seg_path(seg.id));
    }

    fn append_frame_to_disk(&self, st: &mut SpoolState, frame: &[u8]) -> io::Result<()> {
        let need_new = match st.segs.back() {
            None => true,
            Some(cur) => cur.records > 0 && cur.write_off + frame.len() as u64 > self.segment_bytes,
        };
        if need_new {
            self.create_new_segment(st)?;
        }
        let write_off = st.segs.back().unwrap().write_off;
        let wf = st.write_file.as_ref().unwrap();
        if let Err(e) = pwrite_all(wf, frame, write_off) {
            let _ = wf.set_len(write_off);
            return Err(e);
        }
        if self.fsync_writes {
            if let Err(e) = wf.sync_all() {
                let _ = wf.set_len(write_off);
                return Err(e);
            }
        }
        let cur = st.segs.back_mut().unwrap();
        cur.write_off += frame.len() as u64;
        cur.records += 1;
        st.disk_bytes += frame.len() as u64;
        Ok(())
    }

    fn spill_ring_to_disk(&self, st: &mut SpoolState, force_fsync: bool) -> io::Result<()> {
        while let Some(rec) = st.ring.front() {
            let frame = rec.frame.clone();
            self.append_frame_to_disk(st, &frame)?;
            let popped = st.ring.pop_front().unwrap();
            st.mem_bytes -= popped.frame.len() as u64;
        }
        if force_fsync {
            if let Some(wf) = st.write_file.as_ref() {
                wf.sync_all()?;
            }
            fsync_dir(&self.spool_dir);
        }
        Ok(())
    }

    fn evict_oldest(&self, st: &mut SpoolState, need: u64) -> io::Result<()> {
        let mut freed = 0u64;
        while freed < need && !st.segs.is_empty() {
            let seg_rem = st.segs[0].write_off - st.segs[0].read_off;
            let seg_recs = st.segs[0].records;
            if seg_rem == 0 || seg_recs == 0 {
                self.unlink_oldest_segment(st);
                continue;
            }
            if seg_rem <= need - freed {
                st.disk_bytes -= seg_rem;
                st.queued_records -= seg_recs;
                st.dropped_records += seg_recs;
                st.dropped_bytes += seg_rem;
                freed += seg_rem;
                self.unlink_oldest_segment(st);
                continue;
            }
            let read_off = st.segs[0].read_off;
            let mut hdr16 = [0u8; FRAME_HDR_LEN + 8];
            let got = match self.ensure_read_file(st)? {
                Some(f) => pread_exact_or_eof(f, &mut hdr16, read_off).unwrap_or(0),
                None => 0,
            };
            if got != hdr16.len() {
                st.disk_bytes -= seg_rem;
                st.queued_records -= seg_recs;
                st.dropped_records += seg_recs;
                st.dropped_bytes += seg_rem;
                freed += seg_rem;
                self.unlink_oldest_segment(st);
                continue;
            }
            let plen = u32::from_le_bytes(hdr16[0..4].try_into().unwrap()) as u64;
            let rseq = u64::from_le_bytes(hdr16[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].try_into().unwrap());
            let flen = (FRAME_HDR_LEN as u64 + plen).min(seg_rem);
            st.segs[0].read_off += flen;
            st.segs[0].records -= 1;
            st.disk_bytes -= flen;
            st.queued_records -= 1;
            st.dropped_records += 1;
            st.dropped_bytes += flen;
            if rseq > st.acked_seq {
                st.acked_seq = rseq;
                st.cursor_dirty = true;
            }
            freed += flen;
            if st.segs[0].read_off >= st.segs[0].write_off || st.segs[0].records == 0 {
                self.unlink_oldest_segment(st);
            }
        }

        while freed < need {
            let Some(rec) = st.ring.pop_front() else { break };
            let flen = rec.frame.len() as u64;
            st.mem_bytes -= flen;
            st.queued_records -= 1;
            st.dropped_records += 1;
            st.dropped_bytes += flen;
            if rec.seq > st.acked_seq {
                st.acked_seq = rec.seq;
            }
            freed += flen;
        }

        if freed > 0 {
            self.space_cv.notify_all();
            self.flush_cv.notify_all();
        }
        Ok(())
    }

    fn peek_batch(&self, st: &mut SpoolState) -> std::result::Result<Vec<PeekRec>, Status> {
        let mut batch: Vec<PeekRec> = Vec::new();
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;

        while st.segs.front().is_some_and(|s| s.records == 0 || s.read_off >= s.write_off) {
            self.unlink_oldest_segment(st);
        }

        if !st.segs.is_empty() {
            let write_off = st.segs[0].write_off;
            let mut off = st.segs[0].read_off;
            let f = match self.ensure_read_file(st) {
                Ok(Some(f)) => f,
                _ => return Err(Status::Io),
            };
            while off < write_off && batch.len() < COALESCE_RECORDS {
                let mut fhdr = [0u8; FRAME_HDR_LEN];
                match pread_exact_or_eof(f, &mut fhdr, off) {
                    Ok(n) if n == FRAME_HDR_LEN => {}
                    _ => return if !batch.is_empty() { Ok(batch) } else { Err(Status::Io) },
                }
                let plen = u32::from_le_bytes(fhdr[0..4].try_into().unwrap()) as usize;
                let want_crc = u32::from_le_bytes(fhdr[4..8].try_into().unwrap());
                if !(PAYLOAD_HDR_LEN..=MAX_RECORD_PAYLOAD).contains(&plen)
                    || off + FRAME_HDR_LEN as u64 + plen as u64 > write_off
                {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                }
                if !batch.is_empty() && total_bytes + plen > COALESCE_BYTES {
                    break;
                }
                let mut payload = vec![0u8; plen];
                match pread_exact_or_eof(f, &mut payload, off + FRAME_HDR_LEN as u64) {
                    Ok(n) if n == plen => {}
                    _ => return if !batch.is_empty() { Ok(batch) } else { Err(Status::Io) },
                }
                if frame_crc32c(plen as u32, &payload) != want_crc {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                }
                let Some(hdr) = parse_payload(&payload) else {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                };
                let rec = PeekRec { seq: hdr.seq, payload, hdr };
                if let Some(first) = batch.first() {
                    if !first.same_series(&rec) || total_rows + rec.hdr.row_count > COALESCE_ROWS {
                        break;
                    }
                }
                total_rows += rec.hdr.row_count;
                total_bytes += plen;
                off += (FRAME_HDR_LEN + plen) as u64;
                batch.push(rec);
            }
        } else {
            for mr in &st.ring {
                if batch.len() >= COALESCE_RECORDS {
                    break;
                }
                let payload = &mr.frame[FRAME_HDR_LEN..];
                if !batch.is_empty() && total_bytes + payload.len() > COALESCE_BYTES {
                    break;
                }
                let Some(hdr) = parse_payload(payload) else {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                };
                let rec = PeekRec { seq: hdr.seq, payload: payload.to_vec(), hdr };
                if let Some(first) = batch.first() {
                    if !first.same_series(&rec) || total_rows + rec.hdr.row_count > COALESCE_ROWS {
                        break;
                    }
                }
                total_rows += rec.hdr.row_count;
                total_bytes += rec.payload.len();
                batch.push(rec);
            }
        }
        Ok(batch)
    }

    fn ack_up_to(&self, st: &mut SpoolState, up_to_seq: u64, rejected: bool) {
        if up_to_seq > st.acked_seq {
            st.acked_seq = up_to_seq;
        }
        let mut unlinked = false;
        let mut disk_popped = 0u64;
        let mut popped = 0u64;

        while !st.segs.is_empty() {
            if st.segs[0].read_off >= st.segs[0].write_off || st.segs[0].records == 0 {
                self.unlink_oldest_segment(st);
                unlinked = true;
                continue;
            }
            let read_off = st.segs[0].read_off;
            let write_off = st.segs[0].write_off;
            let mut hdr16 = [0u8; FRAME_HDR_LEN + 8];
            let ok = match self.ensure_read_file(st) {
                Ok(Some(f)) => pread_exact_or_eof(f, &mut hdr16, read_off).map(|n| n == hdr16.len()).unwrap_or(false),
                _ => false,
            };
            if !ok {
                break;
            }
            let plen = u32::from_le_bytes(hdr16[0..4].try_into().unwrap()) as u64;
            let rseq = u64::from_le_bytes(hdr16[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].try_into().unwrap());
            if rseq > st.acked_seq {
                break;
            }
            let flen = (FRAME_HDR_LEN as u64 + plen).min(write_off - read_off);
            st.segs[0].read_off += flen;
            st.segs[0].records -= 1;
            st.disk_bytes -= flen;
            st.queued_records -= 1;
            if rejected {
                st.rejected_records += 1;
            } else {
                st.drained_records += 1;
                st.drained_bytes += flen;
            }
            disk_popped += 1;
            popped += 1;
            if st.segs[0].read_off >= st.segs[0].write_off || st.segs[0].records == 0 {
                self.unlink_oldest_segment(st);
                unlinked = true;
            }
        }

        while let Some(front) = st.ring.front() {
            if front.seq > st.acked_seq {
                break;
            }
            let rec = st.ring.pop_front().unwrap();
            let flen = rec.frame.len() as u64;
            st.mem_bytes -= flen;
            st.queued_records -= 1;
            if rejected {
                st.rejected_records += 1;
            } else {
                st.drained_records += 1;
                st.drained_bytes += flen;
            }
            popped += 1;
        }

        if disk_popped > 0 || unlinked {
            st.cursor_dirty = true;
            st.acks_since_cursor += disk_popped;
            if st.acked_seq > st.persisted_acked_seq
                && (unlinked || st.segs.is_empty() || st.acks_since_cursor >= CURSOR_EVERY)
                && self.write_cursor(st.acked_seq).is_ok()
            {
                st.persisted_acked_seq = st.acked_seq;
                st.acks_since_cursor = 0;
                st.cursor_dirty = false;
            }
        }

        if popped > 0 {
            self.space_cv.notify_all();
            self.flush_cv.notify_all();
        }
    }

    fn recover(&self, st: &mut SpoolState) -> Result<()> {
        let _ = fs::remove_file(self.spool_dir.join("cursor.spool.tmp"));
        st.acked_seq = self.read_cursor();
        st.persisted_acked_seq = st.acked_seq;

        let mut ids: Vec<u64> = Vec::new();
        for entry in fs::read_dir(&self.spool_dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            if let Some(s) = fname.to_str() {
                if let Some(id) = parse_seg_filename(s) {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();

        let mut max_seq = st.acked_seq;
        let mut max_seg_id = 0u64;

        for id in ids {
            max_seg_id = max_seg_id.max(id);
            let p = self.seg_path(id);
            let Ok(f) = OpenOptions::new().read(true).write(true).open(&p) else {
                continue;
            };
            let mut hdr = [0u8; SEG_HDR_LEN as usize];
            let hdr_ok = pread_exact_or_eof(&f, &mut hdr, 0).map(|n| n == hdr.len()).unwrap_or(false)
                && &hdr[0..8] == SEG_MAGIC
                && u32::from_le_bytes(hdr[8..12].try_into().unwrap()) == 0
                && u32::from_le_bytes(hdr[12..16].try_into().unwrap()) == crc32c(&hdr[0..12]);
            if !hdr_ok {
                drop(f);
                let _ = fs::remove_file(&p);
                st.corrupt_frames += 1;
                continue;
            }

            let mut off = SEG_HDR_LEN;
            let mut read_off = SEG_HDR_LEN;
            let mut valid_records = 0u64;
            let mut seen_unacked = false;

            loop {
                let mut fhdr = [0u8; FRAME_HDR_LEN];
                let got = pread_exact_or_eof(&f, &mut fhdr, off)?;
                if got == 0 {
                    break;
                }
                if got < FRAME_HDR_LEN {
                    let _ = f.set_len(off);
                    st.corrupt_frames += 1;
                    break;
                }
                let plen = u32::from_le_bytes(fhdr[0..4].try_into().unwrap()) as usize;
                let want_crc = u32::from_le_bytes(fhdr[4..8].try_into().unwrap());
                if !(PAYLOAD_HDR_LEN..=MAX_RECORD_PAYLOAD).contains(&plen) {
                    let _ = f.set_len(off);
                    st.corrupt_frames += 1;
                    break;
                }
                let mut payload = vec![0u8; plen];
                let pgot = pread_exact_or_eof(&f, &mut payload, off + FRAME_HDR_LEN as u64)?;
                if pgot != plen || frame_crc32c(plen as u32, &payload) != want_crc {
                    let _ = f.set_len(off);
                    st.corrupt_frames += 1;
                    break;
                }
                let Some(parsed) = parse_payload(&payload) else {
                    let _ = f.set_len(off);
                    st.corrupt_frames += 1;
                    break;
                };

                max_seq = max_seq.max(parsed.seq);
                let flen = (FRAME_HDR_LEN + plen) as u64;
                if !seen_unacked && parsed.seq <= st.acked_seq {
                    read_off = off + flen;
                } else {
                    seen_unacked = true;
                    valid_records += 1;
                }
                off += flen;
            }

            drop(f);
            if valid_records == 0 {
                let _ = fs::remove_file(&p);
                continue;
            }
            st.segs.push_back(DiskSeg { id, read_off, write_off: off, records: valid_records });
            st.disk_bytes += off - read_off;
            st.queued_records += valid_records;
        }

        st.next_seq = max_seq + 1;
        st.next_seg_id = max_seg_id + 1;

        if let Some(last) = st.segs.back() {
            let p = self.seg_path(last.id);
            st.write_file = Some(OpenOptions::new().read(true).write(true).open(&p)?);
            if st.segs.len() > 1 {
                let fp = self.seg_path(st.segs[0].id);
                st.read_file = Some(File::open(&fp)?);
            }
        }

        if self.full_policy == FullPolicy::DropOldest && st.disk_bytes > self.max_bytes {
            let over = st.disk_bytes - self.max_bytes;
            self.evict_oldest(st, over)?;
        }
        Ok(())
    }
}

fn parse_seg_filename(name: &str) -> Option<u64> {
    if name.len() != 26 || !name.starts_with("seg-") || !name.ends_with(".spool") {
        return None;
    }
    let hex = &name[4..20];
    if !hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    let id = u64::from_str_radix(hex, 16).ok()?;
    if id == 0 { None } else { Some(id) }
}

// ------------------------------------------------------------------ drainer thread

fn send_batch(
    conn: &mut Client,
    cache: &mut HashMap<(String, ValueType, String), SeriesId>,
    batch: &[PeekRec],
) -> Result<()> {
    let first = &batch[0];
    let name = first.name();
    let path = first.path();
    let vt = first.hdr.value_type;
    let key = (name.to_owned(), vt, path.to_owned());

    let sid = if let Some(&id) = cache.get(&key) {
        id
    } else {
        let p = if path.is_empty() { None } else { Some(path) };
        let id = conn.series_create(name, vt, p)?;
        cache.insert(key, id);
        id
    };

    let total_rows: usize = batch.iter().map(|r| r.hdr.row_count).sum();
    let any_nulls = batch.iter().any(|r| r.hdr.has_valid);

    let mut ts_all = Vec::with_capacity(total_rows);
    let mut vals_all = Values::new(vt);
    let mut valid_all = if any_nulls { Some(Bitmap::default()) } else { None };

    for r in batch {
        let n = r.hdr.row_count;
        let ts_slice = &r.payload[r.hdr.ts_off..r.hdr.vals_off];
        for c in ts_slice.chunks_exact(8) {
            ts_all.push(i64::from_le_bytes(c.try_into().unwrap()));
        }
        let val_slice = &r.payload[r.hdr.vals_off..r.hdr.valid_off];
        vals_all.extend_wire(val_slice);
        if let Some(bm) = valid_all.as_mut() {
            if r.hdr.has_valid {
                bm.extend_from_wire(&r.payload[r.hdr.valid_off..], n);
            } else {
                bm.extend_valid(n);
            }
        }
    }

    if let (Values::Float32(fv), None) = (&vals_all, &valid_all) {
        conn.insert_series(sid, &ts_all, fv)
    } else {
        let col = ColumnRef { values: vals_all.as_ref(), valid: valid_all.as_ref() };
        conn.insert_series_values(sid, &ts_all, col)
    }
}

fn is_permanent_record_error(e: &Error) -> bool {
    matches!(e, Error::Server(Status::Dropped | Status::Invalid))
}

fn jitter_duration(base: Duration, rng: &mut u64) -> Duration {
    let ms = base.as_millis() as u64;
    if ms <= 1 {
        return base;
    }
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    let span = (ms / 5) as i64;
    if span <= 0 {
        return base;
    }
    let delta = (*rng % (2 * span as u64 + 1)) as i64 - span;
    let out = (ms as i64 + delta).max(1) as u64;
    Duration::from_millis(out)
}

fn sleep_backoff(inner: &SpoolInner, wait: Duration) {
    if wait.is_zero() {
        return;
    }
    let deadline = Instant::now() + wait;
    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
    while !st.closed && !st.flush_nudge {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let (guard, timeout) = inner.drain_cv.wait_timeout(st, deadline - now).unwrap_or_else(|e| e.into_inner());
        st = guard;
        if timeout.timed_out() {
            break;
        }
    }
    st.flush_nudge = false;
}

fn drainer_loop(inner: Arc<SpoolInner>) {
    let mut conn: Option<Client> = None;
    let mut cache: HashMap<(String, ValueType, String), SeriesId> = HashMap::new();
    let mut backoff = inner.initial_backoff;
    let mut rng = (Arc::as_ptr(&inner) as u64) ^ 0x9e37_79b9_7f4a_7c15;
    if rng == 0 {
        rng = 1;
    }

    loop {
        let batch_res = {
            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
            while !st.closed && st.queued_records == 0 {
                st = inner.drain_cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
            if st.closed {
                break;
            }
            let r = inner.peek_batch(&mut st);
            if r.as_ref().is_err_and(|&s| s == Status::Corrupt) && !st.segs.is_empty() {
                let seg_rem = st.segs[0].write_off - st.segs[0].read_off;
                let seg_recs = st.segs[0].records;
                st.disk_bytes -= seg_rem;
                st.queued_records -= seg_recs;
                st.dropped_records += seg_recs;
                st.dropped_bytes += seg_rem;
                st.corrupt_frames += 1;
                inner.unlink_oldest_segment(&mut st);
                inner.space_cv.notify_all();
                if st.queued_records == 0 {
                    inner.flush_cv.notify_all();
                }
            }
            r
        };

        let batch = match batch_res {
            Ok(b) if !b.is_empty() => b,
            Err(Status::Corrupt) => continue,
            _ => {
                sleep_backoff(&inner, Duration::from_millis(50));
                continue;
            }
        };

        if conn.is_none() {
            match Client::connect_nodes(&inner.nodes, &inner.connect) {
                Ok(mut c) => {
                    let _ = c.set_retry(inner.retry_budget);
                    let _ = c.set_compression(inner.compression);
                    cache.clear();
                    backoff = inner.initial_backoff;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.connected = true;
                    st.reconnects += 1;
                    st.last_error_code = 0;
                    st.last_error = None;
                    conn = Some(c);
                }
                Err(e) => {
                    {
                        let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.connected = false;
                        st.last_error_code = e.code();
                        st.last_error = Some(e.to_string());
                    }
                    let wait = jitter_duration(backoff, &mut rng);
                    backoff = backoff.saturating_mul(2).min(inner.max_backoff);
                    sleep_backoff(&inner, wait);
                    continue;
                }
            }
        }

        let c = conn.as_mut().unwrap();
        match send_batch(c, &mut cache, &batch) {
            Ok(()) => {
                let last_seq = batch.last().unwrap().seq;
                let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                st.last_error_code = 0;
                st.last_error = None;
                inner.ack_up_to(&mut st, last_seq, false);
                backoff = inner.initial_backoff;
                continue;
            }
            Err(e) if is_permanent_record_error(&e) => {
                if batch.len() == 1 {
                    let seq = batch[0].seq;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.last_error_code = e.code();
                    st.last_error = Some(e.to_string());
                    inner.ack_up_to(&mut st, seq, true);
                    continue;
                }
                let mut transient: Option<Error> = None;
                for rec in &batch {
                    match send_batch(c, &mut cache, std::slice::from_ref(rec)) {
                        Ok(()) => {
                            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.last_error_code = 0;
                            st.last_error = None;
                            inner.ack_up_to(&mut st, rec.seq, false);
                        }
                        Err(ie) if is_permanent_record_error(&ie) => {
                            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.last_error_code = ie.code();
                            st.last_error = Some(ie.to_string());
                            inner.ack_up_to(&mut st, rec.seq, true);
                        }
                        Err(ie) => {
                            transient = Some(ie);
                            break;
                        }
                    }
                }
                let Some(te) = transient else {
                    continue;
                };
                conn = None;
                cache.clear();
                {
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.connected = false;
                    st.last_error_code = te.code();
                    st.last_error = Some(te.to_string());
                }
            }
            Err(e) => {
                conn = None;
                cache.clear();
                {
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.connected = false;
                    st.last_error_code = e.code();
                    st.last_error = Some(e.to_string());
                }
            }
        }

        let wait = jitter_duration(backoff, &mut rng);
        backoff = backoff.saturating_mul(2).min(inner.max_backoff);
        sleep_backoff(&inner, wait);
    }

    drop(conn);
    cache.clear();
}

// ------------------------------------------------------------------ public Spool handle

/// Thread-safe, store-and-forward offline write spool.
///
/// Writes append to a bounded in-memory ring and spill to CRC32C-framed segment files in `spool_dir`
/// while the server is unreachable or slow, then drain in FIFO order on reconnect. Series names are
/// resolved on every fresh connection so stale session state is never relied upon.
pub struct Spool {
    inner: Arc<SpoolInner>,
    drainer: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for Spool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spool")
            .field("nodes", &self.inner.nodes)
            .field("spool_dir", &self.inner.spool_dir)
            .field("stats", &self.stats())
            .finish()
    }
}

impl Spool {
    /// Opens (or recovers) a spool in `opts.spool_dir` targeting `nodes` (`"host:port"` or comma-separated list).
    ///
    /// Does not require any node to be reachable at open time. Acquires an exclusive advisory lock on
    /// `spool_dir/spool.lock` (returns [`Error::Server`]`(`[`Status::Locked`]`)` if already open).
    pub fn open(nodes: &str, opts: SpoolOptions) -> Result<Spool> {
        if nodes.trim().is_empty() {
            return Err(Error::InvalidArgument("nodes must not be empty".into()));
        }
        if opts.spool_dir.as_os_str().is_empty() {
            return Err(Error::InvalidArgument("spool_dir must not be empty".into()));
        }
        if opts.max_bytes == 0 {
            return Err(Error::InvalidArgument("max_bytes must be > 0".into()));
        }

        fs::create_dir_all(&opts.spool_dir)?;
        let lock_path = opts.spool_dir.join("spool.lock");
        let lock_file = try_lock_exclusive(OpenOptions::new().create(true).read(true).write(true).open(&lock_path)?)?;

        let max_bytes = opts.max_bytes;
        let mem_limit = opts.mem_bytes.unwrap_or(DEFAULT_SPOOL_MEM_BYTES).min(max_bytes);
        let segment_bytes = match opts.segment_bytes {
            Some(s) => s.max(MIN_SEG_BYTES),
            None => (max_bytes / 4).clamp(AUTO_SEG_MIN, AUTO_SEG_MAX).min(max_bytes).max(MIN_SEG_BYTES),
        };
        let initial_backoff =
            if opts.initial_backoff.is_zero() { DEFAULT_SPOOL_INITIAL_BACKOFF } else { opts.initial_backoff };
        let max_backoff = opts.max_backoff.max(initial_backoff);

        let inner = Arc::new(SpoolInner {
            nodes: nodes.to_owned(),
            spool_dir: opts.spool_dir,
            max_bytes,
            mem_limit,
            segment_bytes,
            full_policy: opts.full_policy,
            fsync_writes: opts.fsync,
            initial_backoff,
            max_backoff,
            retry_budget: opts.retry_budget,
            compression: opts.compression,
            connect: opts.connect,
            state: Mutex::new(SpoolState {
                closed: false,
                flush_nudge: false,
                lock_file: Some(lock_file),
                ring: VecDeque::new(),
                mem_bytes: 0,
                segs: VecDeque::new(),
                read_file: None,
                write_file: None,
                disk_bytes: 0,
                next_seg_id: 1,
                next_seq: 1,
                acked_seq: 0,
                persisted_acked_seq: 0,
                acks_since_cursor: 0,
                cursor_dirty: false,
                queued_records: 0,
                drained_records: 0,
                drained_bytes: 0,
                dropped_records: 0,
                dropped_bytes: 0,
                rejected_records: 0,
                corrupt_frames: 0,
                reconnects: 0,
                connected: false,
                last_error_code: 0,
                last_error: None,
            }),
            drain_cv: Condvar::new(),
            space_cv: Condvar::new(),
            flush_cv: Condvar::new(),
        });

        {
            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
            inner.recover(&mut st)?;
        }

        let drainer_inner = Arc::clone(&inner);
        let handle = thread::Builder::new()
            .name("tsdb-spool-drainer".into())
            .spawn(move || drainer_loop(drainer_inner))?;

        Ok(Spool { inner, drainer: Mutex::new(Some(handle)) })
    }

    /// Enqueues float32 samples for `series` in the default volume.
    pub fn write_series(&self, series: &str, ts: &[i64], values: &[f32]) -> Result<()> {
        let col = ColumnRef { values: ValuesRef::Float32(values), valid: None };
        self.write_values_at(series, None, ts, col)
    }

    /// Enqueues typed samples (any [`ValueType`] with optional nulls) for `series` in the default volume.
    pub fn write_values(&self, series: &str, ts: &[i64], values: ColumnRef<'_>) -> Result<()> {
        self.write_values_at(series, None, ts, values)
    }

    /// Enqueues typed samples for `series` in volume `path` (`None` for the default volume).
    pub fn write_values_at(&self, series: &str, path: Option<&str>, ts: &[i64], values: ColumnRef<'_>) -> Result<()> {
        if series.is_empty() || series.len() > 65_535 || series.as_bytes().contains(&0) {
            return Err(Error::InvalidArgument("invalid series name".into()));
        }
        if let Some(p) = path {
            if p.len() > 65_535 || p.as_bytes().contains(&0) {
                return Err(Error::InvalidArgument("invalid volume path".into()));
            }
        }
        if ts.len() != values.values.len() {
            return Err(Error::InvalidArgument(format!(
                "timestamps length {} != values length {}",
                ts.len(),
                values.values.len()
            )));
        }
        if let Some(bm) = values.valid {
            if bm.len() != ts.len() {
                return Err(Error::InvalidArgument(format!(
                    "validity bitmap length {} != timestamps length {}",
                    bm.len(),
                    ts.len()
                )));
            }
        }
        if ts.is_empty() {
            return Ok(());
        }
        if ts.contains(&i64::MAX) {
            return Err(Error::InvalidArgument("timestamp i64::MAX is reserved".into()));
        }

        let mut frame = encode_frame_unseq(series, path, ts, values)?;
        let flen = frame.len() as u64;
        if flen > self.inner.max_bytes {
            return Err(Error::InvalidArgument(format!(
                "encoded record ({flen} bytes) exceeds max_bytes ({})",
                self.inner.max_bytes
            )));
        }

        let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return Err(Error::Server(Status::Stopped));
        }

        match self.inner.full_policy {
            FullPolicy::Block => {
                while !st.closed && st.mem_bytes + st.disk_bytes + flen > self.inner.max_bytes {
                    st = self.inner.space_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                if st.closed {
                    return Err(Error::Server(Status::Stopped));
                }
            }
            FullPolicy::DropOldest => {
                let cur = st.mem_bytes + st.disk_bytes;
                if cur + flen > self.inner.max_bytes {
                    self.inner.evict_oldest(&mut st, cur + flen - self.inner.max_bytes)?;
                }
            }
        }

        let seq = st.next_seq;
        st.next_seq += 1;
        stamp_frame_seq(&mut frame, seq);

        let was_empty = st.queued_records == 0;
        if st.segs.is_empty() && self.inner.mem_limit > 0 && st.mem_bytes + flen <= self.inner.mem_limit {
            st.mem_bytes += flen;
            st.ring.push_back(MemRec { seq, frame });
        } else {
            if !st.ring.is_empty() {
                self.inner.spill_ring_to_disk(&mut st, false)?;
            }
            self.inner.append_frame_to_disk(&mut st, &frame)?;
        }

        st.queued_records += 1;
        if was_empty {
            self.inner.drain_cv.notify_one();
        }
        Ok(())
    }

    /// Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).
    ///
    /// Pass `None` to wait indefinitely, or `Some(timeout)` to return an `Error::Io` (`TimedOut`) on expiry.
    pub fn flush(&self, timeout: Option<Duration>) -> Result<()> {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let target_seq = st.next_seq.saturating_sub(1);
        if st.queued_records > 0 && st.acked_seq < target_seq {
            st.flush_nudge = true;
            self.inner.drain_cv.notify_one();
        }
        while !st.closed && st.queued_records > 0 && st.acked_seq < target_seq {
            match deadline {
                None => {
                    st = self.inner.flush_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Err(Error::Io(io::Error::new(io::ErrorKind::TimedOut, "spool flush timed out")));
                    }
                    let (guard, res) =
                        self.inner.flush_cv.wait_timeout(st, dl - now).unwrap_or_else(|e| e.into_inner());
                    st = guard;
                    if res.timed_out() && st.queued_records > 0 && st.acked_seq < target_seq {
                        return Err(Error::Io(io::Error::new(io::ErrorKind::TimedOut, "spool flush timed out")));
                    }
                }
            }
        }
        if st.closed && st.queued_records > 0 && st.acked_seq < target_seq {
            return Err(Error::Server(Status::Stopped));
        }
        Ok(())
    }

    /// Returns a consistent snapshot of the spool's counters and connection state.
    pub fn stats(&self) -> SpoolStats {
        let st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        SpoolStats {
            queued_records: st.queued_records,
            queued_bytes: st.mem_bytes + st.disk_bytes,
            mem_bytes: st.mem_bytes,
            disk_bytes: st.disk_bytes,
            disk_segments: st.segs.len() as u64,
            drained_records: st.drained_records,
            drained_bytes: st.drained_bytes,
            dropped_records: st.dropped_records,
            dropped_bytes: st.dropped_bytes,
            rejected_records: st.rejected_records,
            corrupt_frames: st.corrupt_frames,
            reconnects: st.reconnects,
            connected: st.connected,
            last_error_code: st.last_error_code,
            last_error: st.last_error.clone(),
        }
    }

    /// Stops accepting new writes, spills any remaining in-memory ring records to disk with `fsync`,
    /// joins the background drainer thread, and persists the cursor checkpoint.
    pub fn close(&self) -> Result<()> {
        let mut spill_err: Option<io::Error> = None;
        {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.closed {
                st.closed = true;
                if !st.ring.is_empty() {
                    if let Err(e) = self.inner.spill_ring_to_disk(&mut st, true) {
                        spill_err = Some(e);
                        while let Some(rec) = st.ring.pop_front() {
                            let flen = rec.frame.len() as u64;
                            st.mem_bytes -= flen;
                            st.queued_records -= 1;
                            st.dropped_records += 1;
                            st.dropped_bytes += flen;
                        }
                    }
                } else if let Some(wf) = st.write_file.as_ref() {
                    let _ = wf.sync_all();
                }
                self.inner.drain_cv.notify_all();
                self.inner.space_cv.notify_all();
                self.inner.flush_cv.notify_all();
            }
        }

        if let Some(h) = self.drainer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = h.join();
        }

        {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.cursor_dirty && st.acked_seq > st.persisted_acked_seq {
                if let Err(e) = self.inner.write_cursor(st.acked_seq) {
                    if spill_err.is_none() {
                        spill_err = Some(e);
                    }
                } else {
                    st.persisted_acked_seq = st.acked_seq;
                    st.cursor_dirty = false;
                }
            }
            if let Some(wf) = st.write_file.as_ref() {
                let _ = wf.sync_all();
            }
            st.read_file = None;
            st.write_file = None;
            st.lock_file = None;
        }

        match spill_err {
            Some(e) => Err(Error::Io(e)),
            None => Ok(()),
        }
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_standard_vector() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c(b""), 0x0000_0000);
    }
}
