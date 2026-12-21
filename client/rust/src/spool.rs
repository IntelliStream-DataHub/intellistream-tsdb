// SPDX-License-Identifier: Apache-2.0
//! Opt-in store-and-forward offline write queue (disk spool).
//!
//! [`Spool`] accepts writes without blocking on the network, buffering them in a bounded in-memory ring
//! and spilling in FIFO order to a CRC32C-framed, ZSTD-compressed local disk spool directory (`spool_dir`).
//! A background drainer thread connects to `nodes`, resolves series names on every fresh connection
//! (never relying on stale session state), and drains queued writes in order.
//!
//! # Semantics
//!
//! - Series created automatically by the drainer use default flags (`0`, allowing duplicate same-ms
//!   timestamps). Create series with [`SERIES_UNIQUE_TS`](crate::SERIES_UNIQUE_TS) ahead of time if
//!   unique timestamps are required.
//! - Each drainer reconnect opens a fresh session and allocates a new write sequence number, so
//!   delivery across an ambiguous disconnect is at-least-once (safe for last-write-wins overwrites;
//!   avoid spooling additive [`ValueType::Counter`](crate::ValueType::Counter) deltas if exact-once
//!   counting across disconnects is required).
//!
//! The on-disk format (uncompressed, `FLAG_PACKED` single-series, and `FLAG_BATCH` multi-series spill
//! frames with delta-of-delta timestamps, XOR/delta byte-plane values, and ZSTD) is identical across the
//! C, Rust, Python, and Java clients.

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
use crate::filter::{FilterConfig, SeriesFilter};
use crate::types::LOSSY_TS_NOW;
use crate::value::{Bitmap, ColumnRef, ValueType, Values, ValuesRef};

const SEG_MAGIC: &[u8; 8] = b"TSDBSPL1";
const CUR_MAGIC: &[u8; 8] = b"TSDBCUR1";
const SEG_HDR_LEN: u64 = 16;
const FRAME_HDR_LEN: usize = 8;
const PAYLOAD_HDR_LEN: usize = 20;
const BATCH_SER_HDR_LEN: usize = 20;
const CUR_LEN: usize = 24;
const FLAG_VALID: u8 = 0x01;
const FLAG_PACKED: u8 = 0x02;
const FLAG_BATCH: u8 = 0x04;
const FLAGS_MASK: u8 = 0x07;
const MAX_RECORD_PAYLOAD: usize = 64 << 20;
const MAX_RAW_PAYLOAD: usize = 128 << 20;
const MAX_BATCH_RAW_BYTES: usize = 16 << 20;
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

    /// Zstd compression level for on-disk spool frames/batches and drained inserts (default [`DEFAULT_COMPRESSION`];
    /// 0 disables compression on disk and on the wire).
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
    /// An fsync (or a segment write) failed: the spool stopped (writes and flush fail, nothing is sent) until it is
    /// closed and opened again, which recovers from what is on disk.
    pub failed: bool,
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

// ------------------------------------------------------------------ time-series reshape / unshape

#[inline]
fn zigzag_enc(u: u64) -> u64 {
    (u << 1) ^ ((u as i64 >> 63) as u64)
}

#[inline]
fn zigzag_dec(z: u64) -> u64 {
    (z >> 1) ^ (0u64.wrapping_sub(z & 1))
}

#[inline]
fn put_varint(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push(((x & 0x7f) as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

#[inline]
fn get_varint(src: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0u32;
    for i in 0..10 {
        let &b = src.get(*pos)?;
        *pos += 1;
        if i == 9 && b > 1 {
            return None;
        }
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(v);
        }
        shift += 7;
    }
    None
}

fn reshape_min(n: usize, vt: ValueType, has_valid: bool) -> Option<usize> {
    let a = n.checked_mul(1 + vt.wire_width())?;
    let b = if has_valid { n.div_ceil(8) } else { 0 };
    a.checked_add(b)
}

fn reshape_bound(n: usize, vt: ValueType, has_valid: bool) -> Option<usize> {
    let a = n.checked_mul(10 + vt.wire_width())?;
    let b = if has_valid { n.div_ceil(8) } else { 0 };
    a.checked_add(b)
}

fn reshape_from_le(n: usize, vt: ValueType, ts: &[i64], vals_le: &[u8], valid: Option<&[u8]>, out: &mut Vec<u8>) {
    let mut prev_ts = 0u64;
    let mut prev_delta = 0u64;
    for &t in ts {
        let tu = t as u64;
        let d = tu.wrapping_sub(prev_ts);
        let dd = d.wrapping_sub(prev_delta);
        put_varint(out, zigzag_enc(dd));
        prev_ts = tu;
        prev_delta = d;
    }

    let base = out.len();
    let w = vt.wire_width();
    out.resize(base + n * w, 0);
    let planes = &mut out[base..base + n * w];

    match vt {
        ValueType::Float32 | ValueType::State => {
            let mut prev = 0u32;
            for i in 0..n {
                let x = u32::from_le_bytes(vals_le[i * 4..i * 4 + 4].try_into().unwrap());
                let d = x ^ prev;
                prev = x;
                let b = d.to_le_bytes();
                planes[i] = b[0];
                planes[n + i] = b[1];
                planes[2 * n + i] = b[2];
                planes[3 * n + i] = b[3];
            }
        }
        ValueType::Float64 => {
            let mut prev = 0u64;
            for i in 0..n {
                let x = u64::from_le_bytes(vals_le[i * 8..i * 8 + 8].try_into().unwrap());
                let d = x ^ prev;
                prev = x;
                let b = d.to_le_bytes();
                for p in 0..8 {
                    planes[p * n + i] = b[p];
                }
            }
        }
        ValueType::Int64 | ValueType::Counter => {
            let mut prev = 0u64;
            for i in 0..n {
                let x = u64::from_le_bytes(vals_le[i * 8..i * 8 + 8].try_into().unwrap());
                let z = zigzag_enc(x.wrapping_sub(prev));
                prev = x;
                let b = z.to_le_bytes();
                for p in 0..8 {
                    planes[p * n + i] = b[p];
                }
            }
        }
        ValueType::Bool => {
            planes.copy_from_slice(&vals_le[..n]);
        }
    }

    if let Some(v) = valid {
        let vb = n.div_ceil(8);
        out.extend_from_slice(&v[..vb]);
        let rem = n & 7;
        if rem != 0 {
            let last = out.len() - 1;
            out[last] &= (1u8 << rem) - 1;
        }
    }
}

fn unshape_to_le(
    src: &[u8],
    n: usize,
    vt: ValueType,
    has_valid: bool,
) -> Option<(Vec<i64>, Vec<u8>, Option<Vec<u8>>)> {
    let mut pos = 0usize;
    let mut ts = Vec::with_capacity(n);
    let mut prev_ts = 0u64;
    let mut prev_delta = 0u64;
    for _ in 0..n {
        let z = get_varint(src, &mut pos)?;
        let dd = zigzag_dec(z);
        let d = prev_delta.wrapping_add(dd);
        let t = prev_ts.wrapping_add(d);
        ts.push(t as i64);
        prev_ts = t;
        prev_delta = d;
    }

    let w = vt.wire_width();
    let val_bytes = n.checked_mul(w)?;
    let vb = if has_valid { n.div_ceil(8) } else { 0 };
    if pos.checked_add(val_bytes)?.checked_add(vb)? != src.len() {
        return None;
    }

    let planes = &src[pos..pos + val_bytes];
    let mut vals = vec![0u8; val_bytes];
    match vt {
        ValueType::Float32 | ValueType::State => {
            let mut prev = 0u32;
            for i in 0..n {
                let d = u32::from_le_bytes([planes[i], planes[n + i], planes[2 * n + i], planes[3 * n + i]]);
                let x = d ^ prev;
                prev = x;
                vals[i * 4..i * 4 + 4].copy_from_slice(&x.to_le_bytes());
            }
        }
        ValueType::Float64 => {
            let mut prev = 0u64;
            for i in 0..n {
                let mut b = [0u8; 8];
                for p in 0..8 {
                    b[p] = planes[p * n + i];
                }
                let x = u64::from_le_bytes(b) ^ prev;
                prev = x;
                vals[i * 8..i * 8 + 8].copy_from_slice(&x.to_le_bytes());
            }
        }
        ValueType::Int64 | ValueType::Counter => {
            let mut prev = 0u64;
            for i in 0..n {
                let mut b = [0u8; 8];
                for p in 0..8 {
                    b[p] = planes[p * n + i];
                }
                let x = prev.wrapping_add(zigzag_dec(u64::from_le_bytes(b)));
                prev = x;
                vals[i * 8..i * 8 + 8].copy_from_slice(&x.to_le_bytes());
            }
        }
        ValueType::Bool => {
            for i in 0..n {
                vals[i] = u8::from(planes[i] != 0);
            }
        }
    }
    pos += val_bytes;

    let valid = if has_valid {
        let mut v = src[pos..pos + vb].to_vec();
        let rem = n & 7;
        if rem != 0 {
            let last = v.len() - 1;
            v[last] &= (1u8 << rem) - 1;
        }
        Some(v)
    } else {
        None
    };

    Some((ts, vals, valid))
}

// ------------------------------------------------------------------ file I/O & lock helpers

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

#[cfg(unix)]
fn fsync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Windows opens no directory as a file (and NTFS makes a rename durable with its own journal): nothing to sync.
#[cfg(not(unix))]
fn fsync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// `fs::create_dir_all` whose new directories are durable: each one made is followed by an fsync of its parent, or a
/// power cut could take the whole spool away, synced segments inside it included. A directory whose parent fsync
/// failed is removed again, so that a retry makes it (and syncs its parent) anew instead of finding it and trusting
/// an entry nothing made durable. The spool directory's parent is synced on every open, also when the directory was
/// there (an open that crashed between its mkdir and that fsync left it behind), except where the parent cannot be
/// opened for lack of permission: a directory that existed before is the operator's, as in the C client's mkdir_p.
fn create_dir_all_synced(dir: &Path) -> io::Result<()> {
    let existed = fs::symlink_metadata(dir).is_ok();
    let mut missing = Vec::new();
    let mut p = dir;
    while !p.as_os_str().is_empty() && fs::symlink_metadata(p).is_err() {
        missing.push(p.to_path_buf());
        match p.parent() {
            Some(q) => p = q,
            None => break,
        }
    }
    for d in missing.iter().rev() {
        match fs::create_dir(d) {
            Ok(()) => {
                let parent = d.parent().filter(|q| !q.as_os_str().is_empty()).unwrap_or(Path::new("."));
                if let Err(e) = fsync_dir(parent) {
                    let _ = fs::remove_dir(d);
                    return Err(e);
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    if existed {
        let parent = dir.parent().filter(|q| !q.as_os_str().is_empty()).unwrap_or(Path::new("."));
        match fsync_dir(parent) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        }
    }
    fs::create_dir_all(dir)
}

/// The answer of every call on a spool that failed (`SpoolInner::fail`) until it is reopened.
fn failed_err() -> io::Error {
    io::Error::other("the spool failed (an fsync or a segment write failed): close it and open it again")
}

/* the OS's "I/O error": raw_os_error() is errno on Unix, a Win32 code on Windows (where 5 is ERROR_ACCESS_DENIED) */
#[cfg(unix)]
const EIO: i32 = libc::EIO;
#[cfg(not(unix))]
const EIO: i32 = 1117; /* ERROR_IO_DEVICE */

#[cfg(unix)]
struct DirLock {
    file: Option<File>,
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
fn whole_file_flock(l_type: libc::c_int) -> libc::flock {
    libc::flock {
        l_type: l_type as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    }
}

#[cfg(unix)]
impl Drop for DirLock {
    fn drop(&mut self) {
        // Explicitly unlock before closing the fd: on Linux F_OFD_SETLK is tied to the open file
        // description, so a sibling thread's concurrent fork() keeps the duplicated fd alive in
        // the child until execve or exit, which would hold the lock past close() unless we issue
        // F_UNLCK first.
        let fl = whole_file_flock(libc::F_UNLCK);
        #[cfg(target_os = "linux")]
        if self.local_key.is_none() {
            if let Some(f) = self.file.take() {
                unsafe { libc::fcntl(f.as_raw_fd(), libc::F_OFD_SETLK, &fl) };
                drop(f);
            }
            return;
        }
        // On the POSIX F_SETLK fallback, drop (close) the fd before removing the process-local
        // entry: closing any fd on the file drops all POSIX locks held by this process, so
        // removing the entry first would let another thread acquire a lock that close() drops.
        if let Some(f) = self.file.take() {
            unsafe { libc::fcntl(f.as_raw_fd(), libc::F_SETLK, &fl) };
            drop(f);
        }
        if let Some(key) = self.local_key.take() {
            local_lock_set().lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
        }
    }
}

fn try_lock_exclusive(f: File) -> Result<DirLock> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let fl = whole_file_flock(libc::F_WRLCK);
        #[cfg(target_os = "linux")]
        {
            let rc = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_OFD_SETLK, &fl) };
            if rc == 0 {
                return Ok(DirLock { file: Some(f), local_key: None });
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
            drop(f);
            local_lock_set().lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
            if err.raw_os_error() == Some(libc::EACCES) || err.raw_os_error() == Some(libc::EAGAIN) {
                return Err(Error::Server(Status::Locked));
            }
            return Err(Error::Io(err));
        }
        Ok(DirLock { file: Some(f), local_key: Some(key) })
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
    flags: u8,
    name_range: (usize, usize),
    path_range: (usize, usize),
    row_count: usize, // for FLAG_BATCH: orig_records
    body_off: usize,
}

impl ParsedHeader {
    fn orig_records(&self) -> u64 {
        if self.flags & FLAG_BATCH != 0 { self.row_count as u64 } else { 1 }
    }
}

fn orig_records_from_hdr28(hdr28: &[u8; FRAME_HDR_LEN + PAYLOAD_HDR_LEN]) -> u64 {
    let flags = hdr28[FRAME_HDR_LEN + 9];
    let rc = u32::from_le_bytes(hdr28[FRAME_HDR_LEN + 16..FRAME_HDR_LEN + 20].try_into().unwrap());
    if flags & FLAG_BATCH != 0 { u64::from(rc) } else { 1 }
}

fn parse_payload_hdr(payload: &[u8]) -> Option<ParsedHeader> {
    if payload.len() < PAYLOAD_HDR_LEN {
        return None;
    }
    let seq = u64::from_le_bytes(payload[0..8].try_into().ok()?);
    let vt_code = payload[8];
    let flags = payload[9];
    let name_len = u16::from_le_bytes(payload[10..12].try_into().ok()?) as usize;
    let path_len = u16::from_le_bytes(payload[12..14].try_into().ok()?) as usize;
    let reserved = u16::from_le_bytes(payload[14..16].try_into().ok()?);
    let row_count = u32::from_le_bytes(payload[16..20].try_into().ok()?) as usize;

    if seq == 0 || (flags & !FLAGS_MASK) != 0 || reserved != 0 || row_count == 0 {
        return None;
    }

    if flags & FLAG_BATCH != 0 {
        if flags != FLAG_BATCH || vt_code != 0 || name_len != 0 || path_len != 0 {
            return None;
        }
        if payload.len() < PAYLOAD_HDR_LEN + 5 {
            return None;
        }
        let raw_len = u32::from_le_bytes(payload[PAYLOAD_HDR_LEN..PAYLOAD_HDR_LEN + 4].try_into().ok()?) as usize;
        if !(4..=MAX_RAW_PAYLOAD).contains(&raw_len) {
            return None;
        }
        return Some(ParsedHeader {
            seq,
            value_type: ValueType::Float32,
            flags,
            name_range: (0, 0),
            path_range: (0, 0),
            row_count,
            body_off: PAYLOAD_HDR_LEN,
        });
    }

    let vt = ValueType::from_code(vt_code)?;
    if name_len == 0 {
        return None;
    }
    let name_start = PAYLOAD_HDR_LEN;
    let name_end = name_start.checked_add(name_len)?;
    let path_start = name_end;
    let path_end = path_start.checked_add(path_len)?;
    if path_end > payload.len() {
        return None;
    }
    let name_bytes = &payload[name_start..name_end];
    if name_bytes.contains(&0) || std::str::from_utf8(name_bytes).is_err() {
        return None;
    }
    let path_bytes = &payload[path_start..path_end];
    if path_bytes.contains(&0) || std::str::from_utf8(path_bytes).is_err() {
        return None;
    }
    let body = &payload[path_end..];
    let has_valid = flags & FLAG_VALID != 0;

    if flags & FLAG_PACKED != 0 {
        if body.len() < 5 {
            return None;
        }
        let raw_len = u32::from_le_bytes(body[0..4].try_into().ok()?) as usize;
        let min_len = reshape_min(row_count, vt, has_valid)?;
        let bound = reshape_bound(row_count, vt, has_valid)?;
        if raw_len == 0 || raw_len > MAX_RAW_PAYLOAD || raw_len < min_len || raw_len > bound {
            return None;
        }
    } else {
        let ts_bytes = row_count.checked_mul(8)?;
        let val_bytes = row_count.checked_mul(vt.wire_width())?;
        let valid_bytes = if has_valid { row_count.div_ceil(8) } else { 0 };
        if ts_bytes.checked_add(val_bytes)?.checked_add(valid_bytes)? != body.len() {
            return None;
        }
    }

    Some(ParsedHeader {
        seq,
        value_type: vt,
        flags,
        name_range: (name_start, name_end),
        path_range: (path_start, path_end),
        row_count,
        body_off: path_end,
    })
}

fn unpack_single_payload(payload: &[u8], hdr: &ParsedHeader) -> Option<(Vec<i64>, Vec<u8>, Option<Vec<u8>>)> {
    let body = &payload[hdr.body_off..];
    let has_valid = hdr.flags & FLAG_VALID != 0;
    let n = hdr.row_count;
    if hdr.flags & FLAG_PACKED != 0 {
        let raw_len = u32::from_le_bytes(body[0..4].try_into().ok()?) as usize;
        let decomp = zstd::bulk::decompress(&body[4..], raw_len).ok()?;
        if decomp.len() != raw_len {
            return None;
        }
        unshape_to_le(&decomp, n, hdr.value_type, has_valid)
    } else {
        let ts_bytes = n * 8;
        let val_bytes = n * hdr.value_type.wire_width();
        let mut ts = Vec::with_capacity(n);
        for c in body[..ts_bytes].chunks_exact(8) {
            ts.push(i64::from_le_bytes(c.try_into().unwrap()));
        }
        let vals = body[ts_bytes..ts_bytes + val_bytes].to_vec();
        let valid = if has_valid { Some(body[ts_bytes + val_bytes..].to_vec()) } else { None };
        Some((ts, vals, valid))
    }
}

fn encode_frame_unseq(
    series: &str,
    path: Option<&str>,
    ts: &[i64],
    col: ColumnRef<'_>,
    compression: i32,
) -> Result<Vec<u8>> {
    let n = ts.len();
    let vt = col.values.value_type();
    let name_bytes = series.as_bytes();
    let path_bytes = path.unwrap_or("").as_bytes();
    let has_valid = col.valid.is_some();
    let ts_bytes = n.checked_mul(8).ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    let val_bytes =
        n.checked_mul(vt.wire_width()).ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    let valid_bytes = if has_valid { n.div_ceil(8) } else { 0 };
    let raw_data_len = ts_bytes
        .checked_add(val_bytes)
        .and_then(|v| v.checked_add(valid_bytes))
        .ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    if n > u32::MAX as usize {
        return Err(Error::InvalidArgument("record row count exceeds u32::MAX".into()));
    }

    let payload_len = PAYLOAD_HDR_LEN
        .checked_add(name_bytes.len())
        .and_then(|v| v.checked_add(path_bytes.len()))
        .and_then(|v| v.checked_add(raw_data_len))
        .ok_or_else(|| Error::InvalidArgument("record too large".into()))?;
    if payload_len > MAX_RECORD_PAYLOAD {
        return Err(Error::InvalidArgument(format!("record payload {payload_len} exceeds limit")));
    }

    let mut vals_le = Vec::with_capacity(val_bytes);
    col.values.put(&mut vals_le, 0, n);
    let valid_slice = col.valid.map(|bm| &bm.as_bytes()[..valid_bytes]);

    if compression != 0 && (n >= 4 || raw_data_len >= 64) {
        if let Some(bound) = reshape_bound(n, vt, has_valid).filter(|&b| b <= MAX_RAW_PAYLOAD) {
            let mut shaped = Vec::with_capacity(bound.min(raw_data_len + 64));
            reshape_from_le(n, vt, ts, &vals_le, valid_slice, &mut shaped);
            if let Ok(zbuf) = zstd::bulk::compress(&shaped, compression) {
                if 4 + zbuf.len() < raw_data_len {
                    let plen = PAYLOAD_HDR_LEN + name_bytes.len() + path_bytes.len() + 4 + zbuf.len();
                    if plen <= MAX_RECORD_PAYLOAD {
                        let mut frame = Vec::with_capacity(FRAME_HDR_LEN + plen);
                        frame.extend_from_slice(&(plen as u32).to_le_bytes());
                        frame.extend_from_slice(&0u32.to_le_bytes());
                        frame.extend_from_slice(&0u64.to_le_bytes());
                        frame.push(vt.code());
                        frame.push((if has_valid { FLAG_VALID } else { 0 }) | FLAG_PACKED);
                        frame.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
                        frame.extend_from_slice(&(path_bytes.len() as u16).to_le_bytes());
                        frame.extend_from_slice(&0u16.to_le_bytes());
                        frame.extend_from_slice(&(n as u32).to_le_bytes());
                        frame.extend_from_slice(name_bytes);
                        frame.extend_from_slice(path_bytes);
                        frame.extend_from_slice(&(shaped.len() as u32).to_le_bytes());
                        frame.extend_from_slice(&zbuf);
                        return Ok(frame);
                    }
                }
            }
        }
    }

    let mut frame = Vec::with_capacity(FRAME_HDR_LEN + payload_len);
    frame.extend_from_slice(&(payload_len as u32).to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes());
    frame.extend_from_slice(&0u64.to_le_bytes());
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
    frame.extend_from_slice(&vals_le);
    if let Some(v) = valid_slice {
        frame.extend_from_slice(v);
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

struct PeekFrame {
    seq: u64,
    payload: Vec<u8>,
    hdr: ParsedHeader,
}

impl PeekFrame {
    fn name(&self) -> &str {
        std::str::from_utf8(&self.payload[self.hdr.name_range.0..self.hdr.name_range.1]).unwrap_or("")
    }

    fn path(&self) -> &str {
        std::str::from_utf8(&self.payload[self.hdr.path_range.0..self.hdr.path_range.1]).unwrap_or("")
    }

    fn same_series(&self, other: &PeekFrame) -> bool {
        self.hdr.value_type == other.hdr.value_type && self.name() == other.name() && self.path() == other.path()
    }
}

struct SpoolFilterEntry {
    filter: SeriesFilter,
    last_vt: Option<ValueType>,
    last_path: Option<String>,
}

fn encode_pending_point(
    series: &str,
    path: Option<&str>,
    vt: ValueType,
    ts: i64,
    val: f64,
    compression: i32,
) -> Result<Vec<u8>> {
    match vt {
        ValueType::Float32 => {
            let v = [val as f32];
            encode_frame_unseq(series, path, &[ts], ColumnRef { values: ValuesRef::Float32(&v), valid: None }, compression)
        }
        ValueType::Float64 => {
            let v = [val];
            encode_frame_unseq(series, path, &[ts], ColumnRef { values: ValuesRef::Float64(&v), valid: None }, compression)
        }
        _ => Err(Error::InvalidArgument(format!("filter pending point requires float32 or float64, got {vt}"))),
    }
}

struct SpoolState {
    closed: bool,
    /// An fsync (or a segment write) failed: fail-stop until reopened, see `SpoolInner::fail`.
    failed: bool,
    flush_nudge: bool,
    lock_file: Option<DirLock>,

    filters: HashMap<String, SpoolFilterEntry>,
    /// Last declared filter per series (retained when `set_filter(name, None)` clears the active
    /// filter so already-queued filtered frames still get declared on connect).
    decl_filters: HashMap<String, (FilterConfig, u64)>,
    filter_gen: u64,

    ring: VecDeque<MemRec>,
    mem_bytes: u64,

    segs: VecDeque<DiskSeg>,
    read_file: Option<File>,
    write_file: Option<File>,
    disk_bytes: u64,
    next_seg_id: u64,

    next_seq: u64,
    in_flight_seq: u64,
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
    /// Last non-fatal filter declaration error per series on the current connection (preserved across
    /// successful row acks so callers can observe denied/unsupported declarations in `stats()`).
    decl_errors: HashMap<String, (i32, String)>,
}

impl SpoolState {
    /// Records the drainer's latest error for `stats()`, unless the spool failed: a fail-stop keeps its own error.
    fn note_error(&mut self, code: i32, msg: String) {
        if !self.failed {
            self.last_error_code = code;
            self.last_error = Some(msg);
        }
    }

    fn note_decl_error(&mut self, series: &str, code: i32, msg: String) {
        if !self.failed {
            self.decl_errors.insert(series.to_owned(), (code, msg.clone()));
            self.last_error_code = code;
            self.last_error = Some(msg);
        }
    }

    fn clear_ack_error(&mut self) {
        if !self.failed {
            if let Some((code, msg)) = self.decl_errors.values().next() {
                self.last_error_code = *code;
                self.last_error = Some(msg.clone());
            } else {
                self.last_error_code = 0;
                self.last_error = None;
            }
        }
    }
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

    /* tests: the Nth fsync of this spool (segment, cursor or directory, counted from 1 after open) fails with EIO */
    #[cfg(test)]
    fail_sync_at: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    syncs: std::sync::atomic::AtomicU64,
}

impl SpoolInner {
    fn filter_for(&self, name: &str) -> Option<(FilterConfig, u64)> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.decl_filters.get(name).copied()
    }

    fn note_decl_error(&self, series: &str, code: i32, msg: String) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.note_decl_error(series, code, msg);
    }

    fn clear_decl_error(&self, series: &str) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.decl_errors.remove(series);
    }

    /// Wait on `space_cv` until signaled or `deadline` expires.
    fn wait_for_space<'a>(
        &'a self,
        st: std::sync::MutexGuard<'a, SpoolState>,
        deadline: Option<Instant>,
    ) -> (std::sync::MutexGuard<'a, SpoolState>, Result<()>) {
        match deadline {
            None => (self.space_cv.wait(st).unwrap_or_else(|e| e.into_inner()), Ok(())),
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return (st, Err(Error::Io(io::Error::new(io::ErrorKind::TimedOut, "spool flush timed out"))));
                }
                let (guard, res) =
                    self.space_cv.wait_timeout(st, dl - now).unwrap_or_else(|e| e.into_inner());
                if res.timed_out() {
                    (guard, Err(Error::Io(io::Error::new(io::ErrorKind::TimedOut, "spool flush timed out"))))
                } else {
                    (guard, Ok(()))
                }
            }
        }
    }

    /// Appends one frame under the held `state` lock (never releases `st`).
    /// Caller must ensure `frame` fits (or `allow_overflow` is true, used by `close()` under `Block`).
    fn append_one_frame_now(&self, st: &mut SpoolState, mut frame: Vec<u8>, allow_overflow: bool) -> Result<()> {
        let flen = frame.len() as u64;
        if !allow_overflow && flen > self.max_bytes {
            return Err(Error::InvalidArgument(format!(
                "encoded record ({flen} bytes) exceeds max_bytes ({})",
                self.max_bytes
            )));
        }

        if !st.ring.is_empty()
            && (st.mem_bytes + flen > self.mem_limit
                || st.mem_bytes + st.disk_bytes + flen > self.max_bytes)
        {
            self.spill_ring_to_disk(st, false)?;
        }

        if !allow_overflow && self.full_policy == FullPolicy::DropOldest {
            let cur = st.mem_bytes + st.disk_bytes;
            if cur + flen > self.max_bytes {
                self.evict_oldest(st, cur + flen - self.max_bytes)?;
            }
        }

        let was_empty = st.queued_records == 0;
        let seq = st.next_seq;
        st.next_seq += 1;
        stamp_frame_seq(&mut frame, seq);
        if self.mem_limit > 0 && st.mem_bytes + flen <= self.mem_limit {
            st.mem_bytes += flen;
            st.ring.push_back(MemRec { seq, frame });
        } else {
            if !st.ring.is_empty() {
                self.spill_ring_to_disk(st, false)?;
            }
            self.append_frame_to_disk(st, &frame, 1)?;
        }
        st.queued_records += 1;
        if was_empty {
            self.drain_cv.notify_one();
        }
        Ok(())
    }

    /// Runs `produce(&mut st)` to stage at most one frame and commits callback state atomically
    /// only after the frame is queued. Under `FullPolicy::Block`, compacts the ring before blocking,
    /// sleeps on `space_cv` (respecting `deadline`), and re-runs `produce` from the latest state on wakeup.
    fn stage_and_enqueue_one<C, P>(&self, deadline: Option<Instant>, mut produce: P) -> Result<()>
    where
        P: FnMut(&mut SpoolState) -> Result<(Option<Vec<u8>>, C)>,
        C: FnOnce(&mut SpoolState),
    {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.closed {
                return Err(Error::Server(Status::Stopped));
            }
            if st.failed {
                return Err(Error::Io(failed_err()));
            }
            let (frame_opt, commit) = produce(&mut st)?;
            let Some(frame) = frame_opt else {
                commit(&mut st);
                return Ok(());
            };
            let flen = frame.len() as u64;
            if flen > self.max_bytes {
                return Err(Error::InvalidArgument(format!(
                    "encoded record ({flen} bytes) exceeds max_bytes ({})",
                    self.max_bytes
                )));
            }
            if self.full_policy == FullPolicy::Block && st.mem_bytes + st.disk_bytes + flen > self.max_bytes {
                // Compact the ring into a compressed batch before blocking, matching the C client.
                if !st.ring.is_empty() {
                    self.spill_ring_to_disk(&mut st, false)?;
                }
                if st.mem_bytes + st.disk_bytes + flen > self.max_bytes {
                    let (guard, wr) = self.wait_for_space(st, deadline);
                    st = guard;
                    wr?;
                    continue;
                }
            }
            self.append_one_frame_now(&mut st, frame, false)?;
            commit(&mut st);
            return Ok(());
        }
    }

    fn flush_one_pending_staged(&self, st: &SpoolState, name: &str) -> Result<Option<(Vec<u8>, SeriesFilter)>> {
        let Some(entry) = st.filters.get(name) else {
            return Ok(None);
        };
        let Some(vt) = entry.last_vt else {
            return Ok(None);
        };
        let mut cloned = entry.filter.clone();
        match cloned.flush() {
            Some((pt, pv)) => {
                let frame = encode_pending_point(name, entry.last_path.as_deref(), vt, pt, pv, self.compression)?;
                Ok(Some((frame, cloned)))
            }
            None => Ok(None),
        }
    }

    fn pending_filter_names(&self) -> Vec<String> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.filters.keys().cloned().collect()
    }

    /// Every fsync of a segment, of the cursor or of the directory after open goes through these two, so a test can
    /// fail any one of them (the call sites must each stop the spool: tests::every_failed_fsync_stops_the_spool).
    fn sync_file(&self, f: &File) -> io::Result<()> {
        self.sync_fault()?;
        f.sync_all()
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.sync_fault()?;
        fsync_dir(&self.spool_dir)
    }

    #[cfg(test)]
    fn sync_fault(&self) -> io::Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        let n = self.syncs.fetch_add(1, SeqCst) + 1;
        if self.fail_sync_at.load(SeqCst) == n {
            return Err(io::Error::from_raw_os_error(EIO));
        }
        Ok(())
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn sync_fault(&self) -> io::Result<()> {
        Ok(())
    }

    fn seg_path(&self, id: u64) -> PathBuf {
        self.spool_dir.join(format!("seg-{id:016x}.spool"))
    }

    /// Fail-stop ("fsyncgate"). Once an fsync of a segment, of the cursor or of the directory has failed, the kernel
    /// may have dropped the pages it could not write and cleared the error: a later fsync that returns 0 proves
    /// nothing, and a write the spool acknowledged after it would be lost at the next power cut. So the spool stops:
    /// every write and flush answers an error, the drainer sends nothing more, no cursor or segment is written,
    /// close() writes nothing, and stats report `failed` until the application opens the spool again, which recovers
    /// from what is on disk (the C client's spool_fail_locked).
    fn fail(&self, st: &mut SpoolState, what: &str, e: io::Error) -> io::Error {
        if !st.failed {
            /* the first failure is the cause: stats keep it */
            st.note_error(Status::Io.code(), format!("{what} failed: {e}"));
            st.failed = true;
            eprintln!(
                "tsdb spool: {what} failed in {}: {e}: the spool stops until it is reopened",
                self.spool_dir.display()
            );
        }
        self.drain_cv.notify_all();
        self.space_cv.notify_all();
        self.flush_cv.notify_all();
        io::Error::new(e.kind(), format!("spool {what} failed: {e}: the spool stops until it is reopened"))
    }

    /// Makes every record appended to the segments durable: the active segment (the others were synced at rotation;
    /// every segment's name was made durable by create_new_segment's directory fsync).
    fn sync_segments(&self, st: &mut SpoolState) -> io::Result<()> {
        if st.failed {
            return Err(failed_err());
        }
        if let Some(Err(e)) = st.write_file.as_ref().map(|wf| self.sync_file(wf)) {
            return Err(self.fail(st, "fsync of a segment", e));
        }
        Ok(())
    }

    /// The cursor is replaced atomically: written and synced under a temporary name, renamed, and the rename made
    /// durable by a directory fsync before Ok (a cursor that went back would send acknowledged records again, and an
    /// older value could then win over a later write of another client).
    fn write_cursor(&self, st: &mut SpoolState, acked_seq: u64) -> io::Result<()> {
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
        if let Err(e) = self.sync_file(&f) {
            drop(f);
            let _ = fs::remove_file(&tmp);
            return Err(self.fail(st, "fsync of the cursor", e));
        }
        drop(f);
        fs::rename(&tmp, &cur)?;
        self.sync_dir().map_err(|e| self.fail(st, "fsync of the directory after the cursor", e))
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
        /* Rotation: the old segment is synced before the next one takes records (its records are older), and the
         * directory after both names exist, so a power cut never keeps the new segment's records without the old
         * ones or loses the old segment's entry. The new
         * segment is ready before the old one is let go, so a failed rotation leaves the active segment usable. */
        let mut synced =
            if self.fsync_writes { self.sync_file(&f).map_err(|e| ("fsync of a new segment", e)) } else { Ok(()) };
        if synced.is_ok() {
            if let Some(Err(e)) = st.write_file.as_ref().map(|wf| self.sync_file(wf)) {
                synced = Err(("fsync of a segment at rotation", e));
            }
        }
        if synced.is_ok() {
            synced = self.sync_dir().map_err(|e| ("fsync of the directory after a new segment", e));
        }
        if let Err((what, e)) = synced {
            drop(f);
            let _ = fs::remove_file(&p);
            return Err(self.fail(st, what, e));
        }
        st.write_file = Some(f);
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

    fn append_frame_to_disk(&self, st: &mut SpoolState, frame: &[u8], orig_records: u64) -> io::Result<()> {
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
            /* EIO: writeback of this file failed and its earlier pages may be gone too (ENOSPC and the like are not
             * that, and fail just the call) */
            if e.raw_os_error() == Some(EIO) {
                return Err(self.fail(st, "a write of a segment", e));
            }
            return Err(e);
        }
        if self.fsync_writes {
            if let Err(e) = self.sync_file(wf) {
                let _ = wf.set_len(write_off);
                return Err(self.fail(st, "fsync of a segment", e));
            }
        }
        let cur = st.segs.back_mut().unwrap();
        cur.write_off += frame.len() as u64;
        cur.records += orig_records;
        st.disk_bytes += frame.len() as u64;
        Ok(())
    }

    fn build_spill_batch(&self, st: &SpoolState) -> Option<(Vec<u8>, u64)> {
        if self.compression == 0 || st.ring.len() < 2 {
            return None;
        }
        struct Grp {
            name: Vec<u8>,
            path: Vec<u8>,
            vt: ValueType,
            any_nulls: bool,
            orig_records: u32,
            ts: Vec<i64>,
            vals: Vec<u8>,
            valid: Vec<u8>,
            row_count: usize,
        }
        let mut grps: Vec<Grp> = Vec::new();
        // Group strictly by series name (tsdb names are database-wide unique); fall back to raw FIFO
        // frames if the same name appears with a differing path or type so last-write-wins is preserved.
        let mut idx_map: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut total_orig = 0u64;

        let batch_raw_cap = (self.mem_limit.saturating_mul(4) as usize).clamp(4 << 20, MAX_BATCH_RAW_BYTES);
        let mut est_raw = 4usize;

        for mr in &st.ring {
            let payload = &mr.frame[FRAME_HDR_LEN..];
            let hdr = parse_payload_hdr(payload)?;
            if hdr.flags & FLAG_BATCH != 0 {
                return None;
            }
            let row_est = hdr.row_count.checked_mul(8 + hdr.value_type.wire_width())?;
            est_raw = est_raw
                .checked_add(BATCH_SER_HDR_LEN + (hdr.name_range.1 - hdr.name_range.0) + (hdr.path_range.1 - hdr.path_range.0))?
                .checked_add(row_est)?;
            if est_raw > batch_raw_cap {
                return None;
            }
            let (rts, rvals, rvalid) = unpack_single_payload(payload, &hdr)?;
            let name = payload[hdr.name_range.0..hdr.name_range.1].to_vec();
            let path = payload[hdr.path_range.0..hdr.path_range.1].to_vec();
            let gi = match idx_map.get(&name) {
                Some(&i) => {
                    if grps[i].vt != hdr.value_type || grps[i].path != path {
                        return None;
                    }
                    i
                }
                None => {
                    let i = grps.len();
                    idx_map.insert(name.clone(), i);
                    grps.push(Grp {
                        name,
                        path,
                        vt: hdr.value_type,
                        any_nulls: false,
                        orig_records: 0,
                        ts: Vec::new(),
                        vals: Vec::new(),
                        valid: Vec::new(),
                        row_count: 0,
                    });
                    i
                }
            };
            let g = &mut grps[gi];
            let nr = hdr.row_count;
            let prev_rows = g.row_count;
            if prev_rows.checked_add(nr).is_none_or(|v| v > u32::MAX as usize) {
                return None;
            }
            if rvalid.is_some() && !g.any_nulls {
                g.any_nulls = true;
                g.valid.resize(prev_rows.div_ceil(8), 0);
                for j in 0..prev_rows {
                    g.valid[j >> 3] |= 1u8 << (j & 7);
                }
            }
            g.ts.extend_from_slice(&rts);
            g.vals.extend_from_slice(&rvals);
            if g.any_nulls {
                let new_rows = prev_rows + nr;
                g.valid.resize(new_rows.div_ceil(8), 0);
                for j in 0..nr {
                    let is_v = match &rvalid {
                        Some(rv) => (rv[j >> 3] >> (j & 7)) & 1 != 0,
                        None => true,
                    };
                    if is_v {
                        let k = prev_rows + j;
                        g.valid[k >> 3] |= 1u8 << (k & 7);
                    }
                }
            }
            g.row_count += nr;
            g.orig_records = g.orig_records.checked_add(1)?;
            total_orig += 1;
        }

        if total_orig == 0 || total_orig > u32::MAX as u64 || grps.is_empty() {
            return None;
        }

        let mut body = Vec::new();
        body.extend_from_slice(&(grps.len() as u32).to_le_bytes());
        let mut shaped = Vec::new();
        for g in &grps {
            shaped.clear();
            let valid_slice = if g.any_nulls { Some(g.valid.as_slice()) } else { None };
            reshape_from_le(g.row_count, g.vt, &g.ts, &g.vals, valid_slice, &mut shaped);
            body.push(g.vt.code());
            body.push(if g.any_nulls { FLAG_VALID } else { 0 });
            body.extend_from_slice(&(g.name.len() as u16).to_le_bytes());
            body.extend_from_slice(&(g.path.len() as u16).to_le_bytes());
            body.extend_from_slice(&0u16.to_le_bytes());
            body.extend_from_slice(&g.orig_records.to_le_bytes());
            body.extend_from_slice(&(g.row_count as u32).to_le_bytes());
            body.extend_from_slice(&(shaped.len() as u32).to_le_bytes());
            body.extend_from_slice(&g.name);
            body.extend_from_slice(&g.path);
            body.extend_from_slice(&shaped);
            if body.len() > batch_raw_cap {
                return None;
            }
        }

        let spill_level = self.compression.min(3);
        let zbuf = zstd::bulk::compress(&body, spill_level).ok()?;
        let plen = PAYLOAD_HDR_LEN + 4 + zbuf.len();
        let flen = FRAME_HDR_LEN + plen;
        if plen > MAX_RECORD_PAYLOAD || flen as u64 >= st.mem_bytes || flen as u64 > self.max_bytes {
            return None;
        }

        let last_seq = st.ring.back()?.seq;
        let mut frame = Vec::with_capacity(flen);
        frame.extend_from_slice(&(plen as u32).to_le_bytes());
        frame.extend_from_slice(&0u32.to_le_bytes());
        frame.extend_from_slice(&last_seq.to_le_bytes());
        frame.push(0);
        frame.push(FLAG_BATCH);
        frame.extend_from_slice(&0u16.to_le_bytes());
        frame.extend_from_slice(&0u16.to_le_bytes());
        frame.extend_from_slice(&0u16.to_le_bytes());
        frame.extend_from_slice(&(total_orig as u32).to_le_bytes());
        frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
        frame.extend_from_slice(&zbuf);
        stamp_frame_seq(&mut frame, last_seq);
        Some((frame, total_orig))
    }

    fn spill_ring_to_disk(&self, st: &mut SpoolState, force_fsync: bool) -> io::Result<()> {
        /* Never merge records currently in flight in drainer_loop into a FLAG_BATCH with later records:
         * FLAG_BATCH carries only its tail seq, so ack_up_to(in_flight_seq) would leave in-flight records
         * unpopped inside the batch and re-send them (duplicating rows on dup-by-default/counter series). */
        while let Some(rec) = st.ring.front() {
            if rec.seq > st.in_flight_seq {
                break;
            }
            let frame = rec.frame.clone();
            self.append_frame_to_disk(st, &frame, 1)?;
            let popped = st.ring.pop_front().unwrap();
            st.mem_bytes -= popped.frame.len() as u64;
        }
        if !st.ring.is_empty() {
            if let Some((bframe, borig)) = self.build_spill_batch(st) {
                self.append_frame_to_disk(st, &bframe, borig)?;
                st.ring.clear();
                st.mem_bytes = 0;
            } else {
                while let Some(rec) = st.ring.front() {
                    let frame = rec.frame.clone();
                    self.append_frame_to_disk(st, &frame, 1)?;
                    let popped = st.ring.pop_front().unwrap();
                    st.mem_bytes -= popped.frame.len() as u64;
                }
            }
        }
        if force_fsync {
            return self.sync_segments(st);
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
            let mut hdr28 = [0u8; FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            let got = match self.ensure_read_file(st)? {
                Some(f) => pread_exact_or_eof(f, &mut hdr28, read_off).unwrap_or(0),
                None => 0,
            };
            if got != hdr28.len() {
                st.disk_bytes -= seg_rem;
                st.queued_records -= seg_recs;
                st.dropped_records += seg_recs;
                st.dropped_bytes += seg_rem;
                freed += seg_rem;
                self.unlink_oldest_segment(st);
                continue;
            }
            let plen = u32::from_le_bytes(hdr28[0..4].try_into().unwrap()) as u64;
            let rseq = u64::from_le_bytes(hdr28[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].try_into().unwrap());
            let rorig = orig_records_from_hdr28(&hdr28).min(seg_recs);
            let flen = (FRAME_HDR_LEN as u64 + plen).min(seg_rem);
            st.segs[0].read_off += flen;
            st.segs[0].records -= rorig;
            st.disk_bytes -= flen;
            st.queued_records -= rorig;
            st.dropped_records += rorig;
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

    fn peek_frames(&self, st: &mut SpoolState) -> std::result::Result<Vec<PeekFrame>, Status> {
        let mut batch: Vec<PeekFrame> = Vec::new();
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
                let Some(hdr) = parse_payload_hdr(&payload) else {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                };
                if hdr.flags & FLAG_BATCH != 0 {
                    if !batch.is_empty() {
                        break;
                    }
                    batch.push(PeekFrame { seq: hdr.seq, payload, hdr });
                    return Ok(batch);
                }
                let rec = PeekFrame { seq: hdr.seq, payload, hdr };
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
                let Some(hdr) = parse_payload_hdr(payload) else {
                    return if !batch.is_empty() { Ok(batch) } else { Err(Status::Corrupt) };
                };
                let rec = PeekFrame { seq: hdr.seq, payload: payload.to_vec(), hdr };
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

    fn ack_up_to(&self, st: &mut SpoolState, up_to_seq: u64, rejected: bool, split_batch: Option<(u64, u64)>) {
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
            let seg_recs = st.segs[0].records;
            let mut hdr28 = [0u8; FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            let ok = match self.ensure_read_file(st) {
                Ok(Some(f)) => pread_exact_or_eof(f, &mut hdr28, read_off).map(|n| n == hdr28.len()).unwrap_or(false),
                _ => false,
            };
            if !ok {
                break;
            }
            let plen = u32::from_le_bytes(hdr28[0..4].try_into().unwrap()) as u64;
            let rseq = u64::from_le_bytes(hdr28[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].try_into().unwrap());
            if rseq > st.acked_seq {
                break;
            }
            let rorig = orig_records_from_hdr28(&hdr28).min(seg_recs);
            let flen = (FRAME_HDR_LEN as u64 + plen).min(write_off - read_off);
            st.segs[0].read_off += flen;
            st.segs[0].records -= rorig;
            st.disk_bytes -= flen;
            st.queued_records -= rorig;
            if let Some((bd, br)) = split_batch.filter(|&(bd, br)| rseq == up_to_seq && bd + br == rorig) {
                st.drained_records += bd;
                st.rejected_records += br;
                if bd > 0 {
                    st.drained_bytes += flen;
                }
            } else if rejected {
                st.rejected_records += rorig;
            } else {
                st.drained_records += rorig;
                st.drained_bytes += flen;
            }
            disk_popped += rorig;
            popped += rorig;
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
            if !st.failed
                && st.acked_seq > st.persisted_acked_seq
                && (unlinked || st.segs.is_empty() || st.acks_since_cursor >= CURSOR_EVERY)
                && {
                    let a = st.acked_seq;
                    self.write_cursor(st, a).is_ok()
                }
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

    fn drop_corrupt_head(&self, st: &mut SpoolState) {
        if !st.segs.is_empty() {
            let seg_rem = st.segs[0].write_off - st.segs[0].read_off;
            let seg_recs = st.segs[0].records;
            st.disk_bytes -= seg_rem;
            st.queued_records -= seg_recs;
            st.dropped_records += seg_recs;
            st.dropped_bytes += seg_rem;
            st.corrupt_frames += 1;
            self.unlink_oldest_segment(st);
            self.space_cv.notify_all();
            if st.queued_records == 0 {
                self.flush_cv.notify_all();
            }
        } else if let Some(rec) = st.ring.pop_front() {
            let flen = rec.frame.len() as u64;
            st.mem_bytes -= flen;
            st.queued_records -= 1;
            st.dropped_records += 1;
            st.dropped_bytes += flen;
            st.corrupt_frames += 1;
            if rec.seq > st.acked_seq {
                st.acked_seq = rec.seq;
            }
            self.space_cv.notify_all();
            self.flush_cv.notify_all();
        }
    }

    /// Skips ONLY the single corrupt frame whose `seq == bad_seq` after decompression/unshape
    /// failed outside the mutex. If concurrent DropOldest eviction already removed `bad_seq`,
    /// this is a no-op so we never drop an unrelated valid segment or later valid frames.
    fn skip_corrupt_frame(&self, st: &mut SpoolState, bad_seq: u64) {
        while st.segs.front().is_some_and(|s| s.records == 0 || s.read_off >= s.write_off) {
            self.unlink_oldest_segment(st);
        }
        if !st.segs.is_empty() {
            let read_off = st.segs[0].read_off;
            let write_off = st.segs[0].write_off;
            let seg_recs = st.segs[0].records;
            let mut hdr28 = [0u8; FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            let ok = match self.ensure_read_file(st) {
                Ok(Some(f)) => pread_exact_or_eof(f, &mut hdr28, read_off).map(|n| n == hdr28.len()).unwrap_or(false),
                _ => false,
            };
            if !ok {
                return;
            }
            let plen = u32::from_le_bytes(hdr28[0..4].try_into().unwrap()) as u64;
            let rseq = u64::from_le_bytes(hdr28[FRAME_HDR_LEN..FRAME_HDR_LEN + 8].try_into().unwrap());
            if rseq != bad_seq {
                return;
            }
            let rorig = orig_records_from_hdr28(&hdr28).min(seg_recs);
            let flen = (FRAME_HDR_LEN as u64 + plen).min(write_off - read_off);
            st.segs[0].read_off += flen;
            st.segs[0].records -= rorig;
            st.disk_bytes -= flen;
            st.queued_records -= rorig;
            st.dropped_records += rorig;
            st.dropped_bytes += flen;
            st.corrupt_frames += 1;
            if rseq > st.acked_seq {
                st.acked_seq = rseq;
            }
            let mut unlinked = false;
            if st.segs[0].read_off >= st.segs[0].write_off || st.segs[0].records == 0 {
                self.unlink_oldest_segment(st);
                unlinked = true;
            }
            st.cursor_dirty = true;
            st.acks_since_cursor += rorig;
            if !st.failed
                && st.acked_seq > st.persisted_acked_seq
                && (unlinked || st.segs.is_empty() || st.acks_since_cursor >= CURSOR_EVERY)
                && {
                    let a = st.acked_seq;
                    self.write_cursor(st, a).is_ok()
                }
            {
                st.persisted_acked_seq = st.acked_seq;
                st.acks_since_cursor = 0;
                st.cursor_dirty = false;
            }
            self.space_cv.notify_all();
            self.flush_cv.notify_all();
        } else if st.ring.front().is_some_and(|r| r.seq == bad_seq) {
            let rec = st.ring.pop_front().unwrap();
            let flen = rec.frame.len() as u64;
            st.mem_bytes -= flen;
            st.queued_records -= 1;
            st.dropped_records += 1;
            st.dropped_bytes += flen;
            st.corrupt_frames += 1;
            if bad_seq > st.acked_seq {
                st.acked_seq = bad_seq;
            }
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
            let hgot = pread_exact_or_eof(&f, &mut hdr, 0)?;
            let hdr_ok = hgot == hdr.len()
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
                let Some(parsed) = parse_payload_hdr(&payload) else {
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
                    valid_records += parsed.orig_records();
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

fn create_or_lookup_series(conn: &mut Client, name: &str, vt: ValueType, p: Option<&str>) -> Result<SeriesId> {
    match conn.series_create(name, vt, p) {
        Ok(id) => Ok(id),
        Err(Error::Server(Status::Invalid)) => {
            /* Existing series may carry flags (e.g. SERIES_UNIQUE_TS); accept if type matches.
             * Preserve the original Invalid if lookup/type reports NotFound or Invalid (e.g. an invalid
             * volume path for a non-existent series) so permanent rejections never loop forever. */
            match conn.series_lookup(name) {
                Ok(existing) => match conn.series_type(existing) {
                    Ok(actual) if actual == vt => Ok(existing),
                    Ok(_) | Err(Error::Server(Status::NotFound | Status::Invalid)) => {
                        Err(Error::Server(Status::Invalid))
                    }
                    Err(e) => Err(e),
                },
                Err(Error::Server(Status::NotFound | Status::Invalid)) => Err(Error::Server(Status::Invalid)),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}

fn ensure_declared_filter(
    inner: &SpoolInner,
    conn: &mut Client,
    sid: SeriesId,
    name: &str,
    cfg: &FilterConfig,
    first_ts: Option<i64>,
) -> Result<()> {
    if conn.server_version() < 17 {
        inner.note_decl_error(
            name,
            Status::Invalid.code(),
            format!("filter declaration for {name}: server does not support protocol 17"),
        );
        return Ok(());
    }
    let lc = cfg.to_lossy_config();
    match conn.series_lossy(sid) {
        Ok(cur) => {
            if cur.mode == lc.mode && cur.band.to_bits() == lc.band.to_bits() && cur.max_gap_ms == lc.max_gap_ms {
                inner.clear_decl_error(name);
                return Ok(());
            }
        }
        // SERIES_LOSSY_GET requires R_READ while SERIES_LOSSY_SET only needs R_RETENTION:
        // on Denied, proceed to set_lossy (the server treats identical configs as a no-op).
        Err(Error::Server(Status::Denied)) => {}
        Err(Error::Server(Status::Invalid)) => {
            inner.note_decl_error(
                name,
                Status::Invalid.code(),
                format!("filter declaration for {name}: {}", Status::Invalid),
            );
            return Ok(());
        }
        Err(e) => return Err(e),
    }
    let set_res = if let Some(ft) = first_ts.filter(|&t| t != LOSSY_TS_NOW) {
        match conn.set_lossy(sid, &lc.from_ts(ft)) {
            Err(Error::Server(Status::Invalid)) => conn.set_lossy(sid, &lc.from_ts(LOSSY_TS_NOW)),
            other => other,
        }
    } else {
        conn.set_lossy(sid, &lc.from_ts(LOSSY_TS_NOW))
    };
    match set_res {
        Ok(_) => {
            inner.clear_decl_error(name);
            Ok(())
        }
        Err(Error::Server(s @ (Status::Invalid | Status::Denied))) => {
            inner.note_decl_error(name, s.code(), format!("filter declaration for {name}: {s}"));
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn send_rows(
    inner: &SpoolInner,
    conn: &mut Client,
    cache: &mut HashMap<(String, ValueType, String), (SeriesId, u64)>,
    name: &str,
    path: &str,
    vt: ValueType,
    ts: &[i64],
    vals_le: &[u8],
    valid: Option<&[u8]>,
) -> Result<()> {
    let key = (name.to_owned(), vt, path.to_owned());
    let flt = if matches!(vt, ValueType::Float32 | ValueType::Float64) { inner.filter_for(name) } else { None };
    let first_ts = ts.iter().copied().min();
    let sid = match cache.get(&key).copied() {
        Some((id, cached_gen)) => {
            if let Some((cfg, cur_gen)) = flt {
                if cur_gen != cached_gen {
                    ensure_declared_filter(inner, conn, id, name, &cfg, first_ts)?;
                    cache.insert(key, (id, cur_gen));
                }
            }
            id
        }
        None => {
            let p = if path.is_empty() { None } else { Some(path) };
            let (id, fgen) = if let Some((cfg, cur_gen)) = flt {
                let lc = cfg.to_lossy_config();
                let id = if conn.server_version() < 17 {
                    inner.note_decl_error(
                        name,
                        Status::Invalid.code(),
                        format!("filter declaration for {name}: server does not support protocol 17"),
                    );
                    create_or_lookup_series(conn, name, vt, p)?
                } else {
                    match conn.create_lossy_series(name, vt, p, 0, &lc) {
                        Ok(id) => {
                            inner.clear_decl_error(name);
                            id
                        }
                        Err(Error::Server(decl_st @ (Status::Invalid | Status::Denied))) => {
                            match conn.series_lookup(name) {
                                Ok(existing) => match conn.series_type(existing) {
                                    Ok(actual) if actual == vt => {
                                        ensure_declared_filter(inner, conn, existing, name, &cfg, first_ts)?;
                                        existing
                                    }
                                    Ok(_) | Err(Error::Server(Status::NotFound | Status::Invalid)) => {
                                        return Err(Error::Server(Status::Invalid));
                                    }
                                    Err(e) => return Err(e),
                                },
                                Err(Error::Server(Status::NotFound)) => {
                                    let plain_id = conn.series_create(name, vt, p)?;
                                    inner.note_decl_error(
                                        name,
                                        decl_st.code(),
                                        format!("filter declaration for {name}: {decl_st}"),
                                    );
                                    plain_id
                                }
                                Err(Error::Server(Status::Invalid)) => {
                                    return Err(Error::Server(Status::Invalid));
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        Err(e) => return Err(e),
                    }
                };
                (id, cur_gen)
            } else {
                (create_or_lookup_series(conn, name, vt, p)?, 0)
            };
            cache.insert(key, (id, fgen));
            id
        }
    };

    let mut vals = Values::new(vt);
    vals.extend_wire(vals_le);
    let bm = valid.and_then(|b| Bitmap::from_bytes(b.to_vec(), ts.len()));

    if let (Values::Float32(fv), None) = (&vals, &bm) {
        conn.insert_series(sid, ts, fv)
    } else {
        let col = ColumnRef { values: vals.as_ref(), valid: bm.as_ref() };
        conn.insert_series_values(sid, ts, col)
    }
}

enum DrainError {
    /// Local spool payload failed decompression, layout validation, or unshaping.
    LocalCorrupt,
    /// Network, protocol, or server error (including server-returned Status::Corrupt).
    Remote(Error),
}

fn send_single_frames(
    inner: &SpoolInner,
    conn: &mut Client,
    cache: &mut HashMap<(String, ValueType, String), (SeriesId, u64)>,
    batch: &[PeekFrame],
) -> std::result::Result<(), DrainError> {
    let first = &batch[0];
    let name = first.name();
    let path = first.path();
    let vt = first.hdr.value_type;

    let total_rows: usize = batch.iter().map(|r| r.hdr.row_count).sum();
    let any_nulls = batch.iter().any(|r| r.hdr.flags & FLAG_VALID != 0);

    let mut ts_all = Vec::with_capacity(total_rows);
    let mut vals_all = Vec::with_capacity(total_rows * vt.wire_width());
    let mut valid_all = if any_nulls { Some(Bitmap::default()) } else { None };

    for r in batch {
        let Some((rts, rvals, rvalid)) = unpack_single_payload(&r.payload, &r.hdr) else {
            return Err(DrainError::LocalCorrupt);
        };
        ts_all.extend_from_slice(&rts);
        vals_all.extend_from_slice(&rvals);
        if let Some(bm) = valid_all.as_mut() {
            if let Some(rv) = rvalid {
                bm.extend_from_wire(&rv, r.hdr.row_count);
            } else {
                bm.extend_valid(r.hdr.row_count);
            }
        }
    }

    send_rows(inner, conn, cache, name, path, vt, &ts_all, &vals_all, valid_all.as_ref().map(Bitmap::as_bytes))
        .map_err(DrainError::Remote)
}

fn is_permanent_record_error(e: &Error) -> bool {
    matches!(e, Error::Server(Status::Dropped | Status::Summarized | Status::Invalid))
}

fn send_batch_frame(
    inner: &SpoolInner,
    conn: &mut Client,
    cache: &mut HashMap<(String, ValueType, String), (SeriesId, u64)>,
    frame: &PeekFrame,
) -> std::result::Result<(u64, u64, Option<(i32, String)>), DrainError> {
    let body_slice = &frame.payload[frame.hdr.body_off..];
    let raw_len = u32::from_le_bytes(body_slice[0..4].try_into().unwrap()) as usize;
    let body = zstd::bulk::decompress(&body_slice[4..], raw_len).map_err(|_| DrainError::LocalCorrupt)?;
    if body.len() != raw_len || raw_len < 4 {
        return Err(DrainError::LocalCorrupt);
    }
    let nseries = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if nseries == 0 {
        return Err(DrainError::LocalCorrupt);
    }

    // Pre-validate batch layout and reshape bounds before allocating or sending any series.
    let mut off = 4usize;
    let mut sum_orig = 0u64;
    for _ in 0..nseries {
        if off + BATCH_SER_HDR_LEN > raw_len {
            return Err(DrainError::LocalCorrupt);
        }
        let sh = &body[off..off + BATCH_SER_HDR_LEN];
        let vt = ValueType::from_code(sh[0]).ok_or(DrainError::LocalCorrupt)?;
        let sf = sh[1];
        let nlen = u16::from_le_bytes(sh[2..4].try_into().unwrap()) as usize;
        let plen = u16::from_le_bytes(sh[4..6].try_into().unwrap()) as usize;
        let resv = u16::from_le_bytes(sh[6..8].try_into().unwrap());
        let orig_recs = u32::from_le_bytes(sh[8..12].try_into().unwrap()) as u64;
        let nrows = u32::from_le_bytes(sh[12..16].try_into().unwrap()) as usize;
        let slen = u32::from_le_bytes(sh[16..20].try_into().unwrap()) as usize;
        if (sf & !FLAG_VALID) != 0 || resv != 0 || nlen == 0 || orig_recs == 0 || nrows == 0 {
            return Err(DrainError::LocalCorrupt);
        }
        let has_valid = sf & FLAG_VALID != 0;
        let min_slen = reshape_min(nrows, vt, has_valid).ok_or(DrainError::LocalCorrupt)?;
        let max_slen = reshape_bound(nrows, vt, has_valid).ok_or(DrainError::LocalCorrupt)?;
        if slen < min_slen || slen > max_slen {
            return Err(DrainError::LocalCorrupt);
        }
        let next = off
            .checked_add(BATCH_SER_HDR_LEN)
            .and_then(|v| v.checked_add(nlen))
            .and_then(|v| v.checked_add(plen))
            .and_then(|v| v.checked_add(slen))
            .ok_or(DrainError::LocalCorrupt)?;
        if next > raw_len {
            return Err(DrainError::LocalCorrupt);
        }
        let nm = &body[off + BATCH_SER_HDR_LEN..off + BATCH_SER_HDR_LEN + nlen];
        let pt = &body[off + BATCH_SER_HDR_LEN + nlen..off + BATCH_SER_HDR_LEN + nlen + plen];
        if nm.contains(&0) || std::str::from_utf8(nm).is_err() || pt.contains(&0) || std::str::from_utf8(pt).is_err() {
            return Err(DrainError::LocalCorrupt);
        }
        sum_orig += orig_recs;
        off = next;
    }
    if off != raw_len || sum_orig != frame.hdr.row_count as u64 {
        return Err(DrainError::LocalCorrupt);
    }

    let mut drained = 0u64;
    let mut rejected = 0u64;
    let mut last_perm: Option<(i32, String)> = None;
    off = 4;
    for _ in 0..nseries {
        let sh = &body[off..off + BATCH_SER_HDR_LEN];
        let vt = ValueType::from_code(sh[0]).unwrap();
        let has_valid = sh[1] & FLAG_VALID != 0;
        let nlen = u16::from_le_bytes(sh[2..4].try_into().unwrap()) as usize;
        let plen = u16::from_le_bytes(sh[4..6].try_into().unwrap()) as usize;
        let orig_recs = u32::from_le_bytes(sh[8..12].try_into().unwrap()) as u64;
        let nrows = u32::from_le_bytes(sh[12..16].try_into().unwrap()) as usize;
        let slen = u32::from_le_bytes(sh[16..20].try_into().unwrap()) as usize;
        let nm_start = off + BATCH_SER_HDR_LEN;
        let pt_start = nm_start + nlen;
        let sd_start = pt_start + plen;
        let nm = std::str::from_utf8(&body[nm_start..pt_start]).unwrap();
        let pt = std::str::from_utf8(&body[pt_start..sd_start]).unwrap();
        let sd = &body[sd_start..sd_start + slen];
        off = sd_start + slen;

        let (ts, vals, valid) = unshape_to_le(sd, nrows, vt, has_valid).ok_or(DrainError::LocalCorrupt)?;
        match send_rows(inner, conn, cache, nm, pt, vt, &ts, &vals, valid.as_deref()) {
            Ok(()) => drained += orig_recs,
            Err(e) if is_permanent_record_error(&e) => {
                rejected += orig_recs;
                last_perm = Some((e.code(), e.to_string()));
            }
            Err(e) => return Err(DrainError::Remote(e)),
        }
    }
    Ok((drained, rejected, last_perm))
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
    let mut cache: HashMap<(String, ValueType, String), (SeriesId, u64)> = HashMap::new();
    let mut backoff = inner.initial_backoff;
    let mut rng = (Arc::as_ptr(&inner) as u64) ^ 0x9e37_79b9_7f4a_7c15;
    if rng == 0 {
        rng = 1;
    }

    loop {
        if conn.is_none() {
            {
                let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                st.in_flight_seq = 0;
                while !st.closed && (st.failed || st.queued_records == 0) {
                    /* a failed spool sends nothing more (SpoolInner::fail) */
                    st = inner.drain_cv.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                if st.closed {
                    break;
                }
            }
            match Client::connect_nodes(&inner.nodes, &inner.connect) {
                Ok(mut c) => {
                    let _ = c.set_retry(inner.retry_budget);
                    let _ = c.set_compression(inner.compression);
                    cache.clear();
                    backoff = inner.initial_backoff;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.connected = true;
                    st.reconnects += 1;
                    if !st.failed {
                        /* a fail-stop keeps its error for stats */
                        st.decl_errors.clear();
                        st.last_error_code = 0;
                        st.last_error = None;
                    }
                    conn = Some(c);
                }
                Err(e) => {
                    {
                        let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.in_flight_seq = 0;
                        st.connected = false;
                        st.note_error(e.code(), e.to_string());
                    }
                    let wait = jitter_duration(backoff, &mut rng);
                    backoff = backoff.saturating_mul(2).min(inner.max_backoff);
                    sleep_backoff(&inner, wait);
                    continue;
                }
            }
        }

        let batch_res = {
            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
            st.in_flight_seq = 0;
            while !st.closed && (st.failed || st.queued_records == 0) {
                st = inner.drain_cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
            if st.closed {
                break;
            }
            let r = inner.peek_frames(&mut st);
            match &r {
                Ok(b) if !b.is_empty() => st.in_flight_seq = b.last().unwrap().seq,
                Err(Status::Corrupt) => inner.drop_corrupt_head(&mut st),
                _ => {}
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

        let c = conn.as_mut().unwrap();
        if batch.len() == 1 && (batch[0].hdr.flags & FLAG_BATCH) != 0 {
            match send_batch_frame(&inner, c, &mut cache, &batch[0]) {
                Ok((bd, br, perm)) => {
                    let bseq = batch[0].seq;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some((code, msg)) = perm {
                        st.note_error(code, msg);
                    } else {
                        st.clear_ack_error();
                    }
                    inner.ack_up_to(&mut st, bseq, false, Some((bd, br)));
                    backoff = inner.initial_backoff;
                    continue;
                }
                Err(DrainError::LocalCorrupt) => {
                    let bseq = batch[0].seq;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    inner.skip_corrupt_frame(&mut st, bseq);
                    continue;
                }
                Err(DrainError::Remote(e)) => {
                    conn = None;
                    cache.clear();
                    {
                        let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.in_flight_seq = 0;
                        st.connected = false;
                        st.note_error(e.code(), e.to_string());
                    }
                    let wait = jitter_duration(backoff, &mut rng);
                    backoff = backoff.saturating_mul(2).min(inner.max_backoff);
                    sleep_backoff(&inner, wait);
                    continue;
                }
            }
        }

        match send_single_frames(&inner, c, &mut cache, &batch) {
            Ok(()) => {
                let last_seq = batch.last().unwrap().seq;
                let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                st.clear_ack_error();
                inner.ack_up_to(&mut st, last_seq, false, None);
                backoff = inner.initial_backoff;
                continue;
            }
            Err(DrainError::Remote(e)) if !is_permanent_record_error(&e) => {
                conn = None;
                cache.clear();
                {
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.in_flight_seq = 0;
                    st.connected = false;
                    st.note_error(e.code(), e.to_string());
                }
            }
            Err(err) => {
                if batch.len() == 1 {
                    let seq = batch[0].seq;
                    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                    match err {
                        DrainError::LocalCorrupt => inner.skip_corrupt_frame(&mut st, seq),
                        DrainError::Remote(e) => {
                            st.note_error(e.code(), e.to_string());
                            inner.ack_up_to(&mut st, seq, true, None);
                        }
                    }
                    continue;
                }
                let mut transient: Option<Error> = None;
                for rec in &batch {
                    match send_single_frames(&inner, c, &mut cache, std::slice::from_ref(rec)) {
                        Ok(()) => {
                            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.clear_ack_error();
                            inner.ack_up_to(&mut st, rec.seq, false, None);
                            if st.failed {
                                break; /* a cursor sync failed: the drainer sends nothing more (fail-stop) */
                            }
                        }
                        Err(DrainError::LocalCorrupt) => {
                            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            inner.skip_corrupt_frame(&mut st, rec.seq);
                            if st.failed {
                                break;
                            }
                        }
                        Err(DrainError::Remote(ie)) if is_permanent_record_error(&ie) => {
                            let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            if !st.failed {
                                st.last_error_code = ie.code();
                                st.last_error = Some(ie.to_string());
                            }
                            inner.ack_up_to(&mut st, rec.seq, true, None);
                            if st.failed {
                                break;
                            }
                        }
                        Err(DrainError::Remote(ie)) => {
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
                    st.in_flight_seq = 0;
                    st.connected = false;
                    st.note_error(te.code(), te.to_string());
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
/// Writes append to a bounded in-memory ring and spill to CRC32C-framed, ZSTD-compressed segment files
/// in `spool_dir` while the server is unreachable or slow, then drain in FIFO order on reconnect.
/// Series names are resolved on every fresh connection so stale session state is never relied upon.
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

        create_dir_all_synced(&opts.spool_dir)?;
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
                failed: false,
                flush_nudge: false,
                lock_file: Some(lock_file),
                filters: HashMap::new(),
                decl_filters: HashMap::new(),
                filter_gen: 0,
                ring: VecDeque::new(),
                mem_bytes: 0,
                segs: VecDeque::new(),
                read_file: None,
                write_file: None,
                disk_bytes: 0,
                next_seg_id: 1,
                next_seq: 1,
                in_flight_seq: 0,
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
                decl_errors: HashMap::new(),
            }),
            drain_cv: Condvar::new(),
            space_cv: Condvar::new(),
            flush_cv: Condvar::new(),
            #[cfg(test)]
            fail_sync_at: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            syncs: std::sync::atomic::AtomicU64::new(0),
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

    /// Configures (or clears with `None`) a client-side deadband / swinging-door filter for `series`.
    ///
    /// Float32 and float64 writes for `series` are filtered before enqueueing, any pending swinging-door
    /// sample is flushed on filter change, [`flush`](Self::flush), and [`close`](Self::close), and the
    /// drainer declares the filter on the server when resolving `series`.
    ///
    /// Notes:
    /// - Filter state and declarations live in memory per `Spool` instance (the shared disk spool
    ///   segment format does not store filter configs); pending swinging-door points are held in
    ///   memory until flushed or closed, so `fsync(true)` with `mem_bytes(0)` only makes emitted
    ///   points crash-durable.
    /// - Declaring a filter on the server requires the `retention` right (`R_RETENTION`) and protocol
    ///   version >= 17. If declaration is rejected or denied, the drainer records the error in
    ///   `stats().last_error` without discarding rows.
    /// - Clearing with `None` flushes any pending point and retains the last declaration in memory so
    ///   already-queued filtered frames are still declared on connect. Replacing a filter with a new
    ///   config updates the declaration to the new config. The declaration replaces any existing
    ///   server-side quantization setting (such as `Step10`) on the series, since a series has one
    ///   active lossy mode.
    /// - Under [`FullPolicy::Block`], flushing a pending point when replacing or clearing a filter
    ///   may block until space is available.
    pub fn set_filter(&self, series: &str, filter: Option<FilterConfig>) -> Result<()> {
        if series.is_empty() || series.len() > 65_535 || series.as_bytes().contains(&0) {
            return Err(Error::InvalidArgument("invalid series name".into()));
        }
        let series_owned = series.to_owned();
        let compression = self.inner.compression;
        self.inner.stage_and_enqueue_one(None, |st| {
            let mut frame = None;
            if let Some(old) = st.filters.get(&series_owned) {
                if let Some(vt) = old.last_vt {
                    let mut cloned = old.filter.clone();
                    if let Some((pt, pv)) = cloned.flush() {
                        frame = Some(encode_pending_point(
                            &series_owned,
                            old.last_path.as_deref(),
                            vt,
                            pt,
                            pv,
                            compression,
                        )?);
                    }
                }
            }
            let s_commit = series_owned.clone();
            Ok((
                frame,
                move |st: &mut SpoolState| {
                    st.filters.remove(&s_commit);
                    if let Some(cfg) = filter {
                        st.filter_gen = st.filter_gen.wrapping_add(1).max(1);
                        let g = st.filter_gen;
                        st.decl_filters.insert(s_commit.clone(), (cfg, g));
                        st.filters.insert(
                            s_commit,
                            SpoolFilterEntry {
                                filter: SeriesFilter::new(cfg),
                                last_vt: None,
                                last_path: None,
                            },
                        );
                    }
                },
            ))
        })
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

    /// Enqueues counter deltas ([`ValueType::Counter`]) for `series` in the default volume.
    pub fn write_counter(&self, series: &str, ts: &[i64], deltas: &[i64]) -> Result<()> {
        if deltas.contains(&i64::MIN) {
            return Err(Error::InvalidArgument("counter delta cannot be i64::MIN (reserved for null)".into()));
        }
        self.write_values_at(series, None, ts, ColumnRef::counters(deltas))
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

        let vt = values.value_type();
        let compression = self.inner.compression;
        let has_filter = if matches!(vt, ValueType::Float32 | ValueType::Float64) {
            self.inner.state.lock().unwrap_or_else(|e| e.into_inner()).filters.contains_key(series)
        } else {
            false
        };

        // Encode unfiltered writes outside the global state lock so concurrent writers do not serialize on ZSTD.
        if !has_filter {
            let frame = encode_frame_unseq(series, path, ts, values, compression)?;
            let flen = frame.len() as u64;
            if flen > self.inner.max_bytes {
                return Err(Error::InvalidArgument(format!(
                    "encoded record ({flen} bytes) exceeds max_bytes ({})",
                    self.inner.max_bytes
                )));
            }
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if st.closed {
                    return Err(Error::Server(Status::Stopped));
                }
                if st.failed {
                    return Err(Error::Io(failed_err()));
                }
                // If a filter was installed concurrently for this float series, take the filtered path below.
                if matches!(vt, ValueType::Float32 | ValueType::Float64) && st.filters.contains_key(series) {
                    drop(st);
                    break;
                }
                if self.inner.full_policy == FullPolicy::Block
                    && st.mem_bytes + st.disk_bytes + flen > self.inner.max_bytes
                {
                    if !st.ring.is_empty() {
                        self.inner.spill_ring_to_disk(&mut st, false)?;
                    }
                    if st.mem_bytes + st.disk_bytes + flen > self.inner.max_bytes {
                        let (guard, wr) = self.inner.wait_for_space(st, None);
                        st = guard;
                        wr?;
                        continue;
                    }
                }
                return self.inner.append_one_frame_now(&mut st, frame, false);
            }
        }

        // If a float series changed value type (e.g. f32 -> f64), flush and commit any pending point
        // from the old type first in its own single-frame enqueue so partial failures cannot duplicate.
        let need_type_flush = {
            let st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            st.filters.get(series).and_then(|e| e.last_vt).is_some_and(|old_vt| old_vt != vt)
        };
        if need_type_flush {
            self.inner.stage_and_enqueue_one(None, |st| {
                let commit_data = if let Some(entry) = st.filters.get(series) {
                    if entry.last_vt.is_some_and(|old_vt| old_vt != vt) {
                        self.inner.flush_one_pending_staged(st, series)?.map(|(f, staged)| (f, series.to_owned(), staged))
                    } else {
                        None
                    }
                } else {
                    None
                };
                let (frame, commit_pair) = match commit_data {
                    Some((f, s, staged)) => (Some(f), Some((s, staged))),
                    None => (None, None),
                };
                Ok((
                    frame,
                    move |st: &mut SpoolState| {
                        if let Some((s, staged)) = commit_pair {
                            if let Some(entry) = st.filters.get_mut(&s) {
                                entry.filter = staged;
                            }
                        }
                    },
                ))
            })?;
        }
        self.inner.stage_and_enqueue_one(None, |st| {
            let (frame, commit_data) = if let Some(entry) = st.filters.get(series) {
                let mut staged = entry.filter.clone();
                let (out_ts, out_col) = staged.filter_column(ts, values, false)?;
                let frame = if out_ts.is_empty() {
                    None
                } else {
                    Some(encode_frame_unseq(series, path, &out_ts, ColumnRef::from(&out_col), compression)?)
                };
                (frame, Some((series.to_owned(), staged, vt, path.map(str::to_owned))))
            } else {
                let frame = encode_frame_unseq(series, path, ts, values, compression)?;
                (Some(frame), None)
            };
            Ok((
                frame,
                move |st: &mut SpoolState| {
                    if let Some((s, staged, vty, p)) = commit_data {
                        if let Some(entry) = st.filters.get_mut(&s) {
                            entry.filter = staged;
                            entry.last_vt = Some(vty);
                            entry.last_path = p;
                        }
                    }
                },
            ))
        })
    }

    /// Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).
    /// On `Ok` the spool's cursor is durable too: after a power loss those records are not sent again.
    ///
    /// Pass `None` to wait indefinitely, or `Some(timeout)` to return an `Error::Io` (`TimedOut`) on expiry.
    pub fn flush(&self, timeout: Option<Duration>) -> Result<()> {
        let deadline = timeout.map(|d| Instant::now() + d);
        // Flush pending filter samples one series at a time so each frame fits max_bytes independently
        // and commits immediately on enqueue (no partial multi-frame failure or lost wakeup).
        for name in self.inner.pending_filter_names() {
            match self.inner.stage_and_enqueue_one(deadline, |st| {
                let (frame, staged_opt) = match self.inner.flush_one_pending_staged(st, &name)? {
                    Some((f, s)) => (Some(f), Some(s)),
                    None => (None, None),
                };
                let n = name.clone();
                Ok((
                    frame,
                    move |st: &mut SpoolState| {
                        if let Some(staged) = staged_opt {
                            if let Some(entry) = st.filters.get_mut(&n) {
                                entry.filter = staged;
                            }
                        }
                    },
                ))
            }) {
                Ok(()) => {}
                Err(Error::Server(Status::Stopped)) => break,
                Err(e) => return Err(e),
            }
        }
        let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let target_seq = st.next_seq.saturating_sub(1);
        if st.queued_records > 0 && st.acked_seq < target_seq {
            st.flush_nudge = true;
            self.inner.drain_cv.notify_one();
        }
        while !st.closed && !st.failed && st.queued_records > 0 && st.acked_seq < target_seq {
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
        /* What flush answered Ok for stays delivered across a power loss: the cursor is written now, not only at the
         * next segment unlink or CURSOR_EVERY acks (records appended behind the target keep the active segment, so
         * neither comes), or a replay after a cut would send acknowledged records again and an older value could win
         * over a later write of another client (the C client's tsdbc_spool_flush). */
        if !st.closed && !st.failed && st.cursor_dirty && st.acked_seq > st.persisted_acked_seq {
            let a = st.acked_seq;
            match self.inner.write_cursor(&mut st, a) {
                Ok(()) => {
                    st.persisted_acked_seq = a;
                    st.acks_since_cursor = 0;
                    st.cursor_dirty = false;
                }
                Err(e) if !st.failed => return Err(Error::Io(e)),
                Err(_) => {}
            }
        }
        if st.failed {
            /* acknowledged or not, a cursor or segment this spool wrote may not be durable */
            return Err(Error::Io(failed_err()));
        }
        /* a close that began meanwhile writes the cursor only after its join: what was acknowledged is not behind a
         * durable cursor yet, so Ok would promise too much (the C client's flush, mutant flushcloserace there) */
        let covered = st.acked_seq.min(target_seq);
        if st.closed
            && ((st.queued_records > 0 && st.acked_seq < target_seq)
                || (st.cursor_dirty && st.persisted_acked_seq < covered))
        {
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
            failed: st.failed,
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
                /* the promise of close(): every record still queued is on disk, durable (sync_segments); a failed
                 * spool writes nothing more, its reopen recovers from what is on disk */
                let r = if st.failed {
                    Err(failed_err())
                } else {
                    let mut pending_err: Option<io::Error> = None;
                    let allow_overflow = self.inner.full_policy == FullPolicy::Block;
                    let names: Vec<String> = st.filters.keys().cloned().collect();
                    for name in names {
                        match self.inner.flush_one_pending_staged(&st, &name) {
                            Ok(Some((frame, staged))) => {
                                if !allow_overflow && frame.len() as u64 > self.inner.max_bytes {
                                    st.dropped_records += 1;
                                    st.dropped_bytes += frame.len() as u64;
                                    if pending_err.is_none() {
                                        pending_err = Some(io::Error::other(format!(
                                            "pending filter frame ({} bytes) exceeds max_bytes ({})",
                                            frame.len(),
                                            self.inner.max_bytes
                                        )));
                                    }
                                    continue;
                                }
                                let flen = frame.len() as u64;
                                match self.inner.append_one_frame_now(&mut st, frame, allow_overflow) {
                                    Ok(()) => {
                                        if let Some(entry) = st.filters.get_mut(&name) {
                                            entry.filter = staged;
                                        }
                                    }
                                    Err(e) => {
                                        if !st.failed {
                                            st.dropped_records += 1;
                                            st.dropped_bytes += flen;
                                        }
                                        if pending_err.is_none() {
                                            pending_err = Some(match e {
                                                Error::Io(io_e) => io_e,
                                                other => io::Error::other(other.to_string()),
                                            });
                                        }
                                        if st.failed {
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(None) => {}
                            Err(e) => {
                                if pending_err.is_none() {
                                    pending_err = Some(match e {
                                        Error::Io(io_e) => io_e,
                                        other => io::Error::other(other.to_string()),
                                    });
                                }
                            }
                        }
                    }
                    // Always attempt the final spill/sync unless fail-stopped, preserving ring records.
                    let sync_res = if st.failed {
                        Err(failed_err())
                    } else if !st.ring.is_empty() {
                        self.inner.spill_ring_to_disk(&mut st, true)
                    } else {
                        self.inner.sync_segments(&mut st)
                    };
                    match (pending_err, sync_res) {
                        (Some(e), _) => Err(e),
                        (None, r) => r,
                    }
                };
                if let Err(e) = r {
                    spill_err = Some(e);
                    while let Some(rec) = st.ring.pop_front() {
                        let flen = rec.frame.len() as u64;
                        st.mem_bytes -= flen;
                        st.queued_records -= 1;
                        st.dropped_records += 1;
                        st.dropped_bytes += flen;
                    }
                }
                self.inner.drain_cv.notify_all();
                self.inner.space_cv.notify_all();
                self.inner.flush_cv.notify_all();
            }
        }

        let mut drainer_guard = self.drainer.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(h) = drainer_guard.take() {
            let _ = h.join();
        }

        {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.failed && st.cursor_dirty && st.acked_seq > st.persisted_acked_seq {
                let a = st.acked_seq;
                if let Err(e) = self.inner.write_cursor(&mut st, a) {
                    if spill_err.is_none() {
                        spill_err = Some(e);
                    }
                } else {
                    st.persisted_acked_seq = st.acked_seq;
                    st.cursor_dirty = false;
                }
            }
            /* a sync that failed here or before, the drainer's cursor during the join too, is told: the
             * application must not take the records for durable (C's tsdbc_spool_close does the same) */
            if spill_err.is_none() && st.failed {
                spill_err = Some(failed_err());
            }
            /* the segments were synced above and the drainer only reads them */
            st.read_file = None;
            st.write_file = None;
            st.lock_file = None;
        }
        drop(drainer_guard);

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

    /// Fail-stop after a failed fsync (SpoolInner::fail; the C client's crashfs sweeps in tests/test_spool.c plant the
    /// failure itself): writes and flush fail, stats say so, close writes nothing, and a reopen recovers every record
    /// that was spooled before the failure.
    #[test]
    fn failed_fsync_stops_the_spool_until_reopened() {
        let dir = std::env::temp_dir().join(format!("tsdb_spool_failstop_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let opts = || SpoolOptions::new(dir.join("a/b")).mem_bytes(0);
        let sp = Spool::open("127.0.0.1:1", opts()).unwrap();
        sp.write_series("s", &[1, 2], &[1.0, 2.0]).unwrap();
        assert!(!sp.stats().failed);
        {
            let mut st = sp.inner.state.lock().unwrap();
            let _ = sp.inner.fail(&mut st, "fsync of a segment", io::Error::from_raw_os_error(EIO));
        }
        let st = sp.stats();
        assert!(st.failed);
        assert!(st.last_error.as_deref().unwrap_or("").contains("fsync of a segment"));
        assert!(matches!(sp.write_series("s", &[3], &[3.0]), Err(Error::Io(_))));
        assert!(matches!(sp.flush(Some(Duration::from_millis(50))), Err(Error::Io(_))));
        assert!(sp.close().is_err());
        drop(sp);
        let sp = Spool::open("127.0.0.1:1", opts()).unwrap();
        let st = sp.stats();
        assert!(!st.failed);
        assert_eq!(st.queued_records, 1, "the record spooled before the failure is recovered, the refused one is not");
        sp.close().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    /// A fail-stop that lands while close() joins the drainer (the drainer's cursor sync) is told by close(), as
    /// C's tsdbc_spool_close does, and the fail-stop's error code stays in stats.
    #[test]
    fn close_reports_a_failure_during_the_join() {
        let dir = std::env::temp_dir().join(format!("tsdb_spool_failjoin_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sp = Spool::open("127.0.0.1:1", SpoolOptions::new(dir.clone()).mem_bytes(0)).unwrap();
        sp.write_series("s", &[1, 2], &[1.0, 2.0]).unwrap();
        let held = sp.drainer.lock().unwrap(); /* close() stops between its spill and the join */
        std::thread::scope(|sc| {
            let closer = sc.spawn(|| sp.close());
            while !sp.inner.state.lock().unwrap().closed {
                std::thread::sleep(Duration::from_millis(1));
            }
            {
                let mut st = sp.inner.state.lock().unwrap();
                let _ = sp.inner.fail(&mut st, "fsync of the cursor", io::Error::from_raw_os_error(EIO));
            }
            drop(held);
            assert!(closer.join().unwrap().is_err(), "close() must report the drainer's failed cursor sync");
        });
        let st = sp.stats();
        assert!(st.failed);
        assert_eq!(st.last_error_code, Status::Io.code());
        let _ = fs::remove_dir_all(&dir);
    }

    /// A spool directory made under a parent that cannot be opened for its fsync (search permission, no read) fails
    /// the open and is removed again: a retry must fail as well, never find the directory and trust an entry that was
    /// never made durable (C: test_open_under_unreadable_parent, mutant mkdirkeep). Skipped as root.
    #[cfg(unix)]
    #[test]
    fn open_under_unreadable_parent_keeps_no_directory() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("open_under_unreadable_parent_keeps_no_directory: SKIP (root reads every directory)");
            return;
        }
        let dir = scratch("unreadable");
        let parent = dir.join("p");
        fs::create_dir_all(&parent).unwrap();
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o311)).unwrap();
        let spool = parent.join("spool");
        let first = Spool::open("127.0.0.1:1", SpoolOptions::new(spool.clone()).mem_bytes(0));
        let left = fs::symlink_metadata(&spool).is_ok();
        let second = Spool::open("127.0.0.1:1", SpoolOptions::new(spool.clone()).mem_bytes(0));
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        let _ = fs::remove_dir_all(&dir);
        assert!(first.is_err(), "the parent's fsync failed: the open must fail");
        assert!(!left, "a directory whose parent fsync failed must be removed again");
        assert!(second.is_err(), "a retry must make the directory anew and fail the same way");
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tsdb_spool_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// The server acknowledged every record written so far (as the drainer's ack path leaves the state).
    fn ack_all(sp: &Spool) {
        let mut st = sp.inner.state.lock().unwrap();
        st.acked_seq = st.next_seq - 1;
        st.cursor_dirty = true;
    }

    /// Every fsync of a segment, of the cursor or of the directory that fails stops the spool, whichever call made it
    /// (write, rotation, flush's cursor, close): the call answers an error, every later write and flush does too,
    /// stats say failed and close() tells. The sweep fails each fsync of the workload in turn, with fsync per write
    /// on and off; the last round fails none and must pass clean.
    #[test]
    fn every_failed_fsync_stops_the_spool() {
        use std::sync::atomic::Ordering::SeqCst;
        let rows: Vec<i64> = (0..300).collect();
        let vals: Vec<f32> = rows.iter().map(|&t| t as f32 * 1.5).collect();
        for fsync in [true, false] {
            let dir = scratch(&format!("eio_sweep_{fsync}"));
            let mut n = 1u64;
            loop {
                let _ = fs::remove_dir_all(&dir);
                let opts = SpoolOptions::new(dir.clone()).mem_bytes(0).segment_bytes(4096).compression(0).fsync(fsync);
                let sp = Spool::open("127.0.0.1:1", opts).unwrap();
                sp.inner.fail_sync_at.store(n, SeqCst);
                let fired = || sp.inner.syncs.load(SeqCst) >= n;
                let mut results: Vec<(String, bool, bool)> = Vec::new(); /* op, ok, the failure had come before */
                for i in 0..6i64 {
                    let before = fired();
                    let ok = sp.write_series("s", &rows.iter().map(|t| t + i * 1000).collect::<Vec<_>>(), &vals).is_ok();
                    results.push((format!("write {i}"), ok, before));
                    if i == 2 || i == 4 {
                        ack_all(&sp);
                        let before = fired();
                        let ok = sp.flush(Some(Duration::from_secs(5))).is_ok();
                        results.push((format!("flush after write {i}"), ok, before));
                    }
                }
                let before = fired();
                let ok = sp.close().is_ok();
                results.push(("close".into(), ok, before));
                let hit = fired();
                let failed = sp.stats().failed;
                drop(sp);
                if !hit {
                    assert!(results.iter().all(|r| r.1), "fsync={fsync}: a clean run failed: {results:?}");
                    assert!(!failed);
                    assert!(n > 5, "fsync={fsync}: the workload made only {} fsyncs", n - 1);
                    break;
                }
                assert!(failed, "fsync={fsync} sync #{n}: the failed fsync did not stop the spool: {results:?}");
                /* the op during which it failed, and every op after it, answered an error */
                let mut seen = false;
                for (i, r) in results.iter().enumerate() {
                    let during = !r.2 && results.get(i + 1).map(|x| x.2).unwrap_or(true);
                    if r.2 || during {
                        assert!(!r.1, "fsync={fsync} sync #{n}: {} answered Ok after the failed fsync: {results:?}", r.0);
                        seen = true;
                    }
                }
                assert!(seen);
                /* a reopen recovers from what is on disk */
                let sp = Spool::open("127.0.0.1:1", SpoolOptions::new(dir.clone())).unwrap();
                assert!(!sp.stats().failed);
                sp.close().unwrap();
                n += 1;
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// flush() answers Ok only with the cursor durable: records the server acknowledged are not sent again after a
    /// power loss, even when no segment was unlinked and fewer than CURSOR_EVERY acks came.
    #[test]
    fn flush_writes_the_cursor() {
        let dir = scratch("flushcursor");
        let sp = Spool::open("127.0.0.1:1", SpoolOptions::new(dir.clone()).mem_bytes(0)).unwrap();
        sp.write_series("s", &[1, 2], &[1.0, 2.0]).unwrap();
        sp.write_series("s", &[3], &[3.0]).unwrap();
        ack_all(&sp);
        let want = sp.inner.state.lock().unwrap().acked_seq;
        sp.flush(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(sp.inner.read_cursor(), want, "flush returned Ok without the cursor on disk");
        drop(sp);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn flush_during_close_promises_no_cursor_it_did_not_write() {
        let dir = scratch("flushclose");
        let sp = Spool::open("127.0.0.1:1", SpoolOptions::new(dir.clone()).mem_bytes(0)).unwrap();
        sp.write_series("s", &[1, 2], &[1.0, 2.0]).unwrap();
        sp.write_series("s", &[3], &[3.0]).unwrap();
        ack_all(&sp);
        let want = sp.inner.state.lock().unwrap().acked_seq;
        sp.inner.state.lock().unwrap().closed = true; /* a close began: it writes the cursor after its join */
        let r = sp.flush(Some(Duration::from_secs(5)));
        assert!(
            matches!(r, Err(Error::Server(Status::Stopped))) || (r.is_ok() && sp.inner.read_cursor() == want),
            "flush during a close answered {r:?} with cursor {} (want {want} or Stopped)",
            sp.inner.read_cursor()
        );
        drop(sp);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn clear_filter_retains_declaration_entry() {
        let dead_port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let dir = std::env::temp_dir().join(format!("spool-decl-retain-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sp = Spool::open(
            &format!("127.0.0.1:{dead_port}"),
            SpoolOptions::new(&dir).initial_backoff(Duration::from_millis(50)).max_backoff(Duration::from_millis(100)),
        )
        .unwrap();
        let cfg = FilterConfig::swing_door(0.25, 0).unwrap();
        sp.set_filter("s.retain", Some(cfg)).unwrap();
        sp.write_series("s.retain", &[1000, 2000, 3000], &[1.0, 2.0, 3.0]).unwrap();
        sp.set_filter("s.retain", None).unwrap();
        let retained = sp.inner.filter_for("s.retain").expect("declaration must stay retained after clear");
        assert_eq!(retained.0, cfg);
        assert_eq!(sp.stats().queued_records, 2);
        sp.close().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn crc32c_standard_vector() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c(b""), 0x0000_0000);
    }

    #[test]
    fn reshape_round_trips_all_types() {
        let ts = [1_700_000_000_000i64, 1_700_000_001_003, 1_700_000_001_998, i64::MIN, i64::MAX - 1];
        let valid = [0b10101u8];

        for vt in ValueType::ALL {
            let mut vals = Vec::new();
            match vt {
                ValueType::Float32 => {
                    for x in [1.5f32, -0.0, f32::from_bits(0x7fc0_1234), 4.2, 4.2] {
                        vals.extend_from_slice(&x.to_le_bytes());
                    }
                }
                ValueType::Float64 => {
                    for x in [1.25f64, -0.0, f64::from_bits(0x7ff8_0000_0000_1234), 9.5, 9.5] {
                        vals.extend_from_slice(&x.to_le_bytes());
                    }
                }
                ValueType::Int64 | ValueType::Counter => {
                    for x in [i64::MIN, -1, 0, 1, i64::MAX] {
                        vals.extend_from_slice(&x.to_le_bytes());
                    }
                }
                ValueType::Bool => vals.extend_from_slice(&[1, 0, 1, 1, 0]),
                ValueType::State => {
                    for x in [1u32, 2, 2, 100, 1] {
                        vals.extend_from_slice(&x.to_le_bytes());
                    }
                }
            }
            let mut shaped = Vec::new();
            reshape_from_le(ts.len(), vt, &ts, &vals, Some(&valid), &mut shaped);
            let (dts, dvals, dvalid) = unshape_to_le(&shaped, ts.len(), vt, true).unwrap();
            assert_eq!(dts, ts);
            assert_eq!(dvals, vals);
            assert_eq!(dvalid.unwrap(), valid);
        }
    }
}
