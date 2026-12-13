// SPDX-License-Identifier: AGPL-3.0-only
//! Lightweight HTTP + SSE transport for `tsdb-mcp` (`--http HOST:PORT`).
//!
//! Built on `std::net::TcpListener` with zero external HTTP crates:
//! - `GET  /health`                   — liveness/readiness JSON probe
//! - `POST /mcp`                      — MCP Streamable HTTP JSON-RPC 2.0 endpoint
//! - `GET  /sse`                      — legacy MCP SSE event stream (`event: endpoint`)
//! - `POST /message?sessionId=<id>`   — delivers JSON-RPC requests to an active SSE session
//!
//! Security hardening (per MCP Streamable-HTTP specification):
//! - Never sends wildcard `Access-Control-Allow-Origin: *`.
//! - Validates `Origin` (if present) against loopback origins (`localhost`, `127.0.0.1`, `[::1]`).
//! - Validates `Host` against DNS rebinding when bound to a loopback interface.
//! - Requires `Content-Type: application/json` on `POST /mcp` and `POST /message`.
//! - Caps concurrent connections (`MAX_CONCURRENT_CONNS`) and generates 128-bit random SSE session IDs.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;

use crate::backend::TsdbBackend;
use crate::protocol::McpServer;

const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_HTTP_HEADER_LINES: usize = 128;
const MAX_HTTP_HEADER_LINE_BYTES: usize = 8 * 1024;
const MAX_CONCURRENT_CONNS: usize = 64;

struct HttpState<B: TsdbBackend + Send + 'static> {
    server: Mutex<McpServer<B>>,
    read_only: bool,
    loopback_bind: bool,
    active_conns: AtomicUsize,
    sse_sessions: Mutex<HashMap<String, mpsc::SyncSender<String>>>,
    session_nonce: AtomicU64,
}

struct ConnGuard<B: TsdbBackend + Send + 'static> {
    state: Arc<HttpState<B>>,
}

impl<B: TsdbBackend + Send + 'static> Drop for ConnGuard<B> {
    fn drop(&mut self) {
        self.state.active_conns.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Runs the blocking HTTP/SSE MCP server on `bind_addr` until terminated.
pub fn serve_http<B: TsdbBackend + Send + 'static>(bind_addr: &str, server: McpServer<B>) -> io::Result<()> {
    let listener = TcpListener::bind(bind_addr)?;
    let local_addr = listener.local_addr()?;
    if !local_addr.ip().is_loopback() {
        eprintln!(
            "tsdb-mcp: WARNING: binding HTTP/SSE transport to non-loopback address {local_addr}; \
             only expose on a trusted network or behind an authenticating reverse proxy"
        );
    }
    eprintln!("tsdb-mcp listening on http://{local_addr} (endpoints: /mcp, /sse, /health)");
    serve_listener(listener, server)
}

/// Serves an already-bound [`TcpListener`] (handy for tests binding `127.0.0.1:0`).
pub fn serve_listener<B: TsdbBackend + Send + 'static>(listener: TcpListener, server: McpServer<B>) -> io::Result<()> {
    let read_only = server.is_read_only();
    let loopback_bind = listener.local_addr().map(|a| a.ip().is_loopback()).unwrap_or(true);
    let state = Arc::new(HttpState {
        server: Mutex::new(server),
        read_only,
        loopback_bind,
        active_conns: AtomicUsize::new(0),
        sse_sessions: Mutex::new(HashMap::new()),
        session_nonce: AtomicU64::new(1),
    });

    for incoming in listener.incoming() {
        let mut stream = match incoming {
            Ok(s) => s,
            Err(e) => {
                eprintln!("tsdb-mcp http accept error: {e}");
                continue;
            }
        };
        let prev = state.active_conns.fetch_add(1, Ordering::AcqRel);
        if prev >= MAX_CONCURRENT_CONNS {
            state.active_conns.fetch_sub(1, Ordering::AcqRel);
            let _ = write_json_response(
                &mut stream,
                503,
                "Service Unavailable",
                None,
                &json!({"error": "too many concurrent connections"}),
            );
            continue;
        }
        let st = Arc::clone(&state);
        thread::spawn(move || {
            let _guard = ConnGuard { state: Arc::clone(&st) };
            let _ = handle_connection(stream, st);
        });
    }
    Ok(())
}

/// Binds a listener on `bind_addr` and returns it along with its assigned [`SocketAddr`].
pub fn bind_http(bind_addr: &str) -> io::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(bind_addr)?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

fn handle_connection<B: TsdbBackend + Send + 'static>(stream: TcpStream, state: Arc<HttpState<B>>) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);

    let mut req_line = String::new();
    if read_bounded_line(&mut reader, &mut req_line, MAX_HTTP_HEADER_LINE_BYTES)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return write_json_response(
            &mut writer,
            400,
            "Bad Request",
            None,
            &json!({"error": "malformed HTTP request line"}),
        );
    }
    let method = parts[0];
    let target = parts[1];

    let mut content_length: usize = 0;
    let mut is_chunked = false;
    let mut origin: Option<String> = None;
    let mut host: Option<String> = None;
    let mut content_type: Option<String> = None;
    let mut header_count = 0usize;

    loop {
        let mut line = String::new();
        let n = read_bounded_line(&mut reader, &mut line, MAX_HTTP_HEADER_LINE_BYTES)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        header_count += 1;
        if header_count > MAX_HTTP_HEADER_LINES {
            return write_json_response(
                &mut writer,
                431,
                "Request Header Fields Too Large",
                None,
                &json!({"error": "too many HTTP headers"}),
            );
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            let val = v.trim();
            if key.eq_ignore_ascii_case("content-length") {
                content_length = match val.parse::<usize>() {
                    Ok(len) if len <= MAX_HTTP_BODY_BYTES => len,
                    Ok(_) => {
                        return write_json_response(
                            &mut writer,
                            413,
                            "Payload Too Large",
                            None,
                            &json!({"error": "request body exceeds 16 MiB limit"}),
                        );
                    }
                    Err(_) => {
                        return write_json_response(
                            &mut writer,
                            400,
                            "Bad Request",
                            None,
                            &json!({"error": "invalid Content-Length"}),
                        );
                    }
                };
            } else if key.eq_ignore_ascii_case("transfer-encoding") && val.to_ascii_lowercase().contains("chunked") {
                is_chunked = true;
            } else if key.eq_ignore_ascii_case("origin") {
                origin = Some(val.to_string());
            } else if key.eq_ignore_ascii_case("host") {
                host = Some(val.to_string());
            } else if key.eq_ignore_ascii_case("content-type") {
                content_type = Some(val.to_string());
            }
        }
    }

    // DNS-rebinding defense: when bound to loopback, reject non-loopback Host headers.
    if state.loopback_bind
        && let Some(ref h) = host
        && !is_loopback_host(h)
    {
        drain_unread(&mut reader, content_length);
        return write_json_response(
            &mut writer,
            403,
            "Forbidden",
            None,
            &json!({"error": "invalid Host header for loopback MCP server"}),
        );
    }

    // Origin validation (MCP Streamable HTTP requirement): reject non-loopback browser origins.
    let allowed_origin = match origin.as_deref() {
        None => None,
        Some(orig) if is_loopback_origin(orig) => Some(orig),
        Some(_) => {
            drain_unread(&mut reader, content_length);
            return write_json_response(
                &mut writer,
                403,
                "Forbidden",
                None,
                &json!({"error": "cross-origin requests are rejected by tsdb-mcp"}),
            );
        }
    };

    let (path, query) = target.split_once('?').unwrap_or((target, ""));

    if method == "OPTIONS" {
        return write_empty_response(&mut writer, 204, "No Content", allowed_origin);
    }

    match (method, path) {
        ("GET", "/health") => {
            let body = json!({
                "status": "ok",
                "server": "tsdb-mcp",
                "version": env!("CARGO_PKG_VERSION"),
                "read_only": state.read_only,
            });
            write_json_response(&mut writer, 200, "OK", allowed_origin, &body)
        }
        ("POST", "/mcp") => {
            if !is_json_content_type(content_type.as_deref()) {
                drain_unread(&mut reader, content_length);
                return write_json_response(
                    &mut writer,
                    415,
                    "Unsupported Media Type",
                    allowed_origin,
                    &json!({"error": "Content-Type must be application/json"}),
                );
            }
            let body = read_http_body(&mut reader, content_length, is_chunked)?;
            let resp = {
                let mut srv = state.server.lock().unwrap_or_else(|e| e.into_inner());
                srv.handle_raw(&body)
            };
            match resp {
                Some(v) => write_json_response(&mut writer, 200, "OK", allowed_origin, &v),
                None => write_empty_response(&mut writer, 202, "Accepted", allowed_origin),
            }
        }
        ("GET", "/sse") => handle_sse(writer, state, allowed_origin),
        ("POST", "/message") => {
            if !is_json_content_type(content_type.as_deref()) {
                drain_unread(&mut reader, content_length);
                return write_json_response(
                    &mut writer,
                    415,
                    "Unsupported Media Type",
                    allowed_origin,
                    &json!({"error": "Content-Type must be application/json"}),
                );
            }
            let body = read_http_body(&mut reader, content_length, is_chunked)?;
            let session_id = parse_query_param(query, "sessionId");
            let Some(sid) = session_id else {
                return write_json_response(
                    &mut writer,
                    400,
                    "Bad Request",
                    allowed_origin,
                    &json!({"error": "missing sessionId query parameter"}),
                );
            };
            let tx = {
                let sessions = state.sse_sessions.lock().unwrap_or_else(|e| e.into_inner());
                sessions.get(&sid).cloned()
            };
            let Some(tx) = tx else {
                return write_json_response(
                    &mut writer,
                    404,
                    "Not Found",
                    allowed_origin,
                    &json!({"error": format!("unknown SSE sessionId {sid:?}")}),
                );
            };
            let resp = {
                let mut srv = state.server.lock().unwrap_or_else(|e| e.into_inner());
                srv.handle_raw(&body)
            };
            if let Some(v) = resp {
                let encoded = serde_json::to_string(&v).map_err(io::Error::other)?;
                let _ = tx.send(encoded);
            }
            write_empty_response(&mut writer, 202, "Accepted", allowed_origin)
        }
        _ => write_json_response(
            &mut writer,
            404,
            "Not Found",
            allowed_origin,
            &json!({"error": format!("unsupported route {method} {path}")}),
        ),
    }
}

fn handle_sse<B: TsdbBackend + Send + 'static>(
    mut writer: TcpStream,
    state: Arc<HttpState<B>>,
    allowed_origin: Option<&str>,
) -> io::Result<()> {
    writer.set_read_timeout(None)?;
    let sid = generate_session_id(&state.session_nonce);
    let (tx, rx) = mpsc::sync_channel::<String>(64);

    {
        let mut sessions = state.sse_sessions.lock().unwrap_or_else(|e| e.into_inner());
        sessions.insert(sid.clone(), tx);
    }

    let mut headers = String::from(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/event-stream\r\n\
         Cache-Control: no-cache\r\n\
         Connection: keep-alive\r\n",
    );
    if let Some(orig) = allowed_origin {
        headers.push_str(&format!("Access-Control-Allow-Origin: {orig}\r\nVary: Origin\r\n"));
    }
    headers.push_str("\r\n");

    let init_res = writer
        .write_all(headers.as_bytes())
        .and_then(|_| write!(writer, "event: endpoint\ndata: /message?sessionId={sid}\n\n"))
        .and_then(|_| writer.flush());

    if init_res.is_ok() {
        loop {
            match rx.recv_timeout(Duration::from_secs(15)) {
                Ok(msg) => {
                    if write!(writer, "event: message\ndata: {msg}\n\n").and_then(|_| writer.flush()).is_err() {
                        break;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if writer.write_all(b": keepalive\n\n").and_then(|_| writer.flush()).is_err() {
                        break;
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    let mut sessions = state.sse_sessions.lock().unwrap_or_else(|e| e.into_inner());
    sessions.remove(&sid);
    Ok(())
}

fn generate_session_id(counter: &AtomicU64) -> String {
    let mut bytes = [0u8; 16];
    let filled = std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut bytes)).is_ok();
    if !filled {
        use std::hash::{BuildHasher, Hasher};
        let n = counter.fetch_add(1, Ordering::Relaxed);
        let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let mut h1 = std::collections::hash_map::RandomState::new().build_hasher();
        h1.write_u128(t);
        h1.write_u64(n);
        let mut h2 = std::collections::hash_map::RandomState::new().build_hasher();
        h2.write_u32(std::process::id());
        h2.write_u64(n.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        bytes[..8].copy_from_slice(&h1.finish().to_le_bytes());
        bytes[8..].copy_from_slice(&h2.finish().to_le_bytes());
    }
    let mut hex = String::with_capacity(32);
    for b in bytes {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn is_json_content_type(ct: Option<&str>) -> bool {
    let Some(ct) = ct else {
        return false;
    };
    let media = ct.split(';').next().unwrap_or("").trim();
    media.eq_ignore_ascii_case("application/json")
}

fn is_loopback_origin(origin: &str) -> bool {
    let rest = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://"));
    let Some(authority) = rest else {
        return false;
    };
    if authority.contains('/') || authority.contains('@') || authority.contains('?') {
        return false;
    }
    is_loopback_host(authority)
}

fn is_loopback_host(authority: &str) -> bool {
    let host_part = if let Some(rest) = authority.strip_prefix('[') {
        let Some((inside, after)) = rest.split_once(']') else {
            return false;
        };
        if !after.is_empty()
            && !after.strip_prefix(':').is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        {
            return false;
        }
        inside
    } else if let Some((h, port)) = authority.rsplit_once(':') {
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        h
    } else {
        authority
    };
    host_part.eq_ignore_ascii_case("localhost") || host_part == "127.0.0.1" || host_part == "::1"
}

/// Drains a small unread request body before sending an early error so Linux doesn't RST the TCP socket.
fn drain_unread<R: Read>(reader: &mut R, content_length: usize) {
    let to_drain = content_length.min(64 * 1024) as u64;
    if to_drain > 0 {
        let _ = io::copy(&mut reader.take(to_drain), &mut io::sink());
    }
}

fn read_bounded_line<R: BufRead>(reader: &mut R, out: &mut String, max_bytes: usize) -> io::Result<usize> {
    out.clear();
    let n = reader.by_ref().take((max_bytes + 1) as u64).read_line(out)?;
    if n > max_bytes {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "HTTP header line exceeds limit"));
    }
    Ok(n)
}

fn read_http_body<R: BufRead>(reader: &mut R, len: usize, chunked: bool) -> io::Result<String> {
    if !chunked {
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf)?;
        return String::from_utf8(buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }
    let mut out = Vec::new();
    let mut size_line = String::new();
    loop {
        read_bounded_line(reader, &mut size_line, 128)?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunked length"))?;
        if chunk_len == 0 {
            loop {
                let n = read_bounded_line(reader, &mut size_line, MAX_HTTP_HEADER_LINE_BYTES)?;
                if n == 0 || size_line == "\r\n" || size_line == "\n" {
                    break;
                }
            }
            break;
        }
        if out.len().saturating_add(chunk_len) > MAX_HTTP_BODY_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "chunked HTTP body exceeds 16 MiB limit"));
        }
        let start = out.len();
        out.resize(start + chunk_len, 0);
        reader.read_exact(&mut out[start..])?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf)?;
        if crlf != *b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "malformed chunked encoding: missing CRLF terminator",
            ));
        }
    }
    String::from_utf8(out).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn write_json_response(
    writer: &mut TcpStream,
    status: u16,
    reason: &str,
    allowed_origin: Option<&str>,
    body: &serde_json::Value,
) -> io::Result<()> {
    let bytes = serde_json::to_vec(body).map_err(io::Error::other)?;
    write!(
        writer,
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n",
        bytes.len()
    )?;
    if let Some(orig) = allowed_origin {
        write!(
            writer,
            "Access-Control-Allow-Origin: {orig}\r\n\
             Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
             Access-Control-Allow-Headers: Content-Type\r\n\
             Vary: Origin\r\n"
        )?;
    }
    writer.write_all(b"Connection: close\r\n\r\n")?;
    writer.write_all(&bytes)?;
    writer.flush()
}

fn write_empty_response(
    writer: &mut TcpStream,
    status: u16,
    reason: &str,
    allowed_origin: Option<&str>,
) -> io::Result<()> {
    write!(
        writer,
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Length: 0\r\n"
    )?;
    if let Some(orig) = allowed_origin {
        write!(
            writer,
            "Access-Control-Allow-Origin: {orig}\r\n\
             Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
             Access-Control-Allow-Headers: Content-Type\r\n\
             Vary: Origin\r\n"
        )?;
    }
    writer.write_all(b"Connection: close\r\n\r\n")?;
    writer.flush()
}

fn parse_query_param(query: &str, name: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == name
            && !v.is_empty()
        {
            return Some(v.to_string());
        }
    }
    None
}
