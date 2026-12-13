// SPDX-License-Identifier: AGPL-3.0-only
//! Model Context Protocol (MCP) JSON-RPC 2.0 dispatcher and stdio framing.
//!
//! Speaks standard JSON-RPC 2.0 over stdio using newline-delimited JSON (used by Claude Desktop,
//! Cursor, Antigravity, and MCP Inspector), and also gracefully accepts LSP-style `Content-Length`
//! framed messages if a client sends them.

use std::io::{self, BufRead, Read, Write};

use serde_json::{Value, json};

use crate::backend::TsdbBackend;
use crate::tools::{call_tool, read_resource, resource_definitions, resource_template_definitions, tool_definitions};

/// Default MCP protocol version advertised when the client requests an unsupported version.
pub const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

/// Supported MCP protocol versions.
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-03-26", "2024-11-05"];

/// JSON-RPC 2.0 error codes.
pub const ERR_PARSE: i32 = -32700;
pub const ERR_INVALID_REQUEST: i32 = -32600;
pub const ERR_METHOD_NOT_FOUND: i32 = -32601;
pub const ERR_INVALID_PARAMS: i32 = -32602;
pub const ERR_INTERNAL: i32 = -32603;

/// Maximum accepted inbound JSON-RPC message size over stdio (16 MiB).
const MAX_STDIO_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
/// Maximum line length for `Content-Length` header lines.
const MAX_STDIO_HEADER_LINE_BYTES: usize = 8 * 1024;
/// Maximum header lines in a single `Content-Length` frame.
const MAX_STDIO_HEADER_LINES: usize = 64;

/// Stdio wire framing style detected from inbound messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Framing {
    /// Standard MCP newline-delimited JSON (`{...}\n`).
    Newline,
    /// LSP-style `Content-Length: N\r\n\r\n{...}`.
    ContentLength,
}

/// Stateful MCP JSON-RPC server wrapping a [`TsdbBackend`].
pub struct McpServer<B: TsdbBackend> {
    backend: B,
    read_only: bool,
    initialized: bool,
}

impl<B: TsdbBackend> McpServer<B> {
    /// Creates a new MCP server around `backend`.
    pub fn new(backend: B, read_only: bool) -> Self {
        Self { backend, read_only, initialized: false }
    }

    /// Returns whether this server is enforcing read-only mode.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Borrows the underlying backend (useful for tests).
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Handles a raw JSON string representing a single JSON-RPC 2.0 request, notification, or batch.
    ///
    /// Returns `None` for notifications (which must not receive a response per JSON-RPC 2.0).
    pub fn handle_raw(&mut self, raw: &str) -> Option<Value> {
        let parsed: Value = match serde_json::from_str(raw) {
            Ok(v) => v,
            Err(e) => return Some(jsonrpc_error(Value::Null, ERR_PARSE, format!("parse error: {e}"))),
        };
        self.handle_value(parsed)
    }

    /// Handles a parsed JSON-RPC 2.0 value (object or batch array).
    pub fn handle_value(&mut self, value: Value) -> Option<Value> {
        match value {
            Value::Array(items) => {
                if items.is_empty() {
                    return Some(jsonrpc_error(
                        Value::Null,
                        ERR_INVALID_REQUEST,
                        "empty JSON-RPC batch is invalid".to_string(),
                    ));
                }
                let mut responses = Vec::new();
                for item in items {
                    if let Some(resp) = self.handle_single(item) {
                        responses.push(resp);
                    }
                }
                if responses.is_empty() { None } else { Some(Value::Array(responses)) }
            }
            other => self.handle_single(other),
        }
    }

    fn handle_single(&mut self, value: Value) -> Option<Value> {
        let Some(obj) = value.as_object() else {
            return Some(jsonrpc_error(
                Value::Null,
                ERR_INVALID_REQUEST,
                "JSON-RPC message must be an object".to_string(),
            ));
        };

        let id = obj.get("id").cloned();
        let is_notification = id.is_none();

        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            if is_notification {
                return None;
            }
            return Some(jsonrpc_error(
                id.unwrap_or(Value::Null),
                ERR_INVALID_REQUEST,
                "missing or invalid 'jsonrpc': expected '2.0'".to_string(),
            ));
        }

        let Some(method) = obj.get("method").and_then(Value::as_str) else {
            // If this looks like a JSON-RPC response from the client (e.g. to a server ping), ignore.
            if obj.contains_key("result") || obj.contains_key("error") {
                return None;
            }
            return Some(jsonrpc_error(
                id.unwrap_or(Value::Null),
                ERR_INVALID_REQUEST,
                "missing string field 'method'".to_string(),
            ));
        };

        let params = obj.get("params");

        // Notifications must not produce responses.
        if is_notification {
            if method == "notifications/initialized" {
                self.initialized = true;
            }
            return None;
        }

        let req_id = id.expect("checked above");
        let outcome = self.dispatch_method(method, params);
        Some(match outcome {
            Ok(result) => jsonrpc_ok(req_id, result),
            Err((code, msg)) => jsonrpc_error(req_id, code, msg),
        })
    }

    fn dispatch_method(&mut self, method: &str, params: Option<&Value>) -> Result<Value, (i32, String)> {
        match method {
            "initialize" => {
                self.initialized = true;
                let client_version = params.and_then(|p| p.get("protocolVersion")).and_then(Value::as_str);
                let negotiated = match client_version {
                    Some(v) if SUPPORTED_PROTOCOL_VERSIONS.contains(&v) => v,
                    _ => DEFAULT_PROTOCOL_VERSION,
                };
                let mode_note = if self.read_only {
                    "Server is in read-only mode (mutating tools disabled; start with --allow-write to enable writes)."
                } else {
                    "Server has write tools enabled (--allow-write)."
                };
                Ok(json!({
                    "protocolVersion": negotiated,
                    "capabilities": {
                        "tools": {
                            "listChanged": false
                        },
                        "resources": {
                            "subscribe": false,
                            "listChanged": false
                        }
                    },
                    "serverInfo": {
                        "name": "tsdb-mcp",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": format!(
                        "Model Context Protocol server for tsdb (time series database). \
                         Timestamps accept ISO-8601 strings, relative offsets ('-1h', 'now'), or epoch-ms integers. \
                         {mode_note}"
                    )
                }))
            }
            "ping" => Ok(json!({})),
            "logging/setLevel" => Ok(json!({})),
            "tools/list" => Ok(json!({
                "tools": tool_definitions(self.read_only)
            })),
            "tools/call" => {
                let Some(p) = params.and_then(Value::as_object) else {
                    return Err((ERR_INVALID_PARAMS, "tools/call requires an object 'params'".into()));
                };
                let Some(name) = p.get("name").and_then(Value::as_str) else {
                    return Err((ERR_INVALID_PARAMS, "tools/call requires string field 'name'".into()));
                };
                let arguments = p.get("arguments");
                let out = call_tool(&mut self.backend, self.read_only, name, arguments);
                Ok(out.into_mcp_result())
            }
            "resources/list" => Ok(json!({
                "resources": resource_definitions()
            })),
            "resources/templates/list" => Ok(json!({
                "resourceTemplates": resource_template_definitions()
            })),
            "resources/read" => {
                let Some(p) = params.and_then(Value::as_object) else {
                    return Err((ERR_INVALID_PARAMS, "resources/read requires an object 'params'".into()));
                };
                let Some(uri) = p.get("uri").and_then(Value::as_str) else {
                    return Err((ERR_INVALID_PARAMS, "resources/read requires string field 'uri'".into()));
                };
                read_resource(&mut self.backend, self.read_only, uri)
            }
            "prompts/list" => Ok(json!({ "prompts": [] })),
            other => Err((ERR_METHOD_NOT_FOUND, format!("method not found: {other}"))),
        }
    }

    /// Runs the stdio JSON-RPC event loop until EOF on `reader`.
    pub fn run_stdio<R: BufRead, W: Write>(&mut self, mut reader: R, mut writer: W) -> io::Result<()> {
        while let Some((framing, payload)) = read_framed_message(&mut reader)? {
            if payload.trim().is_empty() {
                continue;
            }
            if let Some(resp) = self.handle_raw(&payload) {
                write_framed_message(&mut writer, framing, &resp)?;
            }
        }
        Ok(())
    }
}

/// Reads one JSON-RPC message from `reader`, supporting both newline-delimited JSON and
/// `Content-Length` headers. Returns `Ok(None)` cleanly on EOF.
pub fn read_framed_message<R: BufRead>(reader: &mut R) -> io::Result<Option<(Framing, String)>> {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.by_ref().take((MAX_STDIO_MESSAGE_BYTES + 1) as u64).read_line(&mut line)?;
        if n == 0 {
            return Ok(None);
        }
        if line.len() > MAX_STDIO_MESSAGE_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "inbound JSON-RPC message exceeds 16 MiB limit"));
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "content-length:") {
            let content_len: usize = rest.trim().parse().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, format!("invalid Content-Length header: {trimmed:?}"))
            })?;
            if content_len > MAX_STDIO_MESSAGE_BYTES {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "Content-Length exceeds 16 MiB limit"));
            }
            // Drain remaining headers until blank line (bounded to avoid OOM on malformed input).
            let mut header_lines = 0usize;
            loop {
                line.clear();
                let hn = reader.by_ref().take((MAX_STDIO_HEADER_LINE_BYTES + 1) as u64).read_line(&mut line)?;
                if hn == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF inside Content-Length headers",
                    ));
                }
                if line.len() > MAX_STDIO_HEADER_LINE_BYTES {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "Content-Length header line exceeds limit"));
                }
                if line.trim().is_empty() {
                    break;
                }
                header_lines += 1;
                if header_lines > MAX_STDIO_HEADER_LINES {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "too many Content-Length headers"));
                }
            }
            let mut body = vec![0u8; content_len];
            reader.read_exact(&mut body)?;
            let text = String::from_utf8(body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            return Ok(Some((Framing::ContentLength, text)));
        }
        return Ok(Some((Framing::Newline, trimmed.to_string())));
    }
}

/// Writes one JSON-RPC response using `framing` and flushes immediately.
pub fn write_framed_message<W: Write>(writer: &mut W, framing: Framing, value: &Value) -> io::Result<()> {
    let encoded = serde_json::to_string(value).map_err(io::Error::other)?;
    match framing {
        Framing::Newline => {
            writer.write_all(encoded.as_bytes())?;
            writer.write_all(b"\n")?;
        }
        Framing::ContentLength => {
            write!(writer, "Content-Length: {}\r\n\r\n", encoded.len())?;
            writer.write_all(encoded.as_bytes())?;
        }
    }
    writer.flush()
}

fn jsonrpc_ok(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn jsonrpc_error(id: Value, code: i32, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message,
        }
    })
}

fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    if head.eq_ignore_ascii_case(prefix) { Some(&s[prefix.len()..]) } else { None }
}
