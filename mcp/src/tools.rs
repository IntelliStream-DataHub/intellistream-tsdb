// SPDX-License-Identifier: AGPL-3.0-only
//! MCP tool definitions, JSON schemas, argument validation, read-only enforcement, and resource handlers.

use serde_json::{Map, Value, json};

use crate::backend::{
    AggregateBuckets, AggregateQueryParams, BackendError, BucketSpec, CalendarUnit, CreateSeriesRequest, InputPoint,
    RangeQueryParams, SeriesRef, SeriesType, TsdbBackend, f64_to_json,
};
use crate::time::{format_iso8601, now_ms, parse_duration_value, parse_timestamp_value};

const DEFAULT_LIST_LIMIT: usize = 100;
const MAX_LIST_LIMIT: usize = 10_000;
const DEFAULT_RANGE_LIMIT: u64 = 1_000;
const MAX_RANGE_LIMIT: u64 = 100_000;
const DEFAULT_AGG_LIMIT: u64 = 1_000;
const MAX_AGG_LIMIT: u64 = 100_000;
const MAX_INSERT_BATCH: usize = 100_000;
const MAX_LATEST_BATCH: usize = 1_000;

/// Names of mutating tools gated by `--allow-write`.
pub const MUTATING_TOOLS: &[&str] = &["create_series", "insert_points", "increment_counter", "set_retention"];

/// Returns `true` if `tool_name` modifies database state.
pub fn is_mutating_tool(tool_name: &str) -> bool {
    MUTATING_TOOLS.contains(&tool_name)
}

/// Output of executing a single MCP tool.
#[derive(Debug, Clone)]
pub struct ToolOutput {
    /// Structured JSON payload (also serialized as pretty text in `content[0].text`).
    pub data: Value,
    /// When `true`, signals an application-level tool error (`isError: true` in MCP).
    pub is_error: bool,
}

impl ToolOutput {
    fn ok(data: Value) -> Self {
        Self { data, is_error: false }
    }

    fn err(code: &str, message: impl Into<String>) -> Self {
        Self {
            data: json!({
                "error": code,
                "message": message.into(),
            }),
            is_error: true,
        }
    }

    fn from_backend_err(e: BackendError) -> Self {
        let code = match &e {
            BackendError::InvalidInput(_) => "invalid_input",
            BackendError::NotFound(_) => "not_found",
            BackendError::PermissionDenied(_) => "permission_denied",
            BackendError::Unsupported(_) => "unsupported",
            BackendError::Server(_) => "server_error",
        };
        Self::err(code, e.to_string())
    }

    /// Converts to the MCP `tools/call` result object.
    pub fn into_mcp_result(self) -> Value {
        let text = serde_json::to_string_pretty(&self.data).unwrap_or_else(|_| self.data.to_string());
        let mut obj = Map::new();
        obj.insert("content".into(), json!([{ "type": "text", "text": text }]));
        if !self.is_error {
            obj.insert("structuredContent".into(), self.data);
        }
        obj.insert("isError".into(), Value::Bool(self.is_error));
        Value::Object(obj)
    }
}

/// Returns the MCP `tools/list` definitions with JSON Schemas and annotations.
///
/// When `read_only` is `true`, mutating tools are omitted from `tools/list`; `call_tool` also
/// enforces read-only mode directly so a manual `tools/call` cannot bypass the guard.
pub fn tool_definitions(read_only: bool) -> Vec<Value> {
    let mut defs = vec![
        json!({
            "name": "list_series",
            "description": "List time series in tsdb, optionally filtered by prefix or glob pattern (*, ?).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "prefix": {
                        "type": "string",
                        "description": "Only return series whose names start with this prefix (e.g. 'cpu.')."
                    },
                    "pattern": {
                        "type": "string",
                        "description": "Glob pattern with '*' and '?' wildcards (e.g. 'cpu.*.usage')."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_LIST_LIMIT,
                        "default": DEFAULT_LIST_LIMIT,
                        "description": "Maximum number of series to return."
                    }
                },
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "series_info",
            "description": "Inspect metadata, value type, retention policy, volume, and storage statistics for a series.",
            "inputSchema": {
                "type": "object",
                "required": ["series"],
                "properties": {
                    "series": {
                        "oneOf": [
                            { "type": "string" },
                            { "type": "integer", "minimum": 1 }
                        ],
                        "description": "Series name (e.g. 'cpu.host1') or numeric 64-bit series ID."
                    },
                    "resident": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include page-cache resident byte estimate (slightly more work on server)."
                    }
                },
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "query_range",
            "description": "Query raw timestamped points from a series over a half-open [start, end) time range.",
            "inputSchema": {
                "type": "object",
                "required": ["series"],
                "properties": {
                    "series": {
                        "oneOf": [
                            { "type": "string" },
                            { "type": "integer", "minimum": 1 }
                        ],
                        "description": "Series name or numeric series ID."
                    },
                    "start": {
                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                        "description": "Inclusive start time as ISO-8601 (e.g. '2026-01-15T00:00:00Z'), relative ('-1h', 'now-15m'), or epoch-ms."
                    },
                    "end": {
                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                        "description": "Exclusive end time as ISO-8601, relative ('now'), or epoch-ms."
                    },
                    "order": {
                        "type": "string",
                        "enum": ["asc", "desc"],
                        "default": "asc",
                        "description": "Timestamp order: 'asc' (oldest first) or 'desc' (newest first)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_RANGE_LIMIT,
                        "default": DEFAULT_RANGE_LIMIT,
                        "description": "Maximum number of points to return."
                    }
                },
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "query_aggregate",
            "description": "Compute bucketed rollups (avg, min, max, sum, count, or time-weighted average 'twa') over a series.",
            "inputSchema": {
                "type": "object",
                "required": ["series"],
                "properties": {
                    "series": {
                        "oneOf": [
                            { "type": "string" },
                            { "type": "integer", "minimum": 1 }
                        ],
                        "description": "Series name or numeric series ID."
                    },
                    "start": {
                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                        "description": "Inclusive start time (ISO-8601, relative like '-24h', or epoch-ms)."
                    },
                    "end": {
                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                        "description": "Exclusive end time (ISO-8601, relative like 'now', or epoch-ms)."
                    },
                    "interval": {
                        "oneOf": [{ "type": "string" }, { "type": "integer", "minimum": 0 }],
                        "description": "Fixed bucket width as duration string ('30s', '5m', '1h', '1d') or integer ms (0 = single bucket over entire range)."
                    },
                    "calendar_unit": {
                        "type": "string",
                        "enum": ["second", "minute", "hour", "day", "week", "month", "quarter", "year"],
                        "description": "Optional calendar bucket unit (alternative to fixed 'interval')."
                    },
                    "calendar_count": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 1,
                        "description": "Number of calendar units per bucket (used with 'calendar_unit')."
                    },
                    "timezone": {
                        "type": "string",
                        "description": "Optional IANA timezone (e.g. 'Europe/Oslo') or fixed offset ('+02:00') for calendar buckets."
                    },
                    "function": {
                        "type": "string",
                        "enum": ["all", "avg", "min", "max", "sum", "count", "twa"],
                        "default": "all",
                        "description": "Aggregate function to return ('all' returns count/sum/avg/min/max; 'twa' computes time-weighted average)."
                    },
                    "twa_method": {
                        "type": "string",
                        "enum": ["step", "linear"],
                        "default": "step",
                        "description": "Interpolation method when function='twa'."
                    },
                    "max_gap": {
                        "oneOf": [{ "type": "string" }, { "type": "integer", "minimum": 0 }],
                        "description": "Maximum segment gap for function='twa' (duration string or ms; 0 = unlimited)."
                    },
                    "order": {
                        "type": "string",
                        "enum": ["asc", "desc"],
                        "default": "asc",
                        "description": "Bucket order."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_AGG_LIMIT,
                        "default": DEFAULT_AGG_LIMIT,
                        "description": "Maximum number of buckets to return."
                    }
                },
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "query_latest",
            "description": "Fetch the latest value for a single series or a batch of series names.",
            "inputSchema": {
                "type": "object",
                "required": ["series"],
                "properties": {
                    "series": {
                        "oneOf": [
                            { "type": "string" },
                            { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": MAX_LATEST_BATCH }
                        ],
                        "description": "Series name or array of series names."
                    },
                    "before": {
                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                        "description": "Optional exclusive upper timestamp bound (ISO-8601, relative, or epoch-ms)."
                    },
                    "include_nulls": {
                        "type": "boolean",
                        "default": false,
                        "description": "If true, return null when the newest row is null instead of scanning for the newest non-null value."
                    }
                },
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "server_info",
            "description": "Return tsdbd connection overview, protocol version, database statistics, cluster topology, and health status.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "volume_stats",
            "description": "Return volume-level topology, health, roles, and per-volume/per-tenant storage statistics.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
    ];

    if !read_only {
        let create_desc = if cfg!(tsdb_v012) {
            "Create a new time series in tsdb (requires --allow-write). By default duplicate timestamps at the same millisecond are preserved; set unique_ts=true for last-write-wins."
        } else {
            "Create a new time series in tsdb (requires --allow-write). Against pre-v0.12.0 tsdbd servers timestamps are always unique (last-write-wins) and counter series require v0.12.0."
        };
        let unique_ts_desc = if cfg!(tsdb_v012) {
            "If false (v0.12.0 default), multiple values at the exact same ms are preserved; if true, opt into unique timestamps (last-write-wins). Not valid for counter series."
        } else {
            "Optional unique-timestamp flag (effective on v0.12.0+; pre-v0.12.0 servers always use unique timestamps / last-write-wins). Not valid for counter series."
        };
        defs.extend([
            json!({
                "name": "create_series",
                "description": create_desc,
                "inputSchema": {
                    "type": "object",
                    "required": ["name"],
                    "properties": {
                        "name": {
                            "type": "string",
                            "minLength": 1,
                            "description": "Unique name for the series (e.g. 'cpu.host1.usage')."
                        },
                        "type": {
                            "type": "string",
                            "enum": ["float32", "float64", "int64", "bool", "state", "counter"],
                            "default": "float32",
                            "description": "Value type of the series."
                        },
                        "unique_ts": {
                            "type": "boolean",
                            "default": false,
                            "description": unique_ts_desc
                        },
                        "volume_path": {
                            "type": "string",
                            "description": "Optional volume path where the series should be placed."
                        }
                    },
                    "additionalProperties": false
                },
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false
                }
            }),
            json!({
                "name": "insert_points",
                "description": "Batch insert timestamped points into an existing series (requires --allow-write).",
                "inputSchema": {
                    "type": "object",
                    "required": ["series", "points"],
                    "properties": {
                        "series": {
                            "oneOf": [
                                { "type": "string" },
                                { "type": "integer", "minimum": 1 }
                            ],
                            "description": "Series name or numeric series ID."
                        },
                        "points": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": MAX_INSERT_BATCH,
                            "items": {
                                "type": "object",
                                "required": ["ts", "value"],
                                "properties": {
                                    "ts": {
                                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                                        "description": "Timestamp as ISO-8601, relative ('now'), or epoch-ms."
                                    },
                                    "value": {
                                        "description": "Value matching the series type (number, boolean, state string/code, or null)."
                                    }
                                },
                                "additionalProperties": false
                            },
                            "description": "Ordered or unordered batch of {ts, value} points to insert."
                        }
                    },
                    "additionalProperties": false
                },
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": false,
                    "openWorldHint": false
                }
            }),
            json!({
                "name": "increment_counter",
                "description": "Increment a persistent counter series by one or more signed int64 deltas at specified timestamps (requires --allow-write). Same-ms increments coalesce by summing deltas.",
                "inputSchema": {
                    "type": "object",
                    "required": ["series"],
                    "properties": {
                        "series": {
                            "oneOf": [
                                { "type": "string" },
                                { "type": "integer", "minimum": 1 }
                            ],
                            "description": "Counter series name or numeric series ID."
                        },
                        "delta": {
                            "type": "integer",
                            "default": 1,
                            "description": "Single increment delta (used when 'increments' array is omitted)."
                        },
                        "ts": {
                            "oneOf": [{ "type": "string" }, { "type": "integer" }],
                            "description": "Timestamp for single increment (ISO-8601, relative, or epoch-ms; defaults to current UTC ms)."
                        },
                        "increments": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": MAX_INSERT_BATCH,
                            "items": {
                                "type": "object",
                                "properties": {
                                    "ts": {
                                        "oneOf": [{ "type": "string" }, { "type": "integer" }],
                                        "description": "Timestamp (defaults to current UTC ms)."
                                    },
                                    "delta": {
                                        "type": "integer",
                                        "default": 1,
                                        "description": "Signed int64 delta to add."
                                    }
                                },
                                "additionalProperties": false
                            },
                            "description": "Batch of {ts, delta} counter increments."
                        }
                    },
                    "additionalProperties": false
                },
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": false,
                    "openWorldHint": false
                }
            }),
            json!({
                "name": "set_retention",
                "description": "Set or disable per-series retention duration (requires --allow-write).",
                "inputSchema": {
                    "type": "object",
                    "required": ["series", "retention"],
                    "properties": {
                        "series": {
                            "oneOf": [
                                { "type": "string" },
                                { "type": "integer", "minimum": 1 }
                            ],
                            "description": "Series name or numeric series ID."
                        },
                        "retention": {
                            "oneOf": [
                                { "type": "string" },
                                { "type": "integer", "minimum": 0 }
                            ],
                            "description": "Retention window as duration string ('7d', '24h', '30d', 'off') or integer milliseconds (0 disables retention)."
                        }
                    },
                    "additionalProperties": false
                },
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": true,
                    "idempotentHint": true,
                    "openWorldHint": false
                }
            }),
        ]);
    }

    defs
}

/// Dispatches an MCP `tools/call` invocation with schema validation and read-only enforcement.
pub fn call_tool(backend: &mut dyn TsdbBackend, read_only: bool, name: &str, arguments: Option<&Value>) -> ToolOutput {
    call_tool_at(backend, read_only, name, arguments, now_ms())
}

/// Deterministic variant of [`call_tool`] with an explicit reference `reference_now_ms` for tests.
pub fn call_tool_at(
    backend: &mut dyn TsdbBackend,
    read_only: bool,
    name: &str,
    arguments: Option<&Value>,
    reference_now_ms: i64,
) -> ToolOutput {
    if read_only && is_mutating_tool(name) {
        return ToolOutput::err(
            "read_only_mode",
            format!(
                "tool '{name}' is disabled because tsdb-mcp is running in read-only mode; restart with --allow-write to permit mutations"
            ),
        );
    }

    let empty_map = Map::new();
    let args = match arguments {
        None | Some(Value::Null) => &empty_map,
        Some(Value::Object(m)) => m,
        Some(_) => {
            return ToolOutput::err("invalid_params", "tool arguments must be a JSON object");
        }
    };

    match name {
        "list_series" => handle_list_series(backend, args),
        "series_info" => handle_series_info(backend, args),
        "query_range" => handle_query_range(backend, args, reference_now_ms),
        "query_aggregate" => handle_query_aggregate(backend, args, reference_now_ms),
        "query_latest" => handle_query_latest(backend, args, reference_now_ms),
        "create_series" => handle_create_series(backend, args),
        "insert_points" => handle_insert_points(backend, args, reference_now_ms),
        "increment_counter" => handle_increment_counter(backend, args, reference_now_ms),
        "set_retention" => handle_set_retention(backend, args),
        "server_info" => handle_server_info(backend, read_only, false, args),
        "volume_stats" => handle_server_info(backend, read_only, true, args),
        unknown => ToolOutput::err("unknown_tool", format!("unknown tool '{unknown}'")),
    }
}

/// Static MCP resources exposed via `resources/list`.
pub fn resource_definitions() -> Vec<Value> {
    vec![
        json!({
            "uri": "tsdb://series",
            "name": "Series Catalog",
            "description": "Catalog of available time series (id, name, type, volume) in tsdb.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "tsdb://server/info",
            "name": "Server Info",
            "description": "tsdbd protocol version, database statistics, cluster topology, and health status.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": "tsdb://volumes",
            "name": "Volumes Overview",
            "description": "Volume topology, roles, health, and per-volume/tenant storage metrics.",
            "mimeType": "application/json"
        }),
    ]
}

/// Dynamic MCP resource templates exposed via `resources/templates/list`.
pub fn resource_template_definitions() -> Vec<Value> {
    vec![
        json!({
            "uriTemplate": "tsdb://series/{name}",
            "name": "Series Info",
            "description": "Metadata, retention, and storage statistics for a named series.",
            "mimeType": "application/json"
        }),
        json!({
            "uriTemplate": "tsdb://series/{name}/latest",
            "name": "Series Latest Value",
            "description": "Most recent value and timestamp for a named series.",
            "mimeType": "application/json"
        }),
    ]
}

/// Reads an MCP resource URI (`tsdb://...`).
pub fn read_resource(backend: &mut dyn TsdbBackend, read_only: bool, uri: &str) -> Result<Value, (i32, String)> {
    let payload: Value = if uri == "tsdb://series" {
        let res = backend.list_series(None, None, 1_000).map_err(|e| (-32603, e.to_string()))?;
        serde_json::to_value(res).map_err(|e| (-32603, e.to_string()))?
    } else if uri == "tsdb://server/info" {
        let info = backend.server_info(false).map_err(|e| (-32603, e.to_string()))?;
        json!({
            "read_only": read_only,
            "server": info,
        })
    } else if uri == "tsdb://volumes" {
        let info = backend.server_info(true).map_err(|e| (-32603, e.to_string()))?;
        json!({
            "addr": info.addr,
            "volumes": info.topology.as_ref().map(|t| &t.volumes),
            "nodes": info.topology.as_ref().map(|t| &t.nodes),
            "stats": info.stats,
            "tenants": info.tenants,
        })
    } else if let Some(rest) = uri.strip_prefix("tsdb://series/") {
        if let Some(raw_name) = rest.strip_suffix("/latest") {
            let name = percent_decode(raw_name);
            if name.is_empty() {
                return Err((-32602, format!("invalid resource URI {uri:?}: empty series name")));
            }
            let entries = backend.query_latest(&[name], None, false).map_err(|e| (-32603, e.to_string()))?;
            let formatted: Vec<Value> = entries.into_iter().map(format_latest_entry).collect();
            json!({ "results": formatted })
        } else {
            let name = percent_decode(rest);
            if name.is_empty() || name.contains('/') {
                return Err((-32602, format!("unknown resource URI {uri:?}")));
            }
            let details = backend.series_info(&SeriesRef::Name(name), false).map_err(|e| (-32603, e.to_string()))?;
            serde_json::to_value(details).map_err(|e| (-32603, e.to_string()))?
        }
    } else {
        return Err((-32602, format!("unknown resource URI {uri:?}")));
    };

    let text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    Ok(json!({
        "contents": [{
            "uri": uri,
            "mimeType": "application/json",
            "text": text
        }]
    }))
}

fn check_allowed_keys(args: &Map<String, Value>, allowed: &[&str]) -> Result<(), ToolOutput> {
    for k in args.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(ToolOutput::err(
                "invalid_params",
                format!("unexpected parameter {k:?}; allowed parameters: {}", allowed.join(", ")),
            ));
        }
    }
    Ok(())
}

fn parse_series_ref(args: &Map<String, Value>, key: &str) -> Result<SeriesRef, ToolOutput> {
    let v = args
        .get(key)
        .ok_or_else(|| ToolOutput::err("invalid_params", format!("missing required parameter {key:?}")))?;
    match v {
        Value::String(s) => {
            if s.is_empty() {
                Err(ToolOutput::err("invalid_params", format!("{key:?} must not be empty")))
            } else {
                Ok(SeriesRef::Name(s.clone()))
            }
        }
        Value::Number(n) => {
            let id = n
                .as_u64()
                .filter(|&id| id > 0)
                .ok_or_else(|| ToolOutput::err("invalid_params", format!("{key:?} ID must be a positive integer")))?;
            Ok(SeriesRef::Id(id))
        }
        _ => Err(ToolOutput::err(
            "invalid_params",
            format!("{key:?} must be a series name string or positive integer ID"),
        )),
    }
}

fn parse_opt_str<'a>(args: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, ToolOutput> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(ToolOutput::err("invalid_params", format!("{key:?} must be a string"))),
    }
}

fn parse_opt_bool(args: &Map<String, Value>, key: &str, default: bool) -> Result<bool, ToolOutput> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(ToolOutput::err("invalid_params", format!("{key:?} must be a boolean"))),
    }
}

fn parse_opt_u64(args: &Map<String, Value>, key: &str, default: u64, min: u64, max: u64) -> Result<u64, ToolOutput> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Number(n)) => {
            let v =
                n.as_u64().ok_or_else(|| ToolOutput::err("invalid_params", format!("{key:?} must be an integer")))?;
            if v < min || v > max {
                return Err(ToolOutput::err(
                    "invalid_params",
                    format!("{key:?} must be between {min} and {max}, got {v}"),
                ));
            }
            Ok(v)
        }
        Some(_) => Err(ToolOutput::err("invalid_params", format!("{key:?} must be an integer"))),
    }
}

fn parse_opt_order_desc(args: &Map<String, Value>) -> Result<bool, ToolOutput> {
    match parse_opt_str(args, "order")? {
        None | Some("asc") | Some("ASC") => Ok(false),
        Some("desc") | Some("DESC") => Ok(true),
        Some(other) => {
            Err(ToolOutput::err("invalid_params", format!("invalid order {other:?}: expected 'asc' or 'desc'")))
        }
    }
}

fn handle_list_series(backend: &mut dyn TsdbBackend, args: &Map<String, Value>) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["prefix", "pattern", "limit"]) {
        return e;
    }
    let prefix = match parse_opt_str(args, "prefix") {
        Ok(v) => v,
        Err(e) => return e,
    };
    let pattern = match parse_opt_str(args, "pattern") {
        Ok(v) => v,
        Err(e) => return e,
    };
    let limit = match parse_opt_u64(args, "limit", DEFAULT_LIST_LIMIT as u64, 1, MAX_LIST_LIMIT as u64) {
        Ok(v) => v as usize,
        Err(e) => return e,
    };
    match backend.list_series(prefix, pattern, limit) {
        Ok(res) => ToolOutput::ok(serde_json::to_value(res).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_series_info(backend: &mut dyn TsdbBackend, args: &Map<String, Value>) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "resident"]) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let resident = match parse_opt_bool(args, "resident", false) {
        Ok(b) => b,
        Err(e) => return e,
    };
    match backend.series_info(&series, resident) {
        Ok(info) => ToolOutput::ok(serde_json::to_value(info).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_query_range(backend: &mut dyn TsdbBackend, args: &Map<String, Value>, now: i64) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "start", "end", "order", "limit"]) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let start_ms = match args.get("start").filter(|v| !v.is_null()) {
        Some(v) => match parse_timestamp_value(v, now) {
            Ok(ms) => Some(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("start: {m}")),
        },
        None => None,
    };
    let end_ms = match args.get("end").filter(|v| !v.is_null()) {
        Some(v) => match parse_timestamp_value(v, now) {
            Ok(ms) => Some(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("end: {m}")),
        },
        None => None,
    };
    if let (Some(s), Some(e)) = (start_ms, end_ms)
        && s > e
    {
        return ToolOutput::err("invalid_params", format!("start ({s}) must be <= end ({e})"));
    }
    let desc = match parse_opt_order_desc(args) {
        Ok(d) => d,
        Err(e) => return e,
    };
    let limit = match parse_opt_u64(args, "limit", DEFAULT_RANGE_LIMIT, 1, MAX_RANGE_LIMIT) {
        Ok(l) => l,
        Err(e) => return e,
    };

    let params = RangeQueryParams { series, start_ms, end_ms, desc, limit };
    match backend.query_range(&params) {
        Ok(res) => {
            let points: Vec<Value> = res
                .points
                .iter()
                .map(|p| {
                    json!({
                        "ts": p.ts,
                        "ts_iso": format_iso8601(p.ts),
                        "value": p.value.to_json(),
                    })
                })
                .collect();
            ToolOutput::ok(json!({
                "id": res.id,
                "series": res.name,
                "type": res.series_type.as_str(),
                "order": if desc { "desc" } else { "asc" },
                "count": points.len(),
                "points": points,
            }))
        }
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_query_aggregate(backend: &mut dyn TsdbBackend, args: &Map<String, Value>, now: i64) -> ToolOutput {
    if let Err(e) = check_allowed_keys(
        args,
        &[
            "series",
            "start",
            "end",
            "interval",
            "calendar_unit",
            "calendar_count",
            "timezone",
            "function",
            "twa_method",
            "max_gap",
            "order",
            "limit",
        ],
    ) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let start_ms = match args.get("start").filter(|v| !v.is_null()) {
        Some(v) => match parse_timestamp_value(v, now) {
            Ok(ms) => Some(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("start: {m}")),
        },
        None => None,
    };
    let end_ms = match args.get("end").filter(|v| !v.is_null()) {
        Some(v) => match parse_timestamp_value(v, now) {
            Ok(ms) => Some(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("end: {m}")),
        },
        None => None,
    };
    if let (Some(s), Some(e)) = (start_ms, end_ms)
        && s > e
    {
        return ToolOutput::err("invalid_params", format!("start ({s}) must be <= end ({e})"));
    }

    let function = match parse_opt_str(args, "function") {
        Ok(None) => "all",
        Ok(Some(f)) => match f.to_ascii_lowercase().as_str() {
            "all" => "all",
            "avg" => "avg",
            "min" => "min",
            "max" => "max",
            "sum" => "sum",
            "count" => "count",
            "twa" => "twa",
            other => {
                return ToolOutput::err(
                    "invalid_params",
                    format!("invalid function {other:?}: expected all, avg, min, max, sum, count, or twa"),
                );
            }
        },
        Err(e) => return e,
    };
    let twa = function == "twa";

    let twa_linear = match parse_opt_str(args, "twa_method") {
        Ok(None) | Ok(Some("step")) | Ok(Some("STEP")) => false,
        Ok(Some("linear")) | Ok(Some("LINEAR")) => true,
        Ok(Some(other)) => {
            return ToolOutput::err(
                "invalid_params",
                format!("invalid twa_method {other:?}: expected 'step' or 'linear'"),
            );
        }
        Err(e) => return e,
    };

    let max_gap_ms = match args.get("max_gap").filter(|v| !v.is_null()) {
        Some(v) => match parse_duration_value(v, true) {
            Ok(ms) => ms,
            Err(m) => return ToolOutput::err("invalid_params", format!("max_gap: {m}")),
        },
        None => 0,
    };

    let has_interval = args.get("interval").is_some_and(|v| !v.is_null());
    let has_calendar = args.get("calendar_unit").is_some_and(|v| !v.is_null());
    if has_interval && has_calendar {
        return ToolOutput::err("invalid_params", "specify either 'interval' or 'calendar_unit', not both");
    }

    let spec = if has_calendar {
        let unit_str = match parse_opt_str(args, "calendar_unit") {
            Ok(Some(u)) => u,
            Ok(None) => unreachable!(),
            Err(e) => return e,
        };
        let unit = match CalendarUnit::parse(unit_str) {
            Ok(u) => u,
            Err(e) => return ToolOutput::from_backend_err(e),
        };
        let count = match parse_opt_u64(args, "calendar_count", 1, 1, u32::MAX as u64) {
            Ok(c) => c as u32,
            Err(e) => return e,
        };
        let timezone = match parse_opt_str(args, "timezone") {
            Ok(tz) => tz.map(str::to_string),
            Err(e) => return e,
        };
        BucketSpec::Calendar { unit, count, timezone }
    } else if let Some(iv) = args.get("interval").filter(|v| !v.is_null()) {
        match parse_duration_value(iv, true) {
            Ok(0) => BucketSpec::Single,
            Ok(ms) => BucketSpec::FixedMs(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("interval: {m}")),
        }
    } else {
        BucketSpec::Single
    };

    let desc = match parse_opt_order_desc(args) {
        Ok(d) => d,
        Err(e) => return e,
    };
    let limit = match parse_opt_u64(args, "limit", DEFAULT_AGG_LIMIT, 1, MAX_AGG_LIMIT) {
        Ok(l) => l,
        Err(e) => return e,
    };

    let params = AggregateQueryParams { series, start_ms, end_ms, spec, twa, twa_linear, max_gap_ms, desc, limit };

    match backend.query_aggregate(&params) {
        Ok(res) => {
            let is_int = matches!(res.series_type, SeriesType::Int64 | SeriesType::Bool | SeriesType::Counter);
            let buckets_json: Vec<Value> = match res.buckets {
                AggregateBuckets::Standard(bs) => bs
                    .into_iter()
                    .map(|b| {
                        let mut obj = Map::new();
                        obj.insert("start".into(), json!(b.start));
                        obj.insert("start_iso".into(), json!(format_iso8601(b.start)));
                        match function {
                            "avg" => {
                                obj.insert("count".into(), json!(b.count));
                                obj.insert("avg".into(), if b.count == 0 { Value::Null } else { f64_to_json(b.avg) });
                            }
                            "min" => {
                                obj.insert("count".into(), json!(b.count));
                                obj.insert(
                                    "min".into(),
                                    if b.count == 0 {
                                        Value::Null
                                    } else if is_int {
                                        json!(b.imin)
                                    } else {
                                        f64_to_json(b.min)
                                    },
                                );
                            }
                            "max" => {
                                obj.insert("count".into(), json!(b.count));
                                obj.insert(
                                    "max".into(),
                                    if b.count == 0 {
                                        Value::Null
                                    } else if is_int {
                                        json!(b.imax)
                                    } else {
                                        f64_to_json(b.max)
                                    },
                                );
                            }
                            "sum" => {
                                obj.insert("count".into(), json!(b.count));
                                obj.insert("sum".into(), if is_int { json!(b.isum) } else { f64_to_json(b.sum) });
                            }
                            "count" => {
                                obj.insert("count".into(), json!(b.count));
                            }
                            _ => {
                                obj.insert("count".into(), json!(b.count));
                                obj.insert("sum".into(), f64_to_json(b.sum));
                                obj.insert("avg".into(), if b.count == 0 { Value::Null } else { f64_to_json(b.avg) });
                                obj.insert("min".into(), if b.count == 0 { Value::Null } else { f64_to_json(b.min) });
                                obj.insert("max".into(), if b.count == 0 { Value::Null } else { f64_to_json(b.max) });
                                if is_int {
                                    obj.insert("isum".into(), json!(b.isum));
                                    obj.insert("imin".into(), if b.count == 0 { Value::Null } else { json!(b.imin) });
                                    obj.insert("imax".into(), if b.count == 0 { Value::Null } else { json!(b.imax) });
                                }
                            }
                        }
                        Value::Object(obj)
                    })
                    .collect(),
                AggregateBuckets::Twa(bs) => bs
                    .into_iter()
                    .map(|b| {
                        json!({
                            "start": b.start,
                            "start_iso": format_iso8601(b.start),
                            "twa": f64_to_json(b.twa),
                            "area": f64_to_json(b.area),
                            "covered_ms": b.covered_ms,
                            "count": b.count,
                        })
                    })
                    .collect(),
            };
            ToolOutput::ok(json!({
                "id": res.id,
                "series": res.name,
                "type": res.series_type.as_str(),
                "function": function,
                "order": if desc { "desc" } else { "asc" },
                "count": buckets_json.len(),
                "buckets": buckets_json,
            }))
        }
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_query_latest(backend: &mut dyn TsdbBackend, args: &Map<String, Value>, now: i64) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "before", "include_nulls"]) {
        return e;
    }
    let names: Vec<String> = match args.get("series") {
        Some(Value::String(s)) => {
            if s.is_empty() {
                return ToolOutput::err("invalid_params", "series must not be empty");
            }
            vec![s.clone()]
        }
        Some(Value::Array(arr)) => {
            if arr.is_empty() {
                return ToolOutput::err("invalid_params", "series array must not be empty");
            }
            if arr.len() > MAX_LATEST_BATCH {
                return ToolOutput::err(
                    "invalid_params",
                    format!("series array exceeds maximum batch size of {MAX_LATEST_BATCH}"),
                );
            }
            let mut out = Vec::with_capacity(arr.len());
            for (i, item) in arr.iter().enumerate() {
                match item.as_str() {
                    Some(s) if !s.is_empty() => out.push(s.to_string()),
                    _ => {
                        return ToolOutput::err("invalid_params", format!("series[{i}] must be a non-empty string"));
                    }
                }
            }
            out
        }
        None => return ToolOutput::err("invalid_params", "missing required parameter 'series'"),
        _ => {
            return ToolOutput::err("invalid_params", "'series' must be a series name string or array of series names");
        }
    };

    let before_ms = match args.get("before").filter(|v| !v.is_null()) {
        Some(v) => match parse_timestamp_value(v, now) {
            Ok(ms) => Some(ms),
            Err(m) => return ToolOutput::err("invalid_params", format!("before: {m}")),
        },
        None => None,
    };
    let include_nulls = match parse_opt_bool(args, "include_nulls", false) {
        Ok(b) => b,
        Err(e) => return e,
    };

    match backend.query_latest(&names, before_ms, include_nulls) {
        Ok(entries) => {
            let results: Vec<Value> = entries.into_iter().map(format_latest_entry).collect();
            ToolOutput::ok(json!({
                "count": results.len(),
                "results": results,
            }))
        }
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn format_latest_entry(e: crate::backend::LatestEntry) -> Value {
    let mut obj = Map::new();
    obj.insert("series".into(), json!(e.series));
    if let Some(st) = e.status {
        obj.insert("status".into(), json!(st));
    }
    obj.insert("kind".into(), json!(e.kind));
    if let Some(ty) = e.series_type {
        obj.insert("type".into(), json!(ty.as_str()));
    }
    if let Some(ts) = e.ts {
        obj.insert("ts".into(), json!(ts));
        obj.insert("ts_iso".into(), json!(format_iso8601(ts)));
    }
    if e.kind == "value" {
        obj.insert("value".into(), e.value.to_json());
    } else if e.kind == "null" {
        obj.insert("value".into(), Value::Null);
    }
    Value::Object(obj)
}

fn handle_create_series(backend: &mut dyn TsdbBackend, args: &Map<String, Value>) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["name", "type", "unique_ts", "volume_path"]) {
        return e;
    }
    let name = match parse_opt_str(args, "name") {
        Ok(Some(s)) if !s.is_empty() => s.to_string(),
        Ok(_) => return ToolOutput::err("invalid_params", "missing required non-empty parameter 'name'"),
        Err(e) => return e,
    };
    let series_type = match parse_opt_str(args, "type") {
        Ok(None) => SeriesType::Float32,
        Ok(Some(t)) => match SeriesType::parse(t) {
            Ok(st) => st,
            Err(e) => return ToolOutput::from_backend_err(e),
        },
        Err(e) => return e,
    };
    let unique_ts = match parse_opt_bool(args, "unique_ts", false) {
        Ok(b) => b,
        Err(e) => return e,
    };
    if unique_ts && series_type == SeriesType::Counter {
        return ToolOutput::err(
            "invalid_params",
            "unique_ts=true is not valid for 'counter' series (counter timestamps coalesce by summing deltas)",
        );
    }
    let volume_path = match parse_opt_str(args, "volume_path") {
        Ok(v) => v.map(str::to_string),
        Err(e) => return e,
    };

    let req = CreateSeriesRequest { name, series_type, unique_ts, volume_path };
    match backend.create_series(&req) {
        Ok(summary) => ToolOutput::ok(serde_json::to_value(summary).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_insert_points(backend: &mut dyn TsdbBackend, args: &Map<String, Value>, now: i64) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "points"]) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let raw_points = match args.get("points") {
        Some(Value::Array(arr)) => arr,
        None => return ToolOutput::err("invalid_params", "missing required parameter 'points'"),
        _ => return ToolOutput::err("invalid_params", "'points' must be an array of {ts, value} objects"),
    };
    if raw_points.is_empty() {
        return ToolOutput::err("invalid_params", "'points' must not be empty");
    }
    if raw_points.len() > MAX_INSERT_BATCH {
        return ToolOutput::err(
            "invalid_params",
            format!("'points' batch exceeds maximum of {MAX_INSERT_BATCH} points"),
        );
    }

    let mut points = Vec::with_capacity(raw_points.len());
    for (i, item) in raw_points.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            return ToolOutput::err("invalid_params", format!("points[{i}] must be an object with 'ts' and 'value'"));
        };
        if let Err(e) = check_allowed_keys(obj, &["ts", "value"]) {
            return e;
        }
        let ts_val = match obj.get("ts") {
            Some(v) => v,
            None => return ToolOutput::err("invalid_params", format!("points[{i}] is missing required field 'ts'")),
        };
        let ts = match parse_timestamp_value(ts_val, now) {
            Ok(ms) => ms,
            Err(m) => return ToolOutput::err("invalid_params", format!("points[{i}].ts: {m}")),
        };
        let value = match obj.get("value") {
            Some(v) => v.clone(),
            None => return ToolOutput::err("invalid_params", format!("points[{i}] is missing required field 'value'")),
        };
        points.push(InputPoint { ts, value });
    }

    match backend.insert_points(&series, &points) {
        Ok(res) => ToolOutput::ok(serde_json::to_value(res).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_increment_counter(backend: &mut dyn TsdbBackend, args: &Map<String, Value>, now: i64) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "delta", "ts", "increments"]) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };

    let has_batch = args.get("increments").is_some_and(|v| !v.is_null());
    let has_single = args.get("delta").is_some_and(|v| !v.is_null()) || args.get("ts").is_some_and(|v| !v.is_null());
    if has_batch && has_single {
        return ToolOutput::err("invalid_params", "specify either 'increments' array or single 'delta'/'ts', not both");
    }

    let increments: Vec<(i64, i64)> = if let Some(raw_arr) = args.get("increments").filter(|v| !v.is_null()) {
        let Some(arr) = raw_arr.as_array() else {
            return ToolOutput::err("invalid_params", "'increments' must be an array");
        };
        if arr.is_empty() {
            return ToolOutput::err("invalid_params", "'increments' must not be empty");
        }
        if arr.len() > MAX_INSERT_BATCH {
            return ToolOutput::err(
                "invalid_params",
                format!("'increments' exceeds maximum of {MAX_INSERT_BATCH} entries"),
            );
        }
        let mut out = Vec::with_capacity(arr.len());
        for (i, item) in arr.iter().enumerate() {
            let Some(obj) = item.as_object() else {
                return ToolOutput::err("invalid_params", format!("increments[{i}] must be an object"));
            };
            if let Err(e) = check_allowed_keys(obj, &["ts", "delta"]) {
                return e;
            }
            let ts = match obj.get("ts").filter(|v| !v.is_null()) {
                Some(v) => match parse_timestamp_value(v, now) {
                    Ok(ms) => ms,
                    Err(m) => return ToolOutput::err("invalid_params", format!("increments[{i}].ts: {m}")),
                },
                None => now,
            };
            let delta = match obj.get("delta").filter(|v| !v.is_null()) {
                Some(Value::Number(n)) => match n.as_i64() {
                    Some(d) if d != i64::MIN => d,
                    Some(_) => {
                        return ToolOutput::err(
                            "invalid_params",
                            format!("increments[{i}].delta cannot be i64::MIN (reserved null sentinel)"),
                        );
                    }
                    None => {
                        return ToolOutput::err("invalid_params", format!("increments[{i}].delta must be an int64"));
                    }
                },
                None => 1,
                Some(_) => {
                    return ToolOutput::err("invalid_params", format!("increments[{i}].delta must be an integer"));
                }
            };
            out.push((ts, delta));
        }
        out
    } else {
        let ts = match args.get("ts").filter(|v| !v.is_null()) {
            Some(v) => match parse_timestamp_value(v, now) {
                Ok(ms) => ms,
                Err(m) => return ToolOutput::err("invalid_params", format!("ts: {m}")),
            },
            None => now,
        };
        let delta = match args.get("delta").filter(|v| !v.is_null()) {
            Some(Value::Number(n)) => match n.as_i64() {
                Some(d) if d != i64::MIN => d,
                Some(_) => {
                    return ToolOutput::err("invalid_params", "delta cannot be i64::MIN (reserved null sentinel)");
                }
                None => return ToolOutput::err("invalid_params", "delta must be an int64"),
            },
            None => 1,
            Some(_) => return ToolOutput::err("invalid_params", "delta must be an integer"),
        };
        vec![(ts, delta)]
    };

    match backend.increment_counter(&series, &increments) {
        Ok(res) => ToolOutput::ok(serde_json::to_value(res).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_set_retention(backend: &mut dyn TsdbBackend, args: &Map<String, Value>) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &["series", "retention"]) {
        return e;
    }
    let series = match parse_series_ref(args, "series") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let raw = match args.get("retention") {
        Some(v) if !v.is_null() => v,
        _ => return ToolOutput::err("invalid_params", "missing required parameter 'retention'"),
    };
    let retention_ms = match parse_duration_value(raw, true) {
        Ok(ms) => ms,
        Err(m) => return ToolOutput::err("invalid_params", format!("retention: {m}")),
    };

    match backend.set_retention(&series, retention_ms) {
        Ok(res) => ToolOutput::ok(serde_json::to_value(res).unwrap()),
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn handle_server_info(
    backend: &mut dyn TsdbBackend,
    read_only: bool,
    include_volume_tenants: bool,
    args: &Map<String, Value>,
) -> ToolOutput {
    if let Err(e) = check_allowed_keys(args, &[]) {
        return e;
    }
    match backend.server_info(include_volume_tenants) {
        Ok(info) => {
            if include_volume_tenants {
                ToolOutput::ok(json!({
                    "addr": info.addr,
                    "protocol_version": info.protocol_version,
                    "read_only": read_only,
                    "stats": info.stats,
                    "nodes": info.topology.as_ref().map(|t| &t.nodes),
                    "volumes": info.topology.as_ref().map(|t| &t.volumes),
                    "tenants": info.tenants,
                }))
            } else {
                ToolOutput::ok(json!({
                    "server": "tsdb-mcp",
                    "mcp_version": env!("CARGO_PKG_VERSION"),
                    "read_only": read_only,
                    "tsdb": info,
                }))
            }
        }
        Err(e) => ToolOutput::from_backend_err(e),
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
