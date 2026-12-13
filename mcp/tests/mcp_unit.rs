// SPDX-License-Identifier: AGPL-3.0-only
//! Comprehensive unit & protocol tests for `tsdb-mcp` (JSON-RPC 2.0 framing, tool dispatch,
//! schema validation, read-only enforcement, v0.12.0 dup-ts/unique_ts/counter semantics,
//! resources, and HTTP/SSE transport).

use std::io::{BufRead, BufReader, Cursor, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use tsdb_mcp::http::{bind_http, serve_listener};
use tsdb_mcp::mock::MockBackend;
use tsdb_mcp::protocol::{ERR_INVALID_PARAMS, ERR_INVALID_REQUEST, ERR_METHOD_NOT_FOUND, ERR_PARSE, McpServer};
use tsdb_mcp::tools::MUTATING_TOOLS;

fn rpc(srv: &mut McpServer<MockBackend>, req: Value) -> Value {
    srv.handle_value(req).expect("expected JSON-RPC response")
}

fn call_tool(srv: &mut McpServer<MockBackend>, name: &str, args: Value) -> Value {
    let resp = rpc(
        srv,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": args
            }
        }),
    );
    assert!(resp.get("error").is_none(), "unexpected JSON-RPC error: {resp}");
    resp["result"].clone()
}

#[test]
fn lifecycle_initialize_ping_and_errors() {
    let mut srv = McpServer::new(MockBackend::new(), true);

    // Initialize with 2025-03-26
    let init = rpc(
        &mut srv,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-client", "version": "1.0" }
            }
        }),
    );
    assert_eq!(init["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(init["result"]["serverInfo"]["name"], "tsdb-mcp");

    // Notification produces no response
    assert!(
        srv.handle_value(json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .is_none()
    );

    // Ping
    let ping = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": "p1", "method": "ping"}));
    assert_eq!(ping["id"], "p1");
    assert_eq!(ping["result"], json!({}));

    // Parse error
    let parse_err = srv.handle_raw("{not valid json").unwrap();
    assert_eq!(parse_err["error"]["code"], ERR_PARSE);

    // Notification with invalid jsonrpc still produces no response
    assert!(srv.handle_value(json!({"method": "notifications/initialized"})).is_none());

    // Invalid request (missing jsonrpc 2.0, with id)
    let bad_req = rpc(&mut srv, json!({"id": 2, "method": "ping"}));
    assert_eq!(bad_req["error"]["code"], ERR_INVALID_REQUEST);

    // Unknown method
    let unknown = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 3, "method": "no/such"}));
    assert_eq!(unknown["error"]["code"], ERR_METHOD_NOT_FOUND);

    // Empty batch
    let empty_batch = rpc(&mut srv, json!([]));
    assert_eq!(empty_batch["error"]["code"], ERR_INVALID_REQUEST);

    // Batch with request + notification returns 1-element array
    let batch = rpc(
        &mut srv,
        json!([
            {"jsonrpc": "2.0", "id": 10, "method": "ping"},
            {"jsonrpc": "2.0", "method": "notifications/cancelled"}
        ]),
    );
    assert_eq!(batch.as_array().unwrap().len(), 1);
    assert_eq!(batch[0]["id"], 10);
}

#[test]
fn stdio_newline_and_content_length_framing() {
    let mut srv = McpServer::new(MockBackend::new(), true);

    // Newline-delimited JSON
    let input = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n",
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n"
    );
    let mut out = Vec::new();
    srv.run_stdio(Cursor::new(input.as_bytes()), &mut out).unwrap();
    let lines: Vec<String> = String::from_utf8(out).unwrap().lines().map(String::from).collect();
    assert_eq!(lines.len(), 2);
    let r1: Value = serde_json::from_str(&lines[0]).unwrap();
    let r2: Value = serde_json::from_str(&lines[1]).unwrap();
    assert_eq!(r1["id"], 1);
    assert_eq!(r2["id"], 2);
    assert!(r2["result"]["tools"].as_array().unwrap().len() >= 7);

    // Content-Length framing
    let body = "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}";
    let framed = format!("Content-Length: {}\r\nContent-Type: application/json\r\n\r\n{body}", body.len());
    let mut out2 = Vec::new();
    srv.run_stdio(Cursor::new(framed.as_bytes()), &mut out2).unwrap();
    let out_str = String::from_utf8(out2).unwrap();
    assert!(out_str.starts_with("Content-Length: "));
    let (_, json_part) = out_str.split_once("\r\n\r\n").unwrap();
    let r7: Value = serde_json::from_str(json_part).unwrap();
    assert_eq!(r7["id"], 7);
}

#[test]
fn read_only_enforcement_hides_and_blocks_mutating_tools() {
    let mut srv = McpServer::new(MockBackend::new(), true);

    // tools/list must exclude mutating tools
    let list = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}));
    let names: Vec<&str> =
        list["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    for m in MUTATING_TOOLS {
        assert!(!names.contains(m), "read-only tools/list leaked mutating tool {m}");
    }
    assert!(names.contains(&"list_series"));
    assert!(names.contains(&"query_range"));
    assert!(names.contains(&"server_info"));
    assert!(names.contains(&"volume_stats"));

    // Direct tools/call on every mutating tool must fail with read_only_mode
    for m in MUTATING_TOOLS {
        let res = call_tool(&mut srv, m, json!({}));
        assert_eq!(res["isError"], true, "expected isError=true for {m} in read-only mode");
        let text = res["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["error"], "read_only_mode");
    }
}

#[test]
fn schema_validation_rejects_invalid_arguments() {
    let mut srv = McpServer::new(MockBackend::new(), false);

    // Unknown parameter key
    let r = call_tool(&mut srv, "list_series", json!({"bogus": 1}));
    assert_eq!(r["isError"], true);

    // unique_ts=true rejected for counter
    let r = call_tool(&mut srv, "create_series", json!({"name": "req.count", "type": "counter", "unique_ts": true}));
    assert_eq!(r["isError"], true);
    assert!(r["content"][0]["text"].as_str().unwrap().contains("unique_ts"));

    // start > end rejected
    let _ = call_tool(&mut srv, "create_series", json!({"name": "s1", "type": "float64"}));
    let r = call_tool(
        &mut srv,
        "query_range",
        json!({"series": "s1", "start": "2026-01-02T00:00:00Z", "end": "2026-01-01T00:00:00Z"}),
    );
    assert_eq!(r["isError"], true);

    // interval + calendar_unit conflict
    let r = call_tool(&mut srv, "query_aggregate", json!({"series": "s1", "interval": "5m", "calendar_unit": "hour"}));
    assert_eq!(r["isError"], true);

    // increment_counter delta == i64::MIN rejected
    let _ = call_tool(&mut srv, "create_series", json!({"name": "c1", "type": "counter"}));
    let r = call_tool(&mut srv, "increment_counter", json!({"series": "c1", "delta": i64::MIN}));
    assert_eq!(r["isError"], true);

    // increments + delta conflict rejected
    let r = call_tool(&mut srv, "increment_counter", json!({"series": "c1", "delta": 1, "increments": [{"delta": 2}]}));
    assert_eq!(r["isError"], true);

    // Empty points array rejected
    let r = call_tool(&mut srv, "insert_points", json!({"series": "s1", "points": []}));
    assert_eq!(r["isError"], true);

    // tools/call missing name returns JSON-RPC invalid params
    let bad = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {}}));
    assert_eq!(bad["error"]["code"], ERR_INVALID_PARAMS);
}

#[test]
fn full_crud_dup_ts_unique_ts_counter_aggregates_and_resources() {
    let mut srv = McpServer::new(MockBackend::new(), false);

    // Verify all 11 tools are listed with valid schemas
    let list = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}));
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 11);
    for t in tools {
        assert_eq!(t["inputSchema"]["type"], "object");
        assert!(t["description"].as_str().is_some_and(|s| !s.is_empty()));
    }

    // 1. Default duplicate-allowing series (unique_ts defaults to false)
    let r = call_tool(&mut srv, "create_series", json!({"name": "sensor.dup", "type": "float64"}));
    assert_eq!(r["isError"], false);
    assert_eq!(r["structuredContent"]["unique_ts"], false);

    let r = call_tool(
        &mut srv,
        "insert_points",
        json!({
            "series": "sensor.dup",
            "points": [
                {"ts": "2026-01-15T10:00:00Z", "value": 10.0},
                {"ts": "2026-01-15T10:00:00Z", "value": 20.0},
                {"ts": "2026-01-15T10:01:00Z", "value": 30.0},
                {"ts": "2026-01-15T10:02:00Z", "value": null}
            ]
        }),
    );
    assert_eq!(r["isError"], false);
    assert_eq!(r["structuredContent"]["inserted"], 4);

    // Duplicate timestamps preserved in insertion order
    let range = call_tool(&mut srv, "query_range", json!({"series": "sensor.dup"}));
    assert_eq!(range["isError"], false);
    let pts = range["structuredContent"]["points"].as_array().unwrap();
    assert_eq!(pts.len(), 4);
    assert_eq!(pts[0]["value"], 10.0);
    assert_eq!(pts[1]["value"], 20.0);
    assert_eq!(pts[2]["value"], 30.0);
    assert_eq!(pts[3]["value"], Value::Null);

    // 2. Opt-in unique_ts=true series (last-write-wins)
    let r =
        call_tool(&mut srv, "create_series", json!({"name": "sensor.unique", "type": "float64", "unique_ts": true}));
    assert_eq!(r["isError"], false);
    assert_eq!(r["structuredContent"]["unique_ts"], true);

    let _ = call_tool(
        &mut srv,
        "insert_points",
        json!({
            "series": "sensor.unique",
            "points": [
                {"ts": 1_700_000_000_000i64, "value": 1.0},
                {"ts": 1_700_000_000_000i64, "value": 9.5}
            ]
        }),
    );
    let u_range = call_tool(&mut srv, "query_range", json!({"series": "sensor.unique"}));
    let u_pts = u_range["structuredContent"]["points"].as_array().unwrap();
    assert_eq!(u_pts.len(), 1);
    assert_eq!(u_pts[0]["value"], 9.5);

    // 3. Persistent counter with same-ms coalescing
    let r = call_tool(&mut srv, "create_series", json!({"name": "http.requests", "type": "counter"}));
    assert_eq!(r["isError"], false);
    let r = call_tool(
        &mut srv,
        "increment_counter",
        json!({
            "series": "http.requests",
            "increments": [
                {"ts": "2026-01-15T10:00:00Z", "delta": 5},
                {"ts": "2026-01-15T10:00:00Z", "delta": 7},
                {"ts": "2026-01-15T10:01:00Z", "delta": 3}
            ]
        }),
    );
    assert_eq!(r["isError"], false);
    assert_eq!(r["structuredContent"]["applied"], 3);
    assert_eq!(r["structuredContent"]["total_delta"], 15);

    let c_range = call_tool(&mut srv, "query_range", json!({"series": "http.requests"}));
    let c_pts = c_range["structuredContent"]["points"].as_array().unwrap();
    assert_eq!(c_pts.len(), 2);
    assert_eq!(c_pts[0]["value"], 12);
    assert_eq!(c_pts[1]["value"], 3);

    // Counter sum aggregate
    let c_agg = call_tool(&mut srv, "query_aggregate", json!({"series": "http.requests", "function": "sum"}));
    assert_eq!(c_agg["isError"], false);
    assert_eq!(c_agg["structuredContent"]["buckets"][0]["sum"], 15);

    // 4. State series
    let _ = call_tool(&mut srv, "create_series", json!({"name": "pump.state", "type": "state"}));
    let _ = call_tool(
        &mut srv,
        "insert_points",
        json!({
            "series": "pump.state",
            "points": [
                {"ts": "2026-01-15T10:00:00Z", "value": "IDLE"},
                {"ts": "2026-01-15T10:01:00Z", "value": "RUNNING"}
            ]
        }),
    );

    // 5. query_aggregate (all, avg, twa)
    let agg_all =
        call_tool(&mut srv, "query_aggregate", json!({"series": "sensor.dup", "interval": "1m", "function": "all"}));
    assert_eq!(agg_all["isError"], false);
    let buckets = agg_all["structuredContent"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 3);
    assert_eq!(buckets[0]["count"], 2);
    assert_eq!(buckets[0]["avg"], 15.0);
    // All-null bucket has count 0 and null avg/min/max
    assert_eq!(buckets[2]["count"], 0);
    assert_eq!(buckets[2]["avg"], Value::Null);
    assert_eq!(buckets[2]["min"], Value::Null);
    assert_eq!(buckets[2]["max"], Value::Null);

    let agg_twa = call_tool(
        &mut srv,
        "query_aggregate",
        json!({"series": "sensor.dup", "function": "twa", "twa_method": "linear"}),
    );
    assert_eq!(agg_twa["isError"], false);
    assert_eq!(agg_twa["structuredContent"]["function"], "twa");
    assert_eq!(agg_twa["structuredContent"]["buckets"][0]["covered_ms"], 60_000);

    // 6. query_latest (batch + nulls + missing)
    let latest = call_tool(&mut srv, "query_latest", json!({"series": ["sensor.dup", "pump.state", "no.such"]}));
    assert_eq!(latest["isError"], false);
    let lres = latest["structuredContent"]["results"].as_array().unwrap();
    assert_eq!(lres.len(), 3);
    assert_eq!(lres[0]["kind"], "value");
    assert_eq!(lres[0]["value"], 30.0); // skipped null at 10:02
    assert_eq!(lres[1]["value"]["state"], "RUNNING");
    assert_eq!(lres[2]["kind"], "none");
    assert!(lres[2]["status"].is_string());

    let latest_nulls = call_tool(&mut srv, "query_latest", json!({"series": "sensor.dup", "include_nulls": true}));
    assert_eq!(latest_nulls["structuredContent"]["results"][0]["kind"], "null");

    // 7. set_retention + series_info
    let ret = call_tool(&mut srv, "set_retention", json!({"series": "sensor.dup", "retention": "7d"}));
    assert_eq!(ret["isError"], false);
    assert_eq!(ret["structuredContent"]["retention_ms"], 7 * 86_400_000i64);
    assert_eq!(ret["structuredContent"]["retention_human"], "7d");

    let info = call_tool(&mut srv, "series_info", json!({"series": "sensor.dup"}));
    assert_eq!(info["isError"], false);
    assert_eq!(info["structuredContent"]["retention_ms"], 7 * 86_400_000i64);
    assert_eq!(info["structuredContent"]["stats"]["rows"], 4);
    assert_eq!(info["structuredContent"]["stats"]["nulls"], 1);

    // 8. list_series with prefix, pattern, and limit truncation
    let ls_pfx = call_tool(&mut srv, "list_series", json!({"prefix": "sensor."}));
    assert_eq!(ls_pfx["structuredContent"]["count"], 2);
    assert_eq!(ls_pfx["structuredContent"]["truncated"], false);

    let ls_lim = call_tool(&mut srv, "list_series", json!({"limit": 2}));
    assert_eq!(ls_lim["structuredContent"]["count"], 2);
    assert_eq!(ls_lim["structuredContent"]["truncated"], true);

    let ls_pat = call_tool(&mut srv, "list_series", json!({"pattern": "*.state"}));
    assert_eq!(ls_pat["structuredContent"]["count"], 1);
    assert_eq!(ls_pat["structuredContent"]["series"][0]["name"], "pump.state");

    // 9. server_info & volume_stats
    let sinfo = call_tool(&mut srv, "server_info", json!({}));
    assert_eq!(sinfo["isError"], false);
    assert_eq!(sinfo["structuredContent"]["read_only"], false);
    assert_eq!(sinfo["structuredContent"]["tsdb"]["protocol_version"], 16);

    let vstats = call_tool(&mut srv, "volume_stats", json!({}));
    assert_eq!(vstats["isError"], false);
    assert_eq!(vstats["structuredContent"]["volumes"][0]["health_name"], "available");

    // 10. MCP Resources
    let rlist = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 20, "method": "resources/list"}));
    assert!(rlist["result"]["resources"].as_array().unwrap().len() >= 3);

    let rtmpl = rpc(&mut srv, json!({"jsonrpc": "2.0", "id": 21, "method": "resources/templates/list"}));
    assert_eq!(rtmpl["result"]["resourceTemplates"].as_array().unwrap().len(), 2);

    let cat = rpc(
        &mut srv,
        json!({"jsonrpc": "2.0", "id": 22, "method": "resources/read", "params": {"uri": "tsdb://series"}}),
    );
    let cat_json: Value = serde_json::from_str(cat["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(cat_json["count"], 4);

    let one = rpc(
        &mut srv,
        json!({"jsonrpc": "2.0", "id": 23, "method": "resources/read", "params": {"uri": "tsdb://series/sensor.dup"}}),
    );
    let one_json: Value = serde_json::from_str(one["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(one_json["name"], "sensor.dup");

    let one_lat = rpc(
        &mut srv,
        json!({"jsonrpc": "2.0", "id": 24, "method": "resources/read", "params": {"uri": "tsdb://series/sensor.dup/latest"}}),
    );
    let one_lat_json: Value = serde_json::from_str(one_lat["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(one_lat_json["results"][0]["value"], 30.0);

    let bad_uri = rpc(
        &mut srv,
        json!({"jsonrpc": "2.0", "id": 25, "method": "resources/read", "params": {"uri": "tsdb://unknown"}}),
    );
    assert_eq!(bad_uri["error"]["code"], ERR_INVALID_PARAMS);
}

#[test]
fn http_and_sse_transport_end_to_end() {
    let (listener, addr) = bind_http("127.0.0.1:0").unwrap();
    let srv = McpServer::new(MockBackend::new(), false);
    thread::spawn(move || {
        let _ = serve_listener(listener, srv);
    });

    // GET /health (verify no wildcard CORS)
    let (status, headers, body) = http_request_raw(addr, "GET", "/health", &[], None);
    assert_eq!(status, 200);
    assert!(!headers.contains("Access-Control-Allow-Origin: *"));
    let health: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["read_only"], false);

    // Cross-origin request rejected with 403 Forbidden
    let (status, _, _) = http_request_raw(
        addr,
        "POST",
        "/mcp",
        &[("Origin", "https://evil.example"), ("Content-Type", "application/json")],
        Some(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#),
    );
    assert_eq!(status, 403);

    // DNS-rebinding Host header rejected with 403 Forbidden
    let (status, _, _) = http_request_with_host(
        addr,
        "evil.example:8080",
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#),
    );
    assert_eq!(status, 403);

    // Simple text/plain POST rejected with 415 Unsupported Media Type
    let (status, _, _) = http_request_raw(
        addr,
        "POST",
        "/mcp",
        &[("Content-Type", "text/plain")],
        Some(r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#),
    );
    assert_eq!(status, 415);

    // Loopback Origin accepted and echoed (never *)
    let (status, headers, _) = http_request_raw(
        addr,
        "POST",
        "/mcp",
        &[("Origin", "http://127.0.0.1:3000"), ("Content-Type", "application/json")],
        Some(r#"{"jsonrpc":"2.0","id":5,"method":"ping"}"#),
    );
    assert_eq!(status, 200);
    assert!(headers.contains("Access-Control-Allow-Origin: http://127.0.0.1:3000"));

    // POST /mcp initialize
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {"protocolVersion": "2024-11-05"}
    })
    .to_string();
    let (status, body) = http_request(addr, "POST", "/mcp", Some(&init_req));
    assert_eq!(status, 200);
    let resp: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(resp["result"]["serverInfo"]["name"], "tsdb-mcp");

    // POST /mcp notification -> 202 Accepted
    let notif = json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string();
    let (status, _) = http_request(addr, "POST", "/mcp", Some(&notif));
    assert_eq!(status, 202);

    // Chunked POST /mcp
    let ping_req = json!({"jsonrpc": "2.0", "id": 42, "method": "ping"}).to_string();
    let (status, body) = http_chunked_post(addr, "/mcp", &ping_req);
    assert_eq!(status, 200);
    let resp: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(resp["id"], 42);

    // SSE session: GET /sse -> random 32-char hex sessionId -> POST /message?sessionId=... -> SSE message event
    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(sse_stream, "GET /sse HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    sse_stream.flush().unwrap();

    let mut sse_reader = BufReader::new(sse_stream);
    let mut line = String::new();
    // Skip HTTP status + headers
    loop {
        line.clear();
        sse_reader.read_line(&mut line).unwrap();
        if line == "\r\n" || line == "\n" {
            break;
        }
    }
    let mut endpoint_path = String::new();
    for _ in 0..4 {
        line.clear();
        sse_reader.read_line(&mut line).unwrap();
        if let Some(rest) = line.strip_prefix("data: ") {
            endpoint_path = rest.trim().to_string();
            break;
        }
    }
    let sid = endpoint_path.strip_prefix("/message?sessionId=").expect("endpoint path");
    assert_eq!(sid.len(), 32, "expected 128-bit hex session id, got {sid:?}");
    assert!(sid.bytes().all(|b| b.is_ascii_hexdigit()));

    let sse_ping = json!({"jsonrpc": "2.0", "id": 99, "method": "ping"}).to_string();
    let (status, _) = http_request(addr, "POST", &endpoint_path, Some(&sse_ping));
    assert_eq!(status, 202);

    let mut sse_data = String::new();
    for _ in 0..6 {
        line.clear();
        sse_reader.read_line(&mut line).unwrap();
        if let Some(rest) = line.strip_prefix("data: ") {
            sse_data = rest.trim().to_string();
            break;
        }
    }
    let sse_resp: Value = serde_json::from_str(&sse_data).unwrap();
    assert_eq!(sse_resp["id"], 99);
}

fn http_request(addr: std::net::SocketAddr, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let (status, _, resp_body) = http_request_raw(addr, method, path, &[("Content-Type", "application/json")], body);
    (status, resp_body)
}

fn http_request_raw(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, String, String) {
    http_request_with_host(addr, "localhost", method, path, extra_headers, body)
}

fn http_request_with_host(
    addr: std::net::SocketAddr,
    host: &str,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, String, String) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let b = body.unwrap_or("");
    write!(s, "{method} {path} HTTP/1.1\r\nHost: {host}\r\n").unwrap();
    for (k, v) in extra_headers {
        write!(s, "{k}: {v}\r\n").unwrap();
    }
    write!(s, "Content-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len()).unwrap();
    s.flush().unwrap();
    read_http_response(&mut s)
}

fn http_chunked_post(addr: std::net::SocketAddr, path: &str, body: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.flush().unwrap();
    let (status, _, resp_body) = read_http_response(&mut s);
    (status, resp_body)
}

fn read_http_response(s: &mut TcpStream) -> (u16, String, String) {
    let mut raw = String::new();
    s.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status =
        head.lines().next().and_then(|l| l.split_whitespace().nth(1)).and_then(|c| c.parse::<u16>().ok()).unwrap_or(0);
    (status, head.to_string(), body.to_string())
}
