// SPDX-License-Identifier: AGPL-3.0-only
//! End-to-end integration test driving the real `tsdb-mcp` binary over stdio against a local
//! `build/tsdbd` server. Skips cleanly with a diagnostic line if `build/tsdbd` has not been built.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

fn find_tsdbd_bin() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("TSDBD_BIN") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Some(pb);
        }
    }
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let candidate = manifest_dir.join("../build/tsdbd");
    candidate.is_file().then_some(candidate)
}

struct TsdbdGuard {
    child: Child,
    dir: PathBuf,
    addr: String,
}

impl TsdbdGuard {
    fn start(bin: &Path) -> Self {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let scratch_base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/tmp");
        let dir = scratch_base.join(format!("tsdb-mcp-integ-{}-{nonce}", std::process::id()));
        let db_dir = dir.join("db");
        fs::create_dir_all(&db_dir).expect("create temp tsdb dir");
        let port_file = dir.join("tsdbd.port");
        let stderr_path = dir.join("tsdbd.stderr");
        let stderr_file = File::create(&stderr_path).expect("create tsdbd stderr log");

        let mut cmd = Command::new(bin);
        cmd.args([
            "--no-config",
            "--dir",
            db_dir.to_str().unwrap(),
            "--listen",
            "127.0.0.1",
            "--port",
            "0",
            "--port-file",
            port_file.to_str().unwrap(),
            "--no-auth",
            "--io",
            "epoll",
            "--no-fsync",
        ]);
        #[cfg(target_os = "linux")]
        cmd.arg(format!("--exit-with-parent={}", std::process::id()));

        let child = cmd.stdout(Stdio::null()).stderr(Stdio::from(stderr_file)).spawn().expect("spawn tsdbd");

        let mut guard = Self { child, dir, addr: String::new() };
        guard.wait_ready(&port_file, &stderr_path);
        guard
    }

    fn wait_ready(&mut self, port_file: &Path, stderr_path: &Path) {
        let child_pid = self.child.id();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(Some(st)) = self.child.try_wait() {
                let err = fs::read_to_string(stderr_path).unwrap_or_default();
                panic!("tsdbd exited early with status {st}: {err}");
            }
            if let Ok(text) = fs::read_to_string(port_file) {
                let mut parts = text.split_whitespace();
                if let (Some(port_s), Some(pid_s)) = (parts.next(), parts.next())
                    && let (Ok(port), Ok(pid)) = (port_s.parse::<u16>(), pid_s.parse::<u32>())
                    && port > 0
                    && pid == child_pid
                    && child_owns_port(child_pid, port)
                {
                    let addr = format!("127.0.0.1:{port}");
                    if TcpStream::connect(&addr).is_ok() && matches!(self.child.try_wait(), Ok(None)) {
                        self.addr = addr;
                        return;
                    }
                }
            }
            thread::sleep(Duration::from_millis(25));
        }
        let err = fs::read_to_string(stderr_path).unwrap_or_default();
        panic!("timed out waiting for tsdbd port file {} (stderr: {err})", port_file.display());
    }
}

/// Verifies on Linux that `pid` owns the TCP LISTEN socket bound to `port` (matching `th_owns_port`).
#[cfg(target_os = "linux")]
fn child_owns_port(pid: u32, port: u16) -> bool {
    let want_port = format!(":{port:04X}");
    let mut listen_inodes = Vec::new();
    for path in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };
        for line in content.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            // col 1 = local_address (HEXIP:HEXPORT), col 3 = state ("0A" = TCP_LISTEN), col 9 = inode
            if cols.len() > 9 && cols[3] == "0A" && cols[1].ends_with(&want_port) {
                listen_inodes.push(format!("socket:[{}]", cols[9]));
            }
        }
    }
    if listen_inodes.is_empty() {
        return false;
    }
    let Ok(entries) = fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    for entry in entries.flatten() {
        if let Ok(target) = fs::read_link(entry.path())
            && let Some(s) = target.to_str()
            && listen_inodes.iter().any(|want| want == s)
        {
            return true;
        }
    }
    false
}

#[cfg(not(target_os = "linux"))]
fn child_owns_port(_pid: u32, _port: u16) -> bool {
    true
}

impl Drop for TsdbdGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct McpProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl McpProcess {
    fn spawn(addr: &str, allow_write: bool) -> Self {
        let bin = env!("CARGO_BIN_EXE_tsdb-mcp");
        let mut cmd = Command::new(bin);
        cmd.args(["--addr", addr]);
        if allow_write {
            cmd.arg("--allow-write");
        }
        let mut child =
            cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn().expect("spawn tsdb-mcp");

        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self { child, stdin, stdout, next_id: 1 }
    }

    fn request(&mut self, method: &str, params: Option<Value>) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let mut msg = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
        });
        if let Some(p) = params {
            msg["params"] = p;
        }
        writeln!(self.stdin, "{msg}").expect("write request");
        self.stdin.flush().expect("flush request");

        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).expect("read response");
        assert!(n > 0, "tsdb-mcp closed stdout unexpectedly");
        let resp: Value = serde_json::from_str(&line).expect("parse response JSON");
        assert_eq!(resp["id"], id, "mismatched response id: {resp}");
        resp
    }

    fn notify(&mut self, method: &str) {
        let msg = json!({
            "jsonrpc": "2.0",
            "method": method,
        });
        writeln!(self.stdin, "{msg}").expect("write notification");
        self.stdin.flush().expect("flush notification");
    }

    fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        let resp = self.request(
            "tools/call",
            Some(json!({
                "name": name,
                "arguments": arguments,
            })),
        );
        assert!(resp.get("error").is_none(), "JSON-RPC error on {name}: {resp}");
        resp["result"].clone()
    }
}

impl Drop for McpProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn stdio_mcp_against_real_tsdbd() {
    let Some(tsdbd_bin) = find_tsdbd_bin() else {
        eprintln!("SKIPPED: build/tsdbd not found (run 'make build/tsdbd' to run live tsdb-mcp integration test)");
        return;
    };

    let db = TsdbdGuard::start(&tsdbd_bin);
    // Use recent 1-minute-aligned timestamps so rows remain well within the 7d retention test.
    let base_ms = ((tsdb_mcp::time::now_ms() / 60_000) - 10) * 60_000;
    let t0 = tsdb_mcp::time::format_iso8601(base_ms);
    let t0_30 = tsdb_mcp::time::format_iso8601(base_ms + 30_000);
    let t1 = tsdb_mcp::time::format_iso8601(base_ms + 60_000);
    let t2 = tsdb_mcp::time::format_iso8601(base_ms + 120_000);
    let t3 = tsdb_mcp::time::format_iso8601(base_ms + 180_000);

    // Phase 1: write-enabled MCP session
    {
        let mut mcp = McpProcess::spawn(&db.addr, true);

        let init = mcp.request(
            "initialize",
            Some(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "tsdb-mcp-integ", "version": "0.1" }
            })),
        );
        assert_eq!(init["result"]["serverInfo"]["name"], "tsdb-mcp");
        mcp.notify("notifications/initialized");

        let tools = mcp.request("tools/list", None);
        assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 11);

        // Create float64, state, and bool series
        let r = mcp.call_tool("create_series", json!({"name": "cpu.host1", "type": "float64"}));
        assert_eq!(r["isError"], false, "create cpu.host1 failed: {r}");

        let r = mcp.call_tool("create_series", json!({"name": "valve.state", "type": "state"}));
        assert_eq!(r["isError"], false, "create valve.state failed: {r}");

        let r = mcp.call_tool("create_series", json!({"name": "flag.ok", "type": "bool"}));
        assert_eq!(r["isError"], false, "create flag.ok failed: {r}");

        // Batch insert with ISO-8601, epoch-ms, and null
        let r = mcp.call_tool(
            "insert_points",
            json!({
                "series": "cpu.host1",
                "points": [
                    {"ts": t0, "value": 10.0},
                    {"ts": t0_30, "value": 20.0},
                    {"ts": base_ms + 60_000, "value": 30.0},
                    {"ts": t2, "value": null}
                ]
            }),
        );
        assert_eq!(r["isError"], false, "insert cpu.host1 failed: {r}");
        assert_eq!(r["structuredContent"]["inserted"], 4);

        let r = mcp.call_tool(
            "insert_points",
            json!({
                "series": "valve.state",
                "points": [
                    {"ts": t0, "value": "CLOSED"},
                    {"ts": t1, "value": "OPEN"}
                ]
            }),
        );
        assert_eq!(r["isError"], false, "insert valve.state failed: {r}");

        // list_series
        let ls = mcp.call_tool("list_series", json!({"prefix": "cpu."}));
        assert_eq!(ls["isError"], false, "list_series failed: {ls}");
        assert_eq!(ls["structuredContent"]["count"], 1);
        assert_eq!(ls["structuredContent"]["series"][0]["name"], "cpu.host1");

        // query_range
        let qr = mcp.call_tool(
            "query_range",
            json!({
                "series": "cpu.host1",
                "start": t0,
                "end": t3,
                "order": "asc"
            }),
        );
        assert_eq!(qr["isError"], false, "query_range failed: {qr}");
        assert_eq!(qr["structuredContent"]["count"], 4);
        assert_eq!(qr["structuredContent"]["points"][0]["value"], 10.0);
        assert_eq!(qr["structuredContent"]["points"][3]["value"], Value::Null);

        // query_aggregate (bucketed 1m + twa)
        let agg = mcp.call_tool(
            "query_aggregate",
            json!({
                "series": "cpu.host1",
                "start": t0,
                "end": t2,
                "interval": "1m",
                "function": "all"
            }),
        );
        assert_eq!(agg["isError"], false, "query_aggregate failed: {agg}");
        let buckets = agg["structuredContent"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 2);
        assert_eq!(buckets[0]["count"], 2);
        assert_eq!(buckets[0]["avg"], 15.0);
        assert_eq!(buckets[1]["count"], 1);
        assert_eq!(buckets[1]["max"], 30.0);

        let twa = mcp.call_tool(
            "query_aggregate",
            json!({
                "series": "cpu.host1",
                "start": t0,
                "end": t1,
                "function": "twa",
                "twa_method": "step"
            }),
        );
        assert_eq!(twa["isError"], false, "query_aggregate twa failed: {twa}");
        assert_eq!(twa["structuredContent"]["buckets"][0]["twa"], 15.0);

        // query_latest (batch)
        let lat = mcp.call_tool("query_latest", json!({"series": ["cpu.host1", "valve.state", "does.not.exist"]}));
        assert_eq!(lat["isError"], false, "query_latest failed: {lat}");
        let results = lat["structuredContent"]["results"].as_array().unwrap();
        assert_eq!(results[0]["value"], 30.0);
        assert_eq!(results[1]["value"]["state"], "OPEN");
        assert_eq!(results[2]["kind"], "none");

        // set_retention + series_info
        let ret = mcp.call_tool("set_retention", json!({"series": "cpu.host1", "retention": "7d"}));
        assert_eq!(ret["isError"], false, "set_retention failed: {ret}");

        let info = mcp.call_tool("series_info", json!({"series": "cpu.host1"}));
        assert_eq!(info["isError"], false, "series_info failed: {info}");
        assert_eq!(info["structuredContent"]["retention_ms"], 7 * 86_400_000i64);
        assert_eq!(info["structuredContent"]["type"], "float64");

        // server_info & volume_stats
        let si = mcp.call_tool("server_info", json!({}));
        assert_eq!(si["isError"], false, "server_info failed: {si}");
        assert!(si["structuredContent"]["tsdb"]["protocol_version"].as_u64().unwrap() >= 15);

        let vs = mcp.call_tool("volume_stats", json!({}));
        assert_eq!(vs["isError"], false, "volume_stats failed: {vs}");

        // MCP resource read
        let res = mcp.request("resources/read", Some(json!({"uri": "tsdb://series"})));
        assert!(res.get("error").is_none(), "resources/read failed: {res}");
        let cat: Value = serde_json::from_str(res["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(cat["count"], 3);

        // v0.12.0 live checks: dup-by-default timestamps, unique_ts opt-in, and persistent counters
        #[cfg(tsdb_v012)]
        {
            let r =
                mcp.call_tool("create_series", json!({"name": "dup.series", "type": "float64", "unique_ts": false}));
            assert_eq!(r["isError"], false, "create dup.series failed: {r}");
            let r = mcp.call_tool(
                "insert_points",
                json!({
                    "series": "dup.series",
                    "points": [
                        {"ts": "2026-01-15T12:00:00Z", "value": 1.0},
                        {"ts": "2026-01-15T12:00:00Z", "value": 2.0}
                    ]
                }),
            );
            assert_eq!(r["isError"], false);
            let qr = mcp.call_tool("query_range", json!({"series": "dup.series"}));
            assert_eq!(qr["structuredContent"]["count"], 2);

            let r =
                mcp.call_tool("create_series", json!({"name": "uniq.series", "type": "float64", "unique_ts": true}));
            assert_eq!(r["isError"], false, "create uniq.series failed: {r}");
            let info = mcp.call_tool("series_info", json!({"series": "uniq.series"}));
            assert_eq!(info["structuredContent"]["unique_ts"], true);
            let _ = mcp.call_tool(
                "insert_points",
                json!({
                    "series": "uniq.series",
                    "points": [
                        {"ts": "2026-01-15T12:00:00Z", "value": 1.0},
                        {"ts": "2026-01-15T12:00:00Z", "value": 9.0}
                    ]
                }),
            );
            let qr = mcp.call_tool("query_range", json!({"series": "uniq.series"}));
            assert_eq!(qr["structuredContent"]["count"], 1);
            assert_eq!(qr["structuredContent"]["points"][0]["value"], 9.0);

            let r = mcp.call_tool("create_series", json!({"name": "hits.counter", "type": "counter"}));
            assert_eq!(r["isError"], false, "create hits.counter failed: {r}");
            let inc = mcp.call_tool(
                "increment_counter",
                json!({
                    "series": "hits.counter",
                    "increments": [
                        {"ts": "2026-01-15T12:00:00Z", "delta": 4},
                        {"ts": "2026-01-15T12:00:00Z", "delta": 6}
                    ]
                }),
            );
            assert_eq!(inc["isError"], false, "increment_counter failed: {inc}");
            assert_eq!(inc["structuredContent"]["total_delta"], 10);
            let qr = mcp.call_tool("query_range", json!({"series": "hits.counter"}));
            assert_eq!(qr["structuredContent"]["count"], 1);
            assert_eq!(qr["structuredContent"]["points"][0]["value"], 10);
        }
    }

    // Phase 2: default read-only MCP session against the same live tsdbd
    {
        let mut mcp = McpProcess::spawn(&db.addr, false);
        let _ = mcp.request("initialize", Some(json!({"protocolVersion": "2024-11-05"})));

        let tools = mcp.request("tools/list", None);
        let names: Vec<&str> =
            tools["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert!(!names.contains(&"create_series"));
        assert!(!names.contains(&"insert_points"));

        // Direct write attempt is blocked
        let blocked = mcp.call_tool("create_series", json!({"name": "blocked.series", "type": "float32"}));
        assert_eq!(blocked["isError"], true);
        assert!(blocked["content"][0]["text"].as_str().unwrap().contains("read_only_mode"));

        // Reads still succeed against the live server
        let lat = mcp.call_tool("query_latest", json!({"series": "cpu.host1"}));
        assert_eq!(lat["isError"], false);
        assert_eq!(lat["structuredContent"]["results"][0]["value"], 30.0);
    }
}
