// SPDX-License-Identifier: AGPL-3.0-only
//! End-to-end PostgreSQL wire-protocol tests for `tsdb-sql` using `tokio-postgres`,
//! `psql` (when installed), and a real local `build/tsdbd` server.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDateTime, Utc};
use tokio::sync::oneshot;
use tokio_postgres::NoTls;
use tsdb_client::{Bitmap, Client, ColumnRef, ConnectOptions, QueryOpts, ValueType};
use tsdb_sql::backend::{MemoryTsdbBackend, SqlSeriesType, TsdbBackend, TsdbConfig, TypedValues};
use tsdb_sql::{BackendSource, SqlServer};

struct RunningSqlServer {
    addr: std::net::SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl RunningSqlServer {
    async fn start(source: BackendSource) -> Self {
        let server = SqlServer::bind("127.0.0.1:0", source).await.expect("bind tsdb-sql");
        let addr = server.local_addr().expect("local_addr");
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            server
                .serve(async move {
                    let _ = rx.await;
                })
                .await
        });
        Self { addr, shutdown_tx: Some(tx), handle }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.handle.await;
    }
}

async fn pg_connect(conn_str: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(conn_str, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

#[tokio::test]
async fn pgwire_memory_backend_queries_pushdown_udf_insert_and_errors() {
    let backend = Arc::new(MemoryTsdbBackend::new());
    let cpu = backend.add_series("cpu.host1", SqlSeriesType::Float32, 0, 86_400_000, false);
    let mem = backend.add_series("mem.host1", SqlSeriesType::Float64, 0, 0, false);
    let req = backend.add_series("http.req", SqlSeriesType::Counter, 0, 0, false);
    let flag = backend.add_series("svc.up", SqlSeriesType::Bool, 0, 0, false);
    let mode = backend.add_series("svc.mode", SqlSeriesType::State, 0, 0, false);
    let dup = backend.add_series("dup.log", SqlSeriesType::Int64, 0, 0, false);

    let running_code = backend.ensure_state(mode.id, "running").await.unwrap();
    let idle_code = backend.ensure_state(mode.id, "idle").await.unwrap();

    // Base timestamp aligned to an exact 5-minute (300_000 ms) boundary: 1_700_000_100_000.
    let base: i64 = 1_700_000_100_000;
    backend
        .insert_rows(
            &cpu,
            &[base, base + 60_000, base + 120_000, base + 360_000],
            &TypedValues::Float32(vec![10.0, 20.0, 30.0, 40.0]),
            None,
        )
        .await
        .unwrap();
    backend
        .insert_rows(
            &mem,
            &[base, base + 60_000],
            &TypedValues::Float64(vec![1.5, 2.5]),
            None,
        )
        .await
        .unwrap();
    // Counter coalescing at same ms: 5 + 7 = 12
    backend
        .insert_rows(
            &req,
            &[base, base, base + 60_000],
            &TypedValues::Counter(vec![5, 7, 3]),
            None,
        )
        .await
        .unwrap();
    backend
        .insert_rows(
            &flag,
            &[base, base + 60_000],
            &TypedValues::Bool(vec![true, false]),
            None,
        )
        .await
        .unwrap();
    backend
        .insert_rows(
            &mode,
            &[base, base + 60_000],
            &TypedValues::State(vec![running_code, idle_code]),
            None,
        )
        .await
        .unwrap();
    // Duplicate-by-default timestamps preserved in insertion order
    backend
        .insert_rows(
            &dup,
            &[base, base],
            &TypedValues::Int64(vec![100, 200]),
            None,
        )
        .await
        .unwrap();

    let server = RunningSqlServer::start(BackendSource::Fixed(Arc::clone(&backend) as Arc<dyn TsdbBackend>)).await;
    let conn_str = format!("host=127.0.0.1 port={} user=tsdb dbname=tsdb", server.addr.port());
    let pg = pg_connect(&conn_str).await.expect("connect via tokio-postgres");

    // 1. Basic introspection: SELECT 1, SHOW, SET, transactions
    let row = pg.query_one("SELECT 1 AS n", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);

    let show_ver = pg.query_one("SHOW server_version", &[]).await.unwrap();
    assert!(show_ver.get::<_, String>(0).contains("tsdb-sql"));

    let show_all = pg.query("SHOW ALL", &[]).await.unwrap();
    assert!(show_all.len() >= 5);

    pg.batch_execute("SET application_name = 'e2e'; BEGIN; SELECT 1; COMMIT;")
        .await
        .unwrap();

    // 2. series metadata table
    let series_rows = pg
        .query("SELECT name, type, volume, retention_ms FROM tsdb.series ORDER BY name", &[])
        .await
        .unwrap();
    assert_eq!(series_rows.len(), 6);
    let types: Vec<(String, String)> = series_rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert!(types.contains(&("cpu.host1".into(), "float32".into())));
    assert!(types.contains(&("http.req".into(), "counter".into())));
    assert!(types.contains(&("svc.mode".into(), "state".into())));

    // 3. Predicate pushdown over extended query protocol (binary encoding!)
    backend.clear_recorded_queries();
    let start_ndt = DateTime::<Utc>::from_timestamp_millis(base + 60_000)
        .unwrap()
        .naive_utc();
    let end_ndt = DateTime::<Utc>::from_timestamp_millis(base + 300_000)
        .unwrap()
        .naive_utc();
    let pts = pg
        .query(
            "SELECT series, ts, value FROM points WHERE series = $1 AND ts >= $2 AND ts < $3 ORDER BY ts",
            &[&"cpu.host1", &start_ndt, &end_ndt],
        )
        .await
        .unwrap();
    assert_eq!(pts.len(), 2);
    assert_eq!(pts[0].get::<_, String>(0), "cpu.host1");
    assert_eq!(pts[0].get::<_, NaiveDateTime>(1), start_ndt);
    assert_eq!(pts[0].get::<_, f64>(2), 20.0);
    assert_eq!(pts[1].get::<_, f64>(2), 30.0);

    let recorded = backend.recorded_queries();
    assert_eq!(recorded.len(), 1, "pushdown must scan only cpu.host1");
    assert_eq!(recorded[0].series_name, "cpu.host1");
    assert_eq!(recorded[0].range.start_ms, base + 60_000);
    assert_eq!(recorded[0].range.end_ms, base + 300_000);

    // 4. Counter coalescing + duplicate-by-default timestamps + state & bool columns
    let req_rows = pg.query("SELECT ts, value FROM \"http.req\" ORDER BY ts", &[]).await.unwrap();
    assert_eq!(req_rows.len(), 2);
    assert_eq!(req_rows[0].get::<_, i64>(1), 12);
    assert_eq!(req_rows[1].get::<_, i64>(1), 3);

    let dup_rows = pg.query("SELECT ts, value FROM \"dup.log\" ORDER BY value", &[]).await.unwrap();
    assert_eq!(dup_rows.len(), 2);
    assert_eq!(dup_rows[0].get::<_, i64>(1), 100);
    assert_eq!(dup_rows[1].get::<_, i64>(1), 200);

    let state_rows = pg
        .query(
            "SELECT state_value FROM points WHERE series = 'svc.mode' ORDER BY ts",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(state_rows[0].get::<_, Option<String>>(0).as_deref(), Some("running"));
    assert_eq!(state_rows[1].get::<_, Option<String>>(0).as_deref(), Some("idle"));

    // 5. time_bucket GROUP BY on dynamic per-series table
    let buckets = pg
        .query(
            "SELECT time_bucket('5 minutes', ts) AS b, AVG(value) AS avg_v, COUNT(*) AS c \
             FROM \"cpu.host1\" GROUP BY 1 ORDER BY 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(buckets.len(), 2);
    assert!((buckets[0].get::<_, f64>(1) - 20.0).abs() < 1e-6);
    assert_eq!(buckets[0].get::<_, i64>(2), 3);
    assert!((buckets[1].get::<_, f64>(1) - 40.0).abs() < 1e-6);
    assert_eq!(buckets[1].get::<_, i64>(2), 1);

    // 6. INSERT INTO points and per-series table
    let n1 = pg
        .execute(
            "INSERT INTO points (series, ts, value) VALUES ('cpu.host1', to_timestamp_millis(1700000520000), 55.5)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(n1, 1);

    let n2 = pg
        .execute(
            "INSERT INTO \"cpu.host1\" (ts, value) VALUES (to_timestamp_millis(1700000580000), 66.5)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(n2, 1);

    let verify = pg
        .query(
            "SELECT value FROM \"cpu.host1\" WHERE ts >= to_timestamp_millis(1700000500000) ORDER BY ts",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(verify.len(), 2);
    assert_eq!(verify[0].get::<_, f32>(0), 55.5);
    assert_eq!(verify[1].get::<_, f32>(0), 66.5);

    // 7. Lossy cast regression test (MUST-FIX 1): `ts::date = DATE '...'` and `CAST(ts AS DATE) <= ...`
    // MUST NOT be pushed down as midnight-only bounds; all timestamps throughout the day must be returned.
    let day_series = backend.add_series("daily.sensor", SqlSeriesType::Float64, 0, 0, false);
    // 2026-01-01 00:00:00, 12:34:56, 23:59:59, and 2026-01-02 00:00:00 UTC
    let jan1_00 = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap().timestamp_millis();
    let jan1_noon = DateTime::parse_from_rfc3339("2026-01-01T12:34:56Z").unwrap().timestamp_millis();
    let jan1_end = DateTime::parse_from_rfc3339("2026-01-01T23:59:59Z").unwrap().timestamp_millis();
    let jan2_00 = DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z").unwrap().timestamp_millis();
    backend
        .insert_rows(
            &day_series,
            &[jan1_00, jan1_noon, jan1_end, jan2_00],
            &TypedValues::Float64(vec![1.0, 2.0, 3.0, 4.0]),
            None,
        )
        .await
        .unwrap();

    let day_eq = pg
        .query(
            "SELECT value FROM \"daily.sensor\" WHERE ts::date = DATE '2026-01-01' ORDER BY ts",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        day_eq.iter().map(|r| r.get::<_, f64>(0)).collect::<Vec<_>>(),
        vec![1.0, 2.0, 3.0],
        "ts::date = DATE '2026-01-01' must return all rows of Jan 1, not just midnight"
    );

    let day_le = pg
        .query(
            "SELECT value FROM points WHERE series = 'daily.sensor' AND CAST(ts AS DATE) <= DATE '2026-01-01' ORDER BY ts",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        day_le.iter().map(|r| r.get::<_, f64>(0)).collect::<Vec<_>>(),
        vec![1.0, 2.0, 3.0],
        "CAST(ts AS DATE) <= DATE '2026-01-01' must include all of Jan 1"
    );

    // 8. Reject silent float truncation into int64 series
    let trunc_err = pg
        .execute(
            "INSERT INTO points (series, ts, value) VALUES ('dup.log', to_timestamp_millis(1700000700000), 42.7)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(trunc_err.as_db_error().is_some(), "non-integer float into int64 must fail");

    // 9. ROLLBACK after durable INSERT inside BEGIN must fail with 0A000 instead of silently claiming success
    pg.simple_query("BEGIN").await.unwrap();
    pg.execute(
        "INSERT INTO \"cpu.host1\" (ts, value) VALUES (to_timestamp_millis(1700000640000), 77.0)",
        &[],
    )
    .await
    .unwrap();
    let rb_err = pg.simple_query("ROLLBACK").await.unwrap_err();
    assert_eq!(rb_err.code().map(|c| c.code()), Some("0A000"));

    // 9b. Failed multi-series INSERT inside BEGIN validates all groups before writing AND still blocks ROLLBACK
    pg.simple_query("BEGIN").await.unwrap();
    let bad_multi = pg
        .execute(
            "INSERT INTO points (series, ts, value, bool_value) VALUES \
             ('never.written', to_timestamp_millis(1700000700000), 1.0, NULL), \
             ('bad.mixed', to_timestamp_millis(1700000700000), 1.0, true)",
            &[],
        )
        .await
        .unwrap_err();
    assert!(bad_multi.as_db_error().is_some());
    assert!(
        backend.lookup_series("never.written").await.unwrap().is_none(),
        "Phase 1 validation must fail before mutating earlier groups"
    );
    let rb_err2 = pg.simple_query("ROLLBACK").await.unwrap_err();
    assert_eq!(rb_err2.code().map(|c| c.code()), Some("0A000"));

    // 9c. Multi-statement simple query preserves strict statement order (SELECT before INSERT)
    let multi_msgs = pg
        .simple_query(
            "SELECT COUNT(*) FROM \"mem.host1\"; \
             INSERT INTO \"mem.host1\" (ts, value) VALUES (to_timestamp_millis(1700000900000), 9.5); \
             SELECT COUNT(*) FROM \"mem.host1\"",
        )
        .await
        .unwrap();
    let counts: Vec<String> = multi_msgs
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
            _ => None,
        })
        .collect();
    assert_eq!(counts, vec!["2", "3"], "first SELECT must run before subsequent INSERT");

    // 10. Clean PostgreSQL error reporting (SQLSTATE)
    let syntax_err = pg.query("SELEC nope", &[]).await.unwrap_err();
    assert_eq!(syntax_err.code().map(|c| c.code()), Some("42601"));

    let missing_err = pg.query("SELECT * FROM \"does.not.exist\"", &[]).await.unwrap_err();
    assert_eq!(missing_err.code().map(|c| c.code()), Some("42P01"));

    let show_err = pg.query("SHOW no_such_guc", &[]).await.unwrap_err();
    assert_eq!(show_err.code().map(|c| c.code()), Some("42704"));

    drop(pg);
    server.stop().await;
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("{prefix}-{}-{nanos}", std::process::id());
        let candidates: Vec<PathBuf> = [
            std::env::var_os("SCRATCH").map(PathBuf::from),
            Some(PathBuf::from("/var/tmp")),
            Some(std::env::temp_dir()),
        ]
        .into_iter()
        .flatten()
        .collect();
        for base in candidates {
            let path = base.join(&name);
            if std::fs::create_dir_all(&path).is_ok() {
                return Self { path };
            }
        }
        panic!("could not create scratch dir '{name}' in SCRATCH, /var/tmp, or temp_dir");
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct RunningTsdbd {
    child: Child,
    addr: String,
    _dir: TempDir,
}

impl RunningTsdbd {
    fn spawn(bin: &Path, dir: TempDir, no_auth: bool) -> Self {
        let port_file = dir.path.join("tsdbd.port");
        let parent_pid = std::process::id();
        let mut cmd = Command::new(bin);
        cmd.arg("--no-config")
            .arg("--dir")
            .arg(&dir.path)
            .arg("--listen")
            .arg("127.0.0.1")
            .arg("--port")
            .arg("0")
            .arg("--port-file")
            .arg(&port_file)
            .arg(format!("--exit-with-parent={parent_pid}"))
            .arg("--io")
            .arg("epoll")
            .arg("--no-fsync");
        if no_auth {
            cmd.arg("--no-auth");
        }
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = cmd.spawn().expect("spawn build/tsdbd");
        let expected_pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(10);
        let port = loop {
            if let Ok(content) = std::fs::read_to_string(&port_file) {
                let mut parts = content.split_whitespace();
                if let (Some(p_str), Some(pid_str)) = (parts.next(), parts.next())
                    && let (Ok(p), Ok(pid)) = (p_str.parse::<u16>(), pid_str.parse::<u32>())
                    && p > 0
                {
                    assert_eq!(
                        pid, expected_pid,
                        "port-file PID {pid} does not match spawned tsdbd PID {expected_pid}"
                    );
                    break p;
                }
            }
            if let Ok(Some(status)) = child.try_wait() {
                panic!("tsdbd exited prematurely with {status}");
            }
            assert!(Instant::now() < deadline, "timed out waiting for tsdbd port-file");
            std::thread::sleep(Duration::from_millis(25));
        };

        Self { child, addr: format!("127.0.0.1:{port}"), _dir: dir }
    }
}

impl Drop for RunningTsdbd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn find_build_binary(name: &str) -> Option<PathBuf> {
    let env_key = match name {
        "tsdbd" => Some("TSDBD_BIN"),
        "tsdb" => Some("TSDB_BIN"),
        _ => None,
    };
    if let Some(key) = env_key
        && let Ok(p) = std::env::var(key)
        && !p.is_empty()
    {
        let pb = PathBuf::from(&p);
        assert!(pb.is_file(), "{key}={} does not point to an existing file", pb.display());
        return Some(pb);
    }
    if name == "tsdb"
        && let Ok(p) = std::env::var("TSDBD_BIN")
        && !p.is_empty()
    {
        let pb = PathBuf::from(&p).with_file_name("tsdb");
        if pb.is_file() {
            return Some(pb);
        }
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let p = manifest.parent()?.join("build").join(name);
    p.is_file().then_some(p)
}

#[tokio::test]
async fn e2e_real_tsdbd_no_auth_tokio_postgres_and_psql() {
    let Some(tsdbd_bin) = find_build_binary("tsdbd") else {
        eprintln!("skipping e2e_real_tsdbd_no_auth: ../build/tsdbd not built");
        return;
    };

    let dir = TempDir::new("tsdb-sql-e2e");
    let tsdbd = RunningTsdbd::spawn(&tsdbd_bin, dir, true);
    let tsdbd_addr = tsdbd.addr.clone();

    // Base timestamp aligned to a recent 5-minute (300_000 ms) boundary so 7-day retention keeps all points.
    let now_ms = Utc::now().timestamp_millis();
    let base: i64 = (now_ms - 3_600_000).div_euclid(300_000) * 300_000;

    // Seed real tsdbd with multiple series types including nulls and state dictionary entries.
    tokio::task::spawn_blocking({
        let addr = tsdbd_addr.clone();
        move || {
            let mut c = Client::connect(&addr).expect("connect tsdb_client");
            let temp = c.series_create("temp.room1", ValueType::Float32, None).unwrap();
            let pressure = c.series_create("pressure.bar", ValueType::Float64, None).unwrap();
            let clicks = c.series_create("clicks.total", ValueType::Int64, None).unwrap();
            let active = c.series_create("pump.active", ValueType::Bool, None).unwrap();
            let mode = c.series_create("pump.mode", ValueType::State, None).unwrap();

            let s_run = c.state(mode, "running").unwrap();
            let s_stop = c.state(mode, "stopped").unwrap();

            c.set_retention(temp, 7 * 86_400_000).unwrap();

            c.insert_series(
                temp,
                &[base, base + 60_000, base + 120_000, base + 360_000],
                &[20.0, 22.0, 24.0, 30.0],
            )
            .unwrap();
            let bm: Bitmap = [true, false, true].into_iter().collect();
            c.insert_series_values(
                pressure,
                &[base, base + 60_000, base + 120_000],
                ColumnRef::from(&[1.25f64, 0.0, 1.75]).with_validity(&bm),
            )
            .unwrap();
            c.insert_series_values(clicks, &[base, base + 60_000], &[10i64, 25])
                .unwrap();
            c.insert_series_values(active, &[base, base + 60_000], &[true, false])
                .unwrap();
            c.insert_series_values(mode, &[base, base + 60_000], &[s_run, s_stop])
                .unwrap();
            c.flush().unwrap();
        }
    })
    .await
    .unwrap();

    let server = RunningSqlServer::start(BackendSource::Dynamic(TsdbConfig::new(&tsdbd_addr))).await;
    let conn_str = format!("host=127.0.0.1 port={} user=tsdb dbname=tsdb", server.addr.port());
    let pg = pg_connect(&conn_str).await.expect("connect to tsdb-sql");

    // 1. series catalog
    let series = pg
        .query("SELECT name, type, volume, retention_ms FROM series ORDER BY name", &[])
        .await
        .unwrap();
    assert_eq!(series.len(), 5);
    assert_eq!(series[4].get::<_, String>(0), "temp.room1");
    assert_eq!(series[4].get::<_, String>(1), "float32");
    assert_eq!(series[4].get::<_, i32>(2), 0);
    assert_eq!(series[4].get::<_, i64>(3), 7 * 86_400_000);

    // 2. unified points table with IN + range filter + null + state resolution
    let rows = pg
        .query(
            "SELECT series, value, int_value, bool_value, state_value \
             FROM points \
             WHERE series IN ('pressure.bar', 'pump.mode', 'clicks.total', 'pump.active') \
             ORDER BY series, ts",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 9);
    // clicks.total: int_value=10, 25
    assert_eq!(rows[0].get::<_, String>(0), "clicks.total");
    assert_eq!(rows[0].get::<_, Option<i64>>(2), Some(10));
    // pressure.bar: 1.25, NULL, 1.75
    assert_eq!(rows[2].get::<_, String>(0), "pressure.bar");
    assert_eq!(rows[2].get::<_, Option<f64>>(1), Some(1.25));
    assert_eq!(rows[3].get::<_, Option<f64>>(1), None);
    assert_eq!(rows[4].get::<_, Option<f64>>(1), Some(1.75));
    // pump.active: true, false
    assert_eq!(rows[5].get::<_, Option<bool>>(3), Some(true));
    assert_eq!(rows[6].get::<_, Option<bool>>(3), Some(false));
    // pump.mode: running, stopped
    assert_eq!(rows[7].get::<_, Option<String>>(4).as_deref(), Some("running"));
    assert_eq!(rows[8].get::<_, Option<String>>(4).as_deref(), Some("stopped"));

    // 3. Dynamic per-series table + time_bucket GROUP BY
    let bucket_sql = format!(
        "SELECT time_bucket('5 minutes', ts) AS bucket, AVG(value) AS avg_v, COUNT(*) AS cnt \
         FROM \"temp.room1\" \
         WHERE ts >= to_timestamp_millis({base}) AND ts <= to_timestamp_millis({}) \
         GROUP BY 1 ORDER BY 1",
        base + 360_000
    );
    let buckets = pg.query(&bucket_sql, &[]).await.unwrap();
    assert_eq!(buckets.len(), 2);
    assert!((buckets[0].get::<_, f64>(1) - 22.0).abs() < 1e-5);
    assert_eq!(buckets[0].get::<_, i64>(2), 3);
    assert!((buckets[1].get::<_, f64>(1) - 30.0).abs() < 1e-5);
    assert_eq!(buckets[1].get::<_, i64>(2), 1);

    // 4. INSERT INTO points (creates new series) & INSERT INTO per-series table -> verify via tsdb_client!
    let ins_new_sql = format!(
        "INSERT INTO points (series, ts, value) VALUES ('sql.inserted', to_timestamp_millis({base}), 99.25)"
    );
    let ins_new = pg.execute(&ins_new_sql, &[]).await.unwrap();
    assert_eq!(ins_new, 1);

    let ins_ts = base + 600_000;
    let ins_existing_sql = format!(
        "INSERT INTO \"temp.room1\" (ts, value) VALUES (to_timestamp_millis({ins_ts}), 25.5)"
    );
    let ins_existing = pg.execute(&ins_existing_sql, &[]).await.unwrap();
    assert_eq!(ins_existing, 1);

    // Verify directly in tsdbd using tsdb_client
    tokio::task::spawn_blocking({
        let addr = tsdbd_addr.clone();
        move || {
            let mut c = Client::connect(&addr).unwrap();
            let sid = c.series_lookup("sql.inserted").unwrap();
            let rows = c.query_rows(sid, .., QueryOpts::asc()).unwrap();
            assert_eq!(rows.ts, vec![base]);
            assert_eq!(rows.values.as_slice::<f64>(), Some(&[99.25][..]));

            let tid = c.series_lookup("temp.room1").unwrap();
            let tpts = c.query_points(tid, ins_ts.., QueryOpts::asc()).unwrap();
            assert_eq!(tpts.ts, vec![ins_ts]);
            assert_eq!(tpts.values, vec![25.5f32]);
        }
    })
    .await
    .unwrap();

    // 5. information_schema.tables
    let info_tables = pg
        .query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'tsdb' ORDER BY table_name",
            &[],
        )
        .await
        .unwrap();
    let tnames: Vec<String> = info_tables.iter().map(|r| r.get(0)).collect();
    assert!(tnames.contains(&"series".to_owned()));
    assert!(tnames.contains(&"points".to_owned()));
    assert!(tnames.contains(&"temp.room1".to_owned()));
    assert!(tnames.contains(&"sql.inserted".to_owned()));

    // 6. Real `psql` client test (if installed) including \dt!
    let port_str = server.addr.port().to_string();
    let psql_res = tokio::task::spawn_blocking(move || {
        Command::new("psql")
            .env("PGCONNECT_TIMEOUT", "5")
            .arg("-h")
            .arg("127.0.0.1")
            .arg("-p")
            .arg(&port_str)
            .arg("-U")
            .arg("tsdb")
            .arg("-d")
            .arg("tsdb")
            .arg("-v")
            .arg("ON_ERROR_STOP=1")
            .arg("-c")
            .arg("SELECT 1 AS ok")
            .arg("-c")
            .arg("SHOW server_version")
            .arg("-c")
            .arg("\\dt")
            .arg("-c")
            .arg("SELECT name, type FROM series ORDER BY name")
            .output()
    })
    .await
    .unwrap();
    if let Ok(output) = psql_res {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "psql failed (status={:?}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status
        );
        assert!(stdout.contains("temp.room1"), "expected temp.room1 in psql output:\n{stdout}");
        assert!(stdout.contains("points"), "expected points in psql \\dt output:\n{stdout}");
        assert!(stdout.contains("tsdb-sql"), "expected tsdb-sql in SHOW server_version:\n{stdout}");
    }

    drop(pg);
    server.stop().await;
}

#[tokio::test]
async fn e2e_real_tsdbd_auth_passthrough() {
    let Some(tsdbd_bin) = find_build_binary("tsdbd") else {
        eprintln!("skipping e2e_real_tsdbd_auth_passthrough: ../build/tsdbd not built");
        return;
    };
    let Some(tsdb_cli) = find_build_binary("tsdb") else {
        eprintln!("skipping e2e_real_tsdbd_auth_passthrough: ../build/tsdb not built");
        return;
    };

    let dir = TempDir::new("tsdb-sql-auth");
    // Create a superuser `alice` before starting tsdbd with auth enabled.
    let status = Command::new(&tsdb_cli)
        .arg(&dir.path)
        .arg("user")
        .arg("add")
        .arg("alice")
        .arg("--superuser")
        .arg("--iterations")
        .arg("4096")
        .env("TSDB_PASSWORD", "s3cret-pass")
        .status()
        .expect("run build/tsdb user add");
    assert!(status.success(), "tsdb user add failed");

    let tsdbd = RunningTsdbd::spawn(&tsdbd_bin, dir, false);
    let tsdbd_addr = tsdbd.addr.clone();

    // Seed one series authenticated as alice.
    tokio::task::spawn_blocking({
        let addr = tsdbd_addr.clone();
        move || {
            let opts = ConnectOptions::new().user("alice").password("s3cret-pass");
            let mut c = Client::connect_opts(&addr, &opts).expect("auth connect");
            let sid = c.series_create("auth.metric", ValueType::Float64, None).unwrap();
            c.insert_series_values(sid, &[1_700_000_000_000], &[42.0f64]).unwrap();
        }
    })
    .await
    .unwrap();

    // Start tsdb-sql WITHOUT --user/--password so PG startup credentials pass through!
    let server = RunningSqlServer::start(BackendSource::Dynamic(TsdbConfig::new(&tsdbd_addr))).await;

    // Wrong password must fail with PostgreSQL SQLSTATE 28P01 (invalid_password).
    let bad_conn = format!(
        "host=127.0.0.1 port={} user=alice password=wrong-pass dbname=tsdb",
        server.addr.port()
    );
    let err = pg_connect(&bad_conn).await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("28P01"));

    // Correct credentials pass through to tsdbd via SCRAM-SHA-256 and succeed!
    let good_conn = format!(
        "host=127.0.0.1 port={} user=alice password=s3cret-pass dbname=tsdb",
        server.addr.port()
    );
    let pg = pg_connect(&good_conn).await.expect("auth passthrough connect");
    let row = pg
        .query_one("SELECT value FROM \"auth.metric\"", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, f64>(0), 42.0);
    drop(pg);
    server.stop().await;

    // Static-credentials mode (without --trust-local) MUST still require matching PG credentials!
    let static_cfg = TsdbConfig::new(&tsdbd_addr)
        .with_credentials(Some("alice".to_owned()), Some("s3cret-pass".to_owned()));
    let static_srv = RunningSqlServer::start(BackendSource::Dynamic(static_cfg)).await;

    let bad_static = format!(
        "host=127.0.0.1 port={} user=alice password=wrong-pass dbname=tsdb",
        static_srv.addr.port()
    );
    assert_eq!(
        pg_connect(&bad_static).await.unwrap_err().code().map(|c| c.code()),
        Some("28P01")
    );
    let good_static = format!(
        "host=127.0.0.1 port={} user=alice password=s3cret-pass dbname=tsdb",
        static_srv.addr.port()
    );
    let pg_static = pg_connect(&good_static).await.expect("static auth connect");
    let row = pg_static
        .query_one("SELECT value FROM \"auth.metric\"", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, f64>(0), 42.0);
    drop(pg_static);
    static_srv.stop().await;

    // --trust-local MUST be rejected on non-loopback listen addresses!
    let non_loopback_cfg = TsdbConfig::new(&tsdbd_addr)
        .with_credentials(Some("alice".to_owned()), Some("s3cret-pass".to_owned()))
        .with_trust_local(true);
    let bind_err = SqlServer::bind("0.0.0.0:0", BackendSource::Dynamic(non_loopback_cfg)).await;
    assert!(bind_err.is_err(), "--trust-local must be rejected on non-loopback");
}

#[tokio::test]
async fn e2e_real_tsdbd_restricted_user_fails_honestly_on_unfiltered_points() {
    let Some(tsdbd_bin) = find_build_binary("tsdbd") else {
        eprintln!("skipping e2e_real_tsdbd_restricted_user: ../build/tsdbd not built");
        return;
    };
    let Some(tsdb_cli) = find_build_binary("tsdb") else {
        eprintln!("skipping e2e_real_tsdbd_restricted_user: ../build/tsdb not built");
        return;
    };

    let dir = TempDir::new("tsdb-sql-restricted");
    assert!(
        Command::new(&tsdb_cli)
            .args([&dir.path.to_string_lossy(), "user", "add", "admin", "--superuser", "--iterations", "4096"])
            .env("TSDB_PASSWORD", "admin-pass")
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(&tsdb_cli)
            .args([&dir.path.to_string_lossy(), "user", "add", "bob", "--iterations", "4096"])
            .env("TSDB_PASSWORD", "bob-pass")
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(&tsdb_cli)
            .args([&dir.path.to_string_lossy(), "user", "grant", "bob", "read", "name:allowed.metric"])
            .status()
            .unwrap()
            .success()
    );

    let tsdbd = RunningTsdbd::spawn(&tsdbd_bin, dir, false);
    let tsdbd_addr = tsdbd.addr.clone();

    tokio::task::spawn_blocking({
        let addr = tsdbd_addr.clone();
        move || {
            let opts = ConnectOptions::new().user("admin").password("admin-pass");
            let mut c = Client::connect_opts(&addr, &opts).unwrap();
            let s_secret = c.series_create("secret.metric", ValueType::Float64, None).unwrap();
            let s_allowed = c.series_create("allowed.metric", ValueType::Float64, None).unwrap();
            c.insert_series_values(s_secret, &[1_700_000_000_000], &[999.0f64]).unwrap();
            c.insert_series_values(s_allowed, &[1_700_000_000_000], &[12.5f64]).unwrap();
        }
    })
    .await
    .unwrap();

    let server = RunningSqlServer::start(BackendSource::Dynamic(TsdbConfig::new(&tsdbd_addr))).await;
    let bob_conn = format!(
        "host=127.0.0.1 port={} user=bob password=bob-pass dbname=tsdb",
        server.addr.port()
    );
    let pg = pg_connect(&bob_conn).await.expect("restricted user bob connects");

    // Explicit series query works for bob
    let row = pg
        .query_one("SELECT value FROM \"allowed.metric\"", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, f64>(0), 12.5);

    let pts = pg
        .query_one("SELECT value FROM points WHERE series = 'allowed.metric'", &[])
        .await
        .unwrap();
    assert_eq!(pts.get::<_, f64>(0), 12.5);

    // Denied series returns 42501
    let denied_err = pg
        .query("SELECT value FROM \"secret.metric\"", &[])
        .await
        .unwrap_err();
    assert_eq!(denied_err.code().map(|c| c.code()), Some("42501"));

    // On v0.11 (no SERIES_LIST), unfiltered `points` and `series` scans MUST fail honestly with 42501.
    // On v0.12 (protocol 16 SERIES_LIST), they return only the series bob holds TSDB_RIGHT_READ on.
    #[cfg(not(tsdb_v012))]
    {
        let unfiltered_err = pg.query("SELECT * FROM points", &[]).await.unwrap_err();
        assert_eq!(unfiltered_err.code().map(|c| c.code()), Some("42501"));

        let series_err = pg.query("SELECT * FROM series", &[]).await.unwrap_err();
        assert_eq!(series_err.code().map(|c| c.code()), Some("42501"));
    }
    #[cfg(tsdb_v012)]
    {
        let all_pts = pg.query("SELECT series, value FROM points", &[]).await.unwrap();
        assert_eq!(all_pts.len(), 1);
        assert_eq!(all_pts[0].get::<_, String>(0), "allowed.metric");
        assert_eq!(all_pts[0].get::<_, f64>(1), 12.5);

        let all_series = pg.query("SELECT name FROM series", &[]).await.unwrap();
        assert_eq!(all_series.len(), 1);
        assert_eq!(all_series[0].get::<_, String>(0), "allowed.metric");
    }

    drop(pg);
    server.stop().await;
}
