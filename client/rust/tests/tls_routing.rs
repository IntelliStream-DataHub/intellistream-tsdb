// SPDX-License-Identifier: Apache-2.0
//! Integration tests for TLS, mTLS, SNI, SCRAM-SHA-256-PLUS, automatic reconnect,
//! cluster-aware smart routing, and background topology refresh.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tsdb_client::{
    Client, ClusterClient, ClusterOptions, ConnectOptions, LatestOpts, QueryOpts, ReconnectOptions, TlsOptions,
    ValueType, volume_of,
};

fn tsdbd_bin() -> PathBuf {
    if let Ok(p) = std::env::var("TSDBD") {
        return PathBuf::from(p);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../build/tsdbd")
}

fn tsdb_cli_bin() -> PathBuf {
    if let Ok(p) = std::env::var("TSDB_CLI") {
        return PathBuf::from(p);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../build/tsdb")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "tsdb-rust-tls-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).expect("create temp dir");
        TempDir(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Server {
    child: Child,
    port: u16,
}

static PORT_SEQ: AtomicUsize = AtomicUsize::new(0);

impl Server {
    fn start(dir: &Path, port: u16, extra_args: &[&str]) -> Self {
        let pf = dir.join(format!("port-{}-{}", std::process::id(), PORT_SEQ.fetch_add(1, Ordering::Relaxed)));
        let _ = fs::remove_file(&pf);
        let mut cmd = Command::new(tsdbd_bin());
        cmd.arg("--no-config")
            .arg("--dir")
            .arg(dir.join("db"))
            .arg("--listen")
            .arg("127.0.0.1")
            .arg("--port")
            .arg(port.to_string())
            .arg("--port-file")
            .arg(&pf)
            .arg("--no-fsync")
            .arg("--exit-with-parent")
            .args(extra_args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let child = cmd.spawn().expect("spawn tsdbd");
        let child_pid = child.id();
        let deadline = Instant::now() + Duration::from_secs(10);
        let actual_port = loop {
            if let Ok(s) = fs::read_to_string(&pf) {
                let mut parts = s.split_whitespace();
                if let (Some(ptok), Some(pidtok)) = (parts.next(), parts.next())
                    && let (Ok(p), Ok(pid)) = (ptok.parse::<u16>(), pidtok.parse::<u32>())
                    && p > 0
                    && pid == child_pid
                {
                    break p;
                }
            }
            assert!(Instant::now() < deadline, "tsdbd did not write port file");
            thread::sleep(Duration::from_millis(25));
        };
        Server { child, port: actual_port }
    }

    fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn openssl_cmd(args: &[&str]) {
    let out = Command::new("openssl").args(args).output().expect("run openssl");
    assert!(
        out.status.success(),
        "openssl {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

struct Pki {
    ca_crt: PathBuf,
    server_crt: PathBuf,
    server_key: PathBuf,
    sni1_crt: PathBuf,
    sni1_key: PathBuf,
    sniwc_crt: PathBuf,
    sniwc_key: PathBuf,
    client_crt: PathBuf,
    client_key: PathBuf,
    rogue_ca_crt: PathBuf,
}

fn generate_pki(base: &Path) -> Pki {
    let pki = base.join("pki");
    fs::create_dir_all(&pki).unwrap();
    let ca_key = pki.join("ca.key");
    let ca_crt = pki.join("ca.crt");
    openssl_cmd(&[
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", ca_key.to_str().unwrap(), "-out", ca_crt.to_str().unwrap(),
        "-days", "2", "-subj", "/CN=tsdb-rust-ca",
    ]);

    let make = |name: &str, cn: &str, san: &str, eku: &str| -> (PathBuf, PathBuf) {
        let key = pki.join(format!("{name}.key"));
        let csr = pki.join(format!("{name}.csr"));
        let crt = pki.join(format!("{name}.crt"));
        let ext = pki.join(format!("{name}.ext"));
        fs::write(&ext, format!("basicConstraints=CA:FALSE\nsubjectAltName={san}\nextendedKeyUsage={eku}\n")).unwrap();
        openssl_cmd(&[
            "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", key.to_str().unwrap(), "-out", csr.to_str().unwrap(),
            "-subj", &format!("/CN={cn}"),
        ]);
        openssl_cmd(&[
            "x509", "-req", "-in", csr.to_str().unwrap(),
            "-CA", ca_crt.to_str().unwrap(), "-CAkey", ca_key.to_str().unwrap(), "-CAcreateserial",
            "-out", crt.to_str().unwrap(), "-days", "2", "-sha256", "-extfile", ext.to_str().unwrap(),
        ]);
        (crt, key)
    };

    let (server_crt, server_key) = make("server", "localhost", "DNS:localhost,IP:127.0.0.1", "serverAuth");
    let (sni1_crt, sni1_key) = make("sni1", "db1.tsdb.local", "DNS:db1.tsdb.local", "serverAuth");
    let (sniwc_crt, sniwc_key) = make("sniwc", "wc.tsdb.local", "DNS:*.wc.tsdb.local", "serverAuth");
    let (client_crt, client_key) = make("client", "rust-client", "DNS:rust-client", "clientAuth");

    let rogue_key = pki.join("rogue.key");
    let rogue_ca_crt = pki.join("rogue.crt");
    openssl_cmd(&[
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", rogue_key.to_str().unwrap(), "-out", rogue_ca_crt.to_str().unwrap(),
        "-days", "2", "-subj", "/CN=rogue-ca",
    ]);

    Pki { ca_crt, server_crt, server_key, sni1_crt, sni1_key, sniwc_crt, sniwc_key, client_crt, client_key, rogue_ca_crt }
}

fn add_admin_user(db_dir: &Path, pass: &str) {
    fs::create_dir_all(db_dir).unwrap();
    let out = Command::new(tsdb_cli_bin())
        .arg(db_dir)
        .args(["user", "add", "admin", "--superuser"])
        .env("TSDB_PASSWORD", pass)
        .output()
        .expect("run tsdb user add");
    assert!(out.status.success(), "user add failed: {}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn tls_mtls_sni_and_scram_plus() {
    let tmp = TempDir::new("mtls");
    let pki = generate_pki(tmp.path());
    add_admin_user(&tmp.path().join("db"), "rust-s3cret");

    let sni1 = format!("db1.tsdb.local={}:{}", pki.sni1_crt.display(), pki.sni1_key.display());
    let sniwc = format!("*.wc.tsdb.local={}:{}", pki.sniwc_crt.display(), pki.sniwc_key.display());
    let srv = Server::start(
        tmp.path(),
        0,
        &[
            "--tls-cert", pki.server_crt.to_str().unwrap(),
            "--tls-key", pki.server_key.to_str().unwrap(),
            "--tls-ca", pki.ca_crt.to_str().unwrap(),
            "--tls-client-auth", "require",
            "--tls-sni", &sni1,
            "--tls-sni", &sniwc,
        ],
    );

    // 1. Missing client cert rejected under mTLS
    let no_cert_opts = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(TlsOptions::new().ca_file(&pki.ca_crt).sni_host("localhost"));
    assert!(Client::connect_addr(&srv.addr(), &no_cert_opts).is_err());

    // 2. Wrong CA rejected
    let wrong_ca_opts = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(
            TlsOptions::new()
                .ca_file(&pki.rogue_ca_crt)
                .client_cert_file(&pki.client_crt, &pki.client_key)
                .sni_host("localhost"),
        );
    assert!(Client::connect_addr(&srv.addr(), &wrong_ca_opts).is_err());

    // 3. Valid mTLS + default cert + SCRAM-SHA-256-PLUS
    let ok_opts = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(
            TlsOptions::new()
                .ca_file(&pki.ca_crt)
                .client_cert_file(&pki.client_crt, &pki.client_key)
                .sni_host("localhost"),
        );
    let mut c = Client::connect_addr(&srv.addr(), &ok_opts).expect("connect mTLS localhost");
    assert!(c.is_tls());
    let sid = c.series("tls.rust.sensor").unwrap();
    let ts: Vec<i64> = (0..5000).map(|i| 1_700_000_000_000 + i * 1000).collect();
    let vals: Vec<f32> = (0..5000).map(|i| i as f32 * 0.25).collect();
    c.insert_series(sid, &ts, &vals).unwrap();
    let pts = c.query_points(sid, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.ts.len(), 5000);
    assert_eq!(pts.values[4999], 4999.0 * 0.25);

    // 4. SNI exact match (db1.tsdb.local) with SCRAM-SHA-256-PLUS bound to SNI cert
    let sni1_opts = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(
            TlsOptions::new()
                .ca_file(&pki.ca_crt)
                .client_cert_file(&pki.client_crt, &pki.client_key)
                .sni_host("db1.tsdb.local"),
        );
    let mut c1 = Client::connect_addr(&srv.addr(), &sni1_opts).expect("connect mTLS SNI exact");
    assert_eq!(c1.series_lookup("tls.rust.sensor").unwrap(), sid);

    // 5. SNI wildcard match (alpha.wc.tsdb.local -> *.wc.tsdb.local)
    let sniwc_opts = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(
            TlsOptions::new()
                .ca_file(&pki.ca_crt)
                .client_cert_file(&pki.client_crt, &pki.client_key)
                .sni_host("alpha.wc.tsdb.local"),
        );
    let mut c2 = Client::connect_addr(&srv.addr(), &sniwc_opts).expect("connect mTLS SNI wildcard");
    assert_eq!(c2.series_lookup("tls.rust.sensor").unwrap(), sid);

    // 6. Wrong SNI hostname rejected when verify_hostname=true — including via TlsOptions::default()
    let bad_sni = ConnectOptions::new()
        .user("admin")
        .password("rust-s3cret")
        .tls(
            TlsOptions::default()
                .ca_file(&pki.ca_crt)
                .client_cert_file(&pki.client_crt, &pki.client_key)
                .sni_host("wrong.tsdb.local"),
        );
    assert!(
        Client::connect_addr(&srv.addr(), &bad_sni).is_err(),
        "TlsOptions::default() must verify server hostname"
    );

    // 7. ClusterClient over mTLS + background topology refresh
    let cluster = ClusterClient::connect(
        &srv.addr(),
        ClusterOptions::new()
            .connect(ok_opts)
            .topology_refresh(Duration::from_millis(100))
            .connections_per_node(2),
    )
    .expect("ClusterClient over mTLS");
    let before = cluster.refresh_count();
    thread::sleep(Duration::from_millis(350));
    assert!(cluster.refresh_count() > before, "background topology refresh did not run");
    let sid2 = cluster.series_create("tls.cluster.i64", ValueType::Int64, None).unwrap();
    cluster.insert_series_values(sid2, &[100, 200, 300], &[10i64, 20, 30]).unwrap();
    let rows = cluster.query_rows(sid2, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![100, 200, 300]);
    let lat = cluster.query_latest(sid2, &LatestOpts::default()).unwrap();
    assert_eq!(lat.ts, 300);
    assert_eq!(cluster.route_for_series(sid2), Some(srv.addr()));
    cluster.close();
}

/// Stable ephemeral TCP forwarder so reconnect tests never restart tsdbd on a previously used port.
struct TcpProxy {
    addr: String,
    target: Arc<std::sync::Mutex<Option<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TcpProxy {
    fn start(initial_target: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let target = Arc::new(std::sync::Mutex::new(Some(initial_target)));
        let stop = Arc::new(AtomicBool::new(false));
        let t_bg = Arc::clone(&target);
        let s_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !s_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((c2p, _)) => {
                        let dst = t_bg.lock().unwrap().clone();
                        let Some(dst_addr) = dst else {
                            drop(c2p);
                            continue;
                        };
                        let Ok(p2s) = TcpStream::connect(&dst_addr) else {
                            drop(c2p);
                            continue;
                        };
                        let _ = c2p.set_nonblocking(false);
                        let _ = p2s.set_nonblocking(false);
                        let (mut c_r, mut c_w) = (c2p.try_clone().unwrap(), c2p);
                        let (mut s_r, mut s_w) = (p2s.try_clone().unwrap(), p2s);
                        thread::spawn(move || {
                            let _ = std::io::copy(&mut c_r, &mut s_w);
                            let _ = s_w.shutdown(std::net::Shutdown::Both);
                        });
                        thread::spawn(move || {
                            let _ = std::io::copy(&mut s_r, &mut c_w);
                            let _ = c_w.shutdown(std::net::Shutdown::Both);
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        TcpProxy { addr, target, stop, handle: Some(handle) }
    }

    fn set_target(&self, next: Option<String>) {
        *self.target.lock().unwrap() = next;
    }
}

impl Drop for TcpProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn auto_reconnect_recovers_after_server_restart() {
    let tmp = TempDir::new("reconnect");
    fs::create_dir_all(tmp.path().join("db")).unwrap();
    let mut srv = Server::start(tmp.path(), 0, &["--no-auth"]);
    let proxy = TcpProxy::start(srv.addr());

    let opts = ConnectOptions::new().reconnect(
        ReconnectOptions::enabled()
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(100))
            .max_attempts(10),
    );
    let mut c = Client::connect_addr(&proxy.addr, &opts).unwrap();
    let sid = c.series("recon.metric").unwrap();
    c.insert_series(sid, &[1000, 2000], &[1.5, 2.5]).unwrap();
    c.flush().unwrap();

    // Stop server #1 and start server #2 on a fresh kernel-assigned port (no port reuse).
    proxy.set_target(None);
    srv.stop();
    let _srv2 = Server::start(tmp.path(), 0, &["--no-auth"]);
    proxy.set_target(Some(_srv2.addr()));

    // Safe read transparently reconnects and fetches persisted rows.
    let pts = c.query_points(sid, .., QueryOpts::asc()).expect("auto-reconnect read");
    assert_eq!(pts.ts, vec![1000, 2000]);
    assert_eq!(pts.values, vec![1.5, 2.5]);
    assert!(!c.is_broken());

    // Subsequent write works on the recovered connection.
    c.insert_series(sid, &[3000], &[3.5]).unwrap();
    let pts2 = c.query_points(sid, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts2.ts, vec![1000, 2000, 3000]);
}

#[test]
fn auto_reconnect_never_acks_lost_pipelined_inserts() {
    let tmp = TempDir::new("recon-pending");
    fs::create_dir_all(tmp.path().join("db")).unwrap();
    let mut srv1 = Server::start(tmp.path(), 0, &["--no-auth"]);
    let proxy = TcpProxy::start(srv1.addr());
    let opts = ConnectOptions::new().reconnect(
        ReconnectOptions::enabled()
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(100))
            .max_attempts(10),
    );
    let mut c = Client::connect_addr(&proxy.addr, &opts).unwrap();
    let sid = c.series("pending.metric").unwrap();
    c.insert_series(sid, &[100], &[1.0]).unwrap();
    c.flush().unwrap();

    // Kill server #1 (blocking reply path) and pipeline an async insert so its ACK is genuinely lost.
    proxy.set_target(None);
    srv1.stop();
    let _ = c.insert_series_async(sid, &[200], &[2.0]);
    let _srv2 = Server::start(tmp.path(), 0, &["--no-auth"]);
    proxy.set_target(Some(_srv2.addr()));

    // First wait() must fail (not silently succeed after reconnect), and retrying wait() must STILL fail!
    assert!(c.wait().is_err(), "wait() after disconnect with pending insert must fail");
    assert!(c.wait().is_err(), "retrying wait() after lost pending insert must still fail");

    // Even if a subsequent read triggers auto-reconnect, wait() MUST still report the lost pending insert
    // until explicit reconnect().
    let _ = c.query_points(sid, .., QueryOpts::asc()).unwrap();
    assert!(c.wait().is_err(), "wait() must remain failed after auto-reconnect until explicit reconnect()");

    c.reconnect().unwrap();
    c.wait().unwrap();
}

#[test]
fn cluster_multi_volume_insert_partitioning() {
    // Two mock volume owners: vol 0 -> server A, vol 1 -> server B.
    let srv_a = TcpListener::bind("127.0.0.1:0").unwrap();
    let srv_b = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_a = srv_a.local_addr().unwrap().to_string();
    let addr_b = srv_b.local_addr().unwrap().to_string();
    srv_a.set_nonblocking(true).unwrap();
    srv_b.set_nonblocking(true).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let inserts_a = Arc::new(AtomicUsize::new(0));
    let inserts_b = Arc::new(AtomicUsize::new(0));

    let spawn_mock = |listener: TcpListener, own_vol: u16, aa: String, ab: String, cnt: Arc<AtomicUsize>| {
        let s = Arc::clone(&stop);
        thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        let _ = sock.set_nonblocking(false);
                        let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                        let (aa2, ab2, c2) = (aa.clone(), ab.clone(), Arc::clone(&cnt));
                        thread::spawn(move || handle_vol_mock(&mut sock, own_vol, &aa2, &ab2, &c2));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                    Err(_) => break,
                }
            }
        })
    };
    let ha = spawn_mock(srv_a, 0, addr_a.clone(), addr_b.clone(), Arc::clone(&inserts_a));
    let hb = spawn_mock(srv_b, 1, addr_a.clone(), addr_b.clone(), Arc::clone(&inserts_b));

    let cluster = ClusterClient::connect(
        &format!("{addr_a},{addr_b}"),
        ClusterOptions::new().topology_refresh(Duration::from_secs(60)).compression(0),
    )
    .expect("ClusterClient connect");

    // SeriesId encoding: ((vol + 1) << 32) | local_id
    let sid_v0: tsdb_client::SeriesId = (1u64 << 32) | 1;
    let sid_v1: tsdb_client::SeriesId = (2u64 << 32) | 1;
    assert_eq!(volume_of(sid_v0), 0);
    assert_eq!(volume_of(sid_v1), 1);

    // Mixed-volume batch must split and route vol 0 rows to addr_a and vol 1 rows to addr_b.
    cluster
        .insert(&[sid_v0, sid_v1, sid_v0], &[10, 20, 30], &[1.0, 2.0, 3.0])
        .expect("multi-volume insert");
    assert_eq!(inserts_a.load(Ordering::SeqCst), 2, "vol 0 owner should receive 2 rows");
    assert_eq!(inserts_b.load(Ordering::SeqCst), 1, "vol 1 owner should receive 1 row");

    cluster
        .insert_values(&[sid_v1, sid_v0, sid_v1], &[40, 50, 60], &[10i64, 20, 30])
        .expect("multi-volume insert_values");
    assert_eq!(inserts_a.load(Ordering::SeqCst), 3, "vol 0 owner should receive +1 row");
    assert_eq!(inserts_b.load(Ordering::SeqCst), 3, "vol 1 owner should receive +2 rows");

    cluster.close();
    stop.store(true, Ordering::Relaxed);
    let _ = ha.join();
    let _ = hb.join();
}

fn handle_vol_mock(sock: &mut TcpStream, own_vol: u16, addr_a: &str, addr_b: &str, inserted_rows: &AtomicUsize) {
    loop {
        let mut hdr = [0u8; 9];
        if sock.read_exact(&mut hdr).is_err() {
            return;
        }
        let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        let op = hdr[8];
        let mut body = vec![0u8; flen.saturating_sub(5)];
        if !body.is_empty() && sock.read_exact(&mut body).is_err() {
            return;
        }
        match op {
            1 => {
                let mut p = Vec::new();
                p.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                p.extend_from_slice(&0u16.to_le_bytes());
                p.extend_from_slice(&1u16.to_le_bytes());
                p.push(13);
                p.extend_from_slice(b"SCRAM-SHA-256");
                if send_reply(sock, id, 0, &p).is_err() {
                    return;
                }
            }
            48 => {
                let mut p = Vec::new();
                p.extend_from_slice(&1u64.to_le_bytes()); // gen = 1
                p.extend_from_slice(&2u32.to_le_bytes()); // 2 nodes
                for (nid, a) in [(1u32, addr_a), (2u32, addr_b)] {
                    p.extend_from_slice(&nid.to_le_bytes());
                    p.push(1);
                    p.extend_from_slice(&(a.len() as u16).to_le_bytes());
                    p.extend_from_slice(a.as_bytes());
                }
                p.extend_from_slice(&2u32.to_le_bytes()); // 2 volumes
                for (v, nid, a) in [(0u16, 1u32, addr_a), (1u16, 2u32, addr_b)] {
                    p.extend_from_slice(&v.to_le_bytes());
                    p.push(1); // OWNER
                    p.push(0); // UP
                    p.extend_from_slice(&1u32.to_le_bytes()); // epoch
                    p.push(0); // reason
                    p.push(0); // pad
                    p.extend_from_slice(&0xffffu16.to_le_bytes()); // domain
                    p.extend_from_slice(&0i64.to_le_bytes()); // since_ms
                    p.extend_from_slice(&nid.to_le_bytes()); // owner node id
                    p.extend_from_slice(&0u16.to_le_bytes()); // server
                    p.extend_from_slice(&(a.len() as u16).to_le_bytes());
                    p.extend_from_slice(a.as_bytes());
                    p.extend_from_slice(&0u16.to_le_bytes()); // path
                    p.extend_from_slice(&[0, 0, 0, 0, 0, 1]); // v19 margin trailer
                }
                if send_reply(sock, id, 0, &p).is_err() {
                    return;
                }
            }
            4 | 14 => {
                // INSERT (op 4) or INSERT_VALUES (op 14): count is first u32; verify all series belong to own_vol.
                let n = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                let expected_hi = (own_vol as u64 + 1) << 32;
                if op == 4 {
                    let s_off = (16 + n * 12 + 7) & !7;
                    for i in 0..n {
                        let sid = u64::from_le_bytes(body[s_off + i * 8..s_off + (i + 1) * 8].try_into().unwrap());
                        assert_eq!(sid & 0xffff_ffff_0000_0000, expected_hi, "row routed to wrong volume owner");
                    }
                }
                inserted_rows.fetch_add(n, Ordering::SeqCst);
                if send_reply(sock, id, 0, &[]).is_err() {
                    return;
                }
            }
            _ => {
                if send_reply(sock, id, -1, &[]).is_err() {
                    return;
                }
            }
        }
    }
}

#[test]
fn cluster_smart_routing_and_moved_redirect() {
    let tmp = TempDir::new("smart-route");
    fs::create_dir_all(tmp.path().join("db")).unwrap();
    let real_srv = Server::start(tmp.path(), 0, &["--no-auth"]);
    let real_addr = real_srv.addr();

    // Prepare a real series on real_srv so we know its exact SeriesId and volume_of(sid).
    let sid = {
        let mut c = Client::connect_addr(&real_addr, &ConnectOptions::new()).unwrap();
        let s = c.series("routed.metric").unwrap();
        c.insert_series(s, &[10, 20], &[7.0, 8.0]).unwrap();
        s
    };
    let vol = volume_of(sid);

    // Spawn a lightweight fake cluster node that initially claims ownership of `vol`,
    // then replies MOVED pointing directly to `real_addr`!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_addr = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let moved_sent = Arc::new(AtomicUsize::new(0));
    let stop_bg = Arc::clone(&stop);
    let moved_bg = Arc::clone(&moved_sent);
    let real_addr_bg = real_addr.clone();
    let fake_addr_bg = fake_addr.clone();

    let handle = thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => {
                    let _ = sock.set_nonblocking(false);
                    let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                    let ra = real_addr_bg.clone();
                    let fa = fake_addr_bg.clone();
                    let mb = Arc::clone(&moved_bg);
                    thread::spawn(move || handle_fake_node(&mut sock, vol, &fa, &ra, &mb));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let cluster = ClusterClient::connect(
        &fake_addr,
        ClusterOptions::new().topology_refresh(Duration::from_secs(60)),
    )
    .expect("ClusterClient connect to fake seed");

    // Initial TOPOLOGY claimed fake_addr owns `vol`.
    assert_eq!(cluster.route_for_volume(vol), Some(fake_addr.clone()));

    // First query hits fake_addr -> gets MOVED -> updates route to real_addr -> succeeds on real_addr!
    let pts = cluster.query_points(sid, .., QueryOpts::asc()).expect("query followed MOVED");
    assert_eq!(pts.ts, vec![10, 20]);
    assert_eq!(pts.values, vec![7.0, 8.0]);
    assert_eq!(moved_sent.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.route_for_volume(vol), Some(real_addr.clone()));

    // Second query routes DIRECTLY to real_addr without touching fake_addr (zero additional MOVED)!
    let pts2 = cluster.query_points(sid, .., QueryOpts::asc()).expect("direct smart-routed query");
    assert_eq!(pts2.ts, vec![10, 20]);
    assert_eq!(moved_sent.load(Ordering::SeqCst), 1, "second query must route directly without MOVED");

    cluster.close();
    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

fn send_reply(sock: &mut TcpStream, id: u32, status: i32, payload: &[u8]) -> std::io::Result<()> {
    let flen = (9 + payload.len()) as u32;
    let mut buf = Vec::with_capacity(13 + payload.len());
    buf.extend_from_slice(&flen.to_le_bytes());
    buf.extend_from_slice(&id.to_le_bytes());
    buf.push(0); // TSDB_OP_REPLY
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(payload);
    sock.write_all(&buf)
}

fn handle_fake_node(sock: &mut TcpStream, vol: u16, fake_addr: &str, real_addr: &str, moved_sent: &AtomicUsize) {
    loop {
        let mut hdr = [0u8; 9];
        if sock.read_exact(&mut hdr).is_err() {
            return;
        }
        let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
        let op = hdr[8];
        let mut body = vec![0u8; flen.saturating_sub(5)];
        if !body.is_empty() && sock.read_exact(&mut body).is_err() {
            return;
        }
        match op {
            1 => {
                // HELLO: v15, flags=0, n=1, "SCRAM-SHA-256"
                let mut p = Vec::new();
                p.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                p.extend_from_slice(&0u16.to_le_bytes());
                p.extend_from_slice(&1u16.to_le_bytes());
                p.push(13);
                p.extend_from_slice(b"SCRAM-SHA-256");
                if send_reply(sock, id, 0, &p).is_err() {
                    return;
                }
            }
            48 => {
                // TOPOLOGY: initially claims fake_addr owns `vol`; once MOVED was sent, reports real_addr.
                let owner_addr = if moved_sent.load(Ordering::SeqCst) > 0 { real_addr } else { fake_addr };
                let topo_gen: u64 = if moved_sent.load(Ordering::SeqCst) > 0 { 2 } else { 1 };
                let mut p = Vec::new();
                p.extend_from_slice(&topo_gen.to_le_bytes());
                // 2 nodes
                p.extend_from_slice(&2u32.to_le_bytes());
                for (nid, a) in [(1u32, fake_addr), (2u32, real_addr)] {
                    p.extend_from_slice(&nid.to_le_bytes());
                    p.push(1); // alive
                    p.extend_from_slice(&(a.len() as u16).to_le_bytes());
                    p.extend_from_slice(a.as_bytes());
                }
                // 1 volume
                p.extend_from_slice(&1u32.to_le_bytes());
                p.extend_from_slice(&vol.to_le_bytes());
                p.push(1); // TSDB_ROLE_OWNER
                p.push(0); // health UP
                p.extend_from_slice(&(topo_gen as u32).to_le_bytes()); // epoch
                p.push(0); // reason
                p.push(0); // pad
                p.extend_from_slice(&0xffffu16.to_le_bytes()); // domain
                p.extend_from_slice(&0i64.to_le_bytes()); // since_ms
                p.extend_from_slice(&2u32.to_le_bytes()); // owner node id
                p.extend_from_slice(&0u16.to_le_bytes()); // server
                p.extend_from_slice(&(owner_addr.len() as u16).to_le_bytes());
                p.extend_from_slice(owner_addr.as_bytes());
                p.extend_from_slice(&0u16.to_le_bytes()); // path len
                p.extend_from_slice(&[0, 0, 0, 0, 0, 1]); // v19 margin trailer
                if send_reply(sock, id, 0, &p).is_err() {
                    return;
                }
            }
            5 => {
                // QUERY_RAW -> reply TSDB_ERR_MOVED (-10): 5-byte raw empty header + MOVED body pointing to real_addr
                moved_sent.fetch_add(1, Ordering::SeqCst);
                let mut p = Vec::new();
                p.push(1); // last = 1
                p.extend_from_slice(&0u32.to_le_bytes()); // n = 0
                // MOVED body: u16 count=1, {u16 vol, u32 epoch=2, u8 flags=0, u32 node_id=2, u16 alen, addr}
                p.extend_from_slice(&1u16.to_le_bytes());
                p.extend_from_slice(&vol.to_le_bytes());
                p.extend_from_slice(&2u32.to_le_bytes());
                p.push(0);
                p.extend_from_slice(&2u32.to_le_bytes());
                p.extend_from_slice(&(real_addr.len() as u16).to_le_bytes());
                p.extend_from_slice(real_addr.as_bytes());
                if send_reply(sock, id, -10, &p).is_err() {
                    return;
                }
            }
            _ => {
                let _ = send_reply(sock, id, -1, &[]);
                return;
            }
        }
    }
}

#[test]
fn cluster_topology_hash_generation_and_reconnect_policy() {
    // Regression test for MUST-FIX #1 (generation is an FNV-1a hash, not monotonic: a numerically smaller
    // generation with a higher volume epoch MUST update the route, and a stale lower epoch MUST NOT clobber it)
    // and MUST-FIX #2 (ClusterClient respects caller's ReconnectOptions max_attempts).
    let srv = TcpListener::bind("127.0.0.1:0").unwrap();
    let srv_addr = srv.local_addr().unwrap().to_string();
    srv.set_nonblocking(true).unwrap();

    // Sequence of topologies returned by the mock:
    // phase 0: gen = 0xffff_0000_0000_0001 (large hash), vol 0 epoch 1 -> srv_addr
    // phase 1: gen = 7 (SMALLER hash!), vol 0 epoch 2 -> new_owner_addr (MUST update!)
    // phase 2: gen = 0xffff_ffff_0000_0009 (LARGER hash!), vol 0 epoch 1 -> srv_addr (stale epoch: MUST NOT clobber!)
    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_listener.local_addr().unwrap().to_string();
    drop(dead_listener); // guaranteed closed port for connect failure counting

    let phase = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let p_bg = Arc::clone(&phase);
    let s_bg = Arc::clone(&stop);
    let sa_bg = srv_addr.clone();
    let da_bg = dead_addr.clone();

    let th = thread::spawn(move || {
        while !s_bg.load(Ordering::Relaxed) {
            match srv.accept() {
                Ok((mut sock, _)) => {
                    let _ = sock.set_nonblocking(false);
                    let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                    let (p2, sa2, da2) = (Arc::clone(&p_bg), sa_bg.clone(), da_bg.clone());
                    thread::spawn(move || {
                        loop {
                            let mut hdr = [0u8; 9];
                            if sock.read_exact(&mut hdr).is_err() {
                                return;
                            }
                            let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                            let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                            let op = hdr[8];
                            let mut body = vec![0u8; flen.saturating_sub(5)];
                            if !body.is_empty() && sock.read_exact(&mut body).is_err() {
                                return;
                            }
                            match op {
                                1 => {
                                    let mut p = Vec::new();
                                    p.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                                    p.extend_from_slice(&0u16.to_le_bytes());
                                    p.extend_from_slice(&1u16.to_le_bytes());
                                    p.push(13);
                                    p.extend_from_slice(b"SCRAM-SHA-256");
                                    if send_reply(&mut sock, id, 0, &p).is_err() {
                                        return;
                                    }
                                }
                                48 => {
                                    let ph = p2.load(Ordering::SeqCst);
                                    let (topo_gen, ep, owner): (u64, u32, &str) = match ph {
                                        0 => (0xffff_0000_0000_0001, 1, &sa2),
                                        1 => (7, 2, &da2),
                                        _ => (0xffff_ffff_0000_0009, 1, &sa2),
                                    };
                                    let mut p = Vec::new();
                                    p.extend_from_slice(&topo_gen.to_le_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.push(1);
                                    p.extend_from_slice(&(sa2.len() as u16).to_le_bytes());
                                    p.extend_from_slice(sa2.as_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.extend_from_slice(&0u16.to_le_bytes());
                                    p.push(1);
                                    p.push(0);
                                    p.extend_from_slice(&ep.to_le_bytes());
                                    p.push(0);
                                    p.push(0);
                                    p.extend_from_slice(&0xffffu16.to_le_bytes());
                                    p.extend_from_slice(&0i64.to_le_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.extend_from_slice(&0u16.to_le_bytes());
                                    p.extend_from_slice(&(owner.len() as u16).to_le_bytes());
                                    p.extend_from_slice(owner.as_bytes());
                                    p.extend_from_slice(&0u16.to_le_bytes());
                                    p.extend_from_slice(&[0, 0, 0, 0, 0, 1]); // v19 margin trailer
                                    if send_reply(&mut sock, id, 0, &p).is_err() {
                                        return;
                                    }
                                }
                                _ => {
                                    // Drop connection to trigger reconnect path in exec()
                                    return;
                                }
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    // Configure max_attempts(1) with huge backoff (5s) so if ClusterClient ignored it and retried >1 time,
    // the test would either take many seconds or exceed our dial count!
    // Better yet: test max_attempts(1) with a 20ms initial backoff against a node that drops every query,
    // counting exact reconnect calls on a dedicated counter listener below.
    let cluster = ClusterClient::connect(
        &srv_addr,
        ClusterOptions::new().topology_refresh(Duration::from_secs(60)),
    )
    .expect("connect mock");
    assert_eq!(cluster.route_for_volume(0), Some(srv_addr.clone()));

    // Phase 1: smaller generation hash (7 < 0xffff_0000_0000_0001) + higher epoch (2 > 1) MUST update route!
    phase.store(1, Ordering::SeqCst);
    cluster.refresh_topology().expect("refresh phase 1");
    assert_eq!(
        cluster.route_for_volume(0),
        Some(dead_addr.clone()),
        "smaller FNV-1a generation hash with higher epoch must update route"
    );

    // Phase 2: larger generation hash + stale lower epoch (1 < 2) MUST NOT clobber epoch 2!
    phase.store(2, Ordering::SeqCst);
    cluster.refresh_topology().expect("refresh phase 2");
    assert_eq!(
        cluster.route_for_volume(0),
        Some(dead_addr.clone()),
        "stale lower volume epoch must not overwrite fresher leader"
    );
    cluster.close();
    stop.store(true, Ordering::Relaxed);
    let _ = th.join();

    // Part 2: Verify Rust ClusterClient honors configured ReconnectOptions (max_attempts = 1 -> only 1 retry, not 5).
    let srv2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let srv2_addr = srv2.local_addr().unwrap().to_string();
    srv2.set_nonblocking(true).unwrap();
    let query_hits = Arc::new(AtomicUsize::new(0));
    let stop2 = Arc::new(AtomicBool::new(false));
    let qh_bg = Arc::clone(&query_hits);
    let s2_bg = Arc::clone(&stop2);
    let sa2_bg = srv2_addr.clone();
    let th2 = thread::spawn(move || {
        while !s2_bg.load(Ordering::Relaxed) {
            match srv2.accept() {
                Ok((mut sock, _)) => {
                    let _ = sock.set_nonblocking(false);
                    let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                    let (qh, sa) = (Arc::clone(&qh_bg), sa2_bg.clone());
                    thread::spawn(move || {
                        loop {
                            let mut hdr = [0u8; 9];
                            if sock.read_exact(&mut hdr).is_err() {
                                return;
                            }
                            let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                            let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                            let op = hdr[8];
                            let mut body = vec![0u8; flen.saturating_sub(5)];
                            if !body.is_empty() && sock.read_exact(&mut body).is_err() {
                                return;
                            }
                            match op {
                                1 => {
                                    let mut p = Vec::new();
                                    p.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                                    p.extend_from_slice(&0u16.to_le_bytes());
                                    p.extend_from_slice(&1u16.to_le_bytes());
                                    p.push(13);
                                    p.extend_from_slice(b"SCRAM-SHA-256");
                                    if send_reply(&mut sock, id, 0, &p).is_err() {
                                        return;
                                    }
                                }
                                48 => {
                                    let mut p = Vec::new();
                                    p.extend_from_slice(&1u64.to_le_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.extend_from_slice(&1u32.to_le_bytes());
                                    p.push(1);
                                    p.extend_from_slice(&(sa.len() as u16).to_le_bytes());
                                    p.extend_from_slice(sa.as_bytes());
                                    p.extend_from_slice(&0u32.to_le_bytes());
                                    if send_reply(&mut sock, id, 0, &p).is_err() {
                                        return;
                                    }
                                }
                                _ => {
                                    qh.fetch_add(1, Ordering::SeqCst);
                                    return; // close socket to trigger I/O retry in ClusterClient::exec
                                }
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    let c2 = ClusterClient::connect(
        &srv2_addr,
        ClusterOptions::new()
            .topology_refresh(Duration::from_secs(60))
            .connect(ConnectOptions::new().reconnect(
                ReconnectOptions::enabled()
                    .initial_backoff(Duration::from_millis(5))
                    .max_backoff(Duration::from_millis(5))
                    .max_attempts(1),
            )),
    )
    .expect("connect srv2");
    assert!(c2.query_points((1u64 << 32) | 1, .., QueryOpts::asc()).is_err());
    // 1 initial attempt + 1 retry (max_attempts = 1) = 2 hits (default max_attempts = 5 would produce 6 hits).
    assert_eq!(
        query_hits.load(Ordering::SeqCst),
        2,
        "ClusterClient must honor configured ReconnectOptions::max_attempts(1)"
    );
    c2.close();
    stop2.store(true, Ordering::Relaxed);
    let _ = th2.join();
}

#[test]
fn streaming_multi_batch_never_redelivers_on_disconnect() {
    // Regression test: query_chunks_multi across > MULTI_MAX_SERIES (65,536) sends multiple batches.
    // If the connection drops after batch 1 (and after the first frame of batch 2), auto-reconnect
    // MUST NOT rerun from series 0 and deliver duplicate chunks to the streaming callback.
    let srv = TcpListener::bind("127.0.0.1:0").unwrap();
    let srv_addr = srv.local_addr().unwrap().to_string();
    srv.set_nonblocking(true).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let s_bg = Arc::clone(&stop);
    let th = thread::spawn(move || {
        while !s_bg.load(Ordering::Relaxed) {
            match srv.accept() {
                Ok((mut sock, _)) => {
                    let _ = sock.set_nonblocking(false);
                    let _ = sock.set_read_timeout(Some(Duration::from_secs(5)));
                    thread::spawn(move || {
                        let mut multi_batch = 0usize;
                        loop {
                            let mut hdr = [0u8; 9];
                            if sock.read_exact(&mut hdr).is_err() {
                                return;
                            }
                            let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                            let id = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                            let op = hdr[8];
                            let mut body = vec![0u8; flen.saturating_sub(5)];
                            if !body.is_empty() && sock.read_exact(&mut body).is_err() {
                                return;
                            }
                            if op == 1 {
                                let mut p = Vec::new();
                                p.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                                p.extend_from_slice(&0u16.to_le_bytes());
                                p.extend_from_slice(&1u16.to_le_bytes());
                                p.push(13);
                                p.extend_from_slice(b"SCRAM-SHA-256");
                                if send_reply(&mut sock, id, 0, &p).is_err() {
                                    return;
                                }
                            } else if op == 23 {
                                // QUERY_MULTI (op 23):
                                // Values frame: u32 ix, u8 last, u8 ty (1=Float32), u8 flags, u8 pad, u32 k, ts[k], vs[k]
                                // END frame:    u32 u32::MAX, u32 answered
                                multi_batch += 1;
                                if multi_batch == 1 {
                                    // Deliver 1 chunk for series index 0, then END frame with answered=65536.
                                    let mut p1 = Vec::new();
                                    p1.extend_from_slice(&0u32.to_le_bytes()); // ix = 0
                                    p1.push(1); // last = 1
                                    p1.push(0); // Float32 (code 0)
                                    p1.push(0); // flags = 0 (no nulls)
                                    p1.push(0); // pad
                                    p1.extend_from_slice(&1u32.to_le_bytes()); // k = 1
                                    p1.extend_from_slice(&1000i64.to_le_bytes());
                                    p1.extend_from_slice(&42.0f32.to_le_bytes());
                                    if send_reply(&mut sock, id, 0, &p1).is_err() {
                                        return;
                                    }
                                    let mut pend = Vec::new();
                                    pend.extend_from_slice(&u32::MAX.to_le_bytes()); // MULTI_END
                                    pend.extend_from_slice(&65536u32.to_le_bytes()); // answered = 65536
                                    if send_reply(&mut sock, id, 0, &pend).is_err() {
                                        return;
                                    }
                                } else {
                                    // Batch 2: deliver first frame (ix=0 -> global 65536), then drop TCP before END!
                                    let mut p2 = Vec::new();
                                    p2.extend_from_slice(&0u32.to_le_bytes()); // ix = 0 in batch 2
                                    p2.push(1); // last = 1
                                    p2.push(0); // Float32 (code 0)
                                    p2.push(0);
                                    p2.push(0);
                                    p2.extend_from_slice(&1u32.to_le_bytes()); // k = 1
                                    p2.extend_from_slice(&2000i64.to_le_bytes());
                                    p2.extend_from_slice(&99.0f32.to_le_bytes());
                                    let _ = send_reply(&mut sock, id, 0, &p2);
                                    return; // drop connection mid-batch-2!
                                }
                            } else {
                                return;
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    let opts = ConnectOptions::new().reconnect(
        ReconnectOptions::enabled()
            .initial_backoff(Duration::from_millis(10))
            .max_backoff(Duration::from_millis(50))
            .max_attempts(3),
    );
    let mut c = Client::connect_addr(&srv_addr, &opts).unwrap();
    let series: Vec<tsdb_client::SeriesId> = (1..=65_538u64).map(|i| (1u64 << 32) | i).collect();
    let mut seen = std::collections::HashSet::new();
    let mut dupes = 0usize;
    let res = c.query_chunks_multi(&series, .., QueryOpts::asc(), tsdb_client::MultiOpts::default(), |ix, r| {
        if r.is_ok() && !seen.insert(ix) {
            dupes += 1;
        }
        std::ops::ControlFlow::Continue(())
    });
    assert!(matches!(res, Err(tsdb_client::Error::Io(_))), "expected Io error, got {res:?}");
    assert_eq!(dupes, 0, "streaming callback must never receive duplicate chunks after partial delivery");
    assert!(seen.contains(&0), "batch 1 chunk should have been delivered once");
    assert!(seen.contains(&65_536), "first chunk of batch 2 should have been delivered once");

    stop.store(true, Ordering::Relaxed);
    let _ = th.join();
}
