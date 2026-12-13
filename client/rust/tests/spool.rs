// SPDX-License-Identifier: Apache-2.0
//! Integration and durability tests for `tsdb_client::Spool`.

mod common;

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::time::Duration;

use common::{Server, test_dir};
use tsdb_client::{
    Bitmap, Client, ColumnRef, ConnectOptions, Error, FullPolicy, QueryOpts, Spool, SpoolOptions, Status, ValueType,
    ValuesRef,
};

#[test]
fn online_all_types_and_nulls() {
    let s = Server::start();
    let sdir = test_dir("tsdb-rust-spool-types");
    let addr = format!("127.0.0.1:{}", s.port);

    {
        let mut pre = Client::connect(&addr).unwrap();
        pre.series_create_ex("s.f32", ValueType::Float32, None, tsdb_client::SERIES_UNIQUE_TS).unwrap();
    }
    let sp = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(100)),
    )
    .unwrap();

    // float32 + last-write-wins overwrite
    sp.write_series("s.f32", &[1000, 2000, 3000], &[1.5, 2.5, 3.5]).unwrap();
    sp.write_series("s.f32", &[2000], &[20.5]).unwrap();

    let bm = Bitmap::from_iter([true, false, true]);
    sp.write_values("s.f64", &[1000, 2000, 3000], ColumnRef {
        values: ValuesRef::Float64(&[1.25, 0.0, 3.75]),
        valid: Some(&bm),
    })
    .unwrap();
    sp.write_values("s.i64", &[1000, 2000, 3000], ColumnRef {
        values: ValuesRef::Int64(&[-42, 0, 9_000_000_000_000]),
        valid: Some(&bm),
    })
    .unwrap();
    sp.write_values("s.bool", &[1000, 2000, 3000], ColumnRef {
        values: ValuesRef::Bool(&[true, false, false]),
        valid: Some(&bm),
    })
    .unwrap();
    sp.write_values("s.state", &[1000, 2000, 3000], ColumnRef {
        values: ValuesRef::State(&[1, 2, 1]),
        valid: None,
    })
    .unwrap();

    // empty write is a no-op
    sp.write_series("s.f32", &[], &[]).unwrap();

    sp.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp.stats();
    assert_eq!(st.queued_records, 0);
    assert_eq!(st.queued_bytes, 0);
    assert_eq!(st.drained_records, 6);
    assert_eq!(st.dropped_records, 0);
    assert_eq!(st.rejected_records, 0);
    assert!(st.connected);
    sp.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("s.f32").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.values, vec![1.5, 20.5, 3.5]);

    let id = c.series_lookup("s.f64").unwrap();
    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.values.to_options::<f64>(), Some(vec![Some(1.25), None, Some(3.75)]));

    let id = c.series_lookup("s.i64").unwrap();
    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.values.to_options::<i64>(), Some(vec![Some(-42), None, Some(9_000_000_000_000)]));

    let id = c.series_lookup("s.bool").unwrap();
    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.values.to_options::<bool>(), Some(vec![Some(true), None, Some(false)]));

    let id = c.series_lookup("s.state").unwrap();
    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.values.to_options::<u32>(), Some(vec![Some(1), Some(2), Some(1)]));

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn offline_spill_reopen_and_fresh_server() {
    let s1 = Server::start();
    let sdir = test_dir("tsdb-rust-spool-offline");
    let addr1 = format!("127.0.0.1:{}", s1.port);

    let mk_opts = || {
        SpoolOptions::new(&sdir)
            .max_bytes(256 * 1024)
            .mem_bytes(2048)
            .segment_bytes(8192)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80))
    };

    let sp = Spool::open(&addr1, mk_opts()).unwrap();
    sp.write_series("pump.flow", &[10_000], &[1.0]).unwrap();
    sp.flush(Some(Duration::from_secs(5))).unwrap();

    // Stop server 1 -> outage
    drop(s1);

    for i in 0..200i64 {
        let ts: Vec<i64> = (0..10).map(|j| 20_000 + i * 10 + j).collect();
        let vals: Vec<f32> = (0..10).map(|j| (i * 10 + j) as f32).collect();
        sp.write_series("pump.flow", &ts, &vals).unwrap();
    }

    let st = sp.stats();
    assert_eq!(st.queued_records, 200);
    assert!(st.disk_bytes > 0);
    assert!(st.disk_segments >= 1);

    // Flush times out while offline
    assert!(matches!(sp.flush(Some(Duration::from_millis(100))), Err(Error::Io(_))));
    sp.close().unwrap();

    // Start fresh server 2 with a different DB so "pump.flow" gets a new SeriesId
    let s2 = Server::start();
    let addr2 = format!("127.0.0.1:{}", s2.port);
    {
        let mut c = Client::connect(&addr2).unwrap();
        let _ = c.series("other.series.first").unwrap();
    }

    let sp2 = Spool::open(&addr2, mk_opts()).unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st2 = sp2.stats();
    assert_eq!(st2.queued_records, 0);
    assert_eq!(st2.disk_segments, 0);
    assert_eq!(st2.drained_records, 200);
    assert_eq!(st2.corrupt_frames, 0);
    sp2.close().unwrap();

    let mut c = Client::connect(&addr2).unwrap();
    let id = c.series_lookup("pump.flow").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len(), 2000);
    assert_eq!(pts.ts[0], 20_000);
    assert_eq!(pts.values[0], 0.0);
    assert_eq!(pts.ts[1999], 21_999);
    assert_eq!(pts.values[1999], 1999.0);

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn corrupt_tail_recovery() {
    let sdir = test_dir("tsdb-rust-spool-corrupt");
    let sp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir)
            .mem_bytes(0)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();

    for i in 0..10i64 {
        sp.write_series("corrupt.test", &[1000 + i], &[i as f32]).unwrap();
    }
    sp.close().unwrap();

    // Flip last byte of segment 1
    let seg = sdir.join("seg-0000000000000001.spool");
    let mut f = OpenOptions::new().read(true).write(true).open(&seg).unwrap();
    let len = f.metadata().unwrap().len();
    f.seek(SeekFrom::Start(len - 1)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= 0xff;
    f.seek(SeekFrom::Start(len - 1)).unwrap();
    f.write_all(&b).unwrap();
    drop(f);

    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);
    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .mem_bytes(0)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp2.stats();
    assert_eq!(st.corrupt_frames, 1);
    assert_eq!(st.drained_records, 9);
    assert_eq!(st.queued_records, 0);
    sp2.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("corrupt.test").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len(), 9);
    assert_eq!(pts.ts[0], 1000);
    assert_eq!(pts.ts[8], 1008);

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn drop_oldest_and_no_resurrect() {
    let sdir = test_dir("tsdb-rust-spool-drop");
    let sp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir)
            .max_bytes(2048)
            .mem_bytes(512)
            .segment_bytes(4096)
            .full_policy(FullPolicy::DropOldest)
            .compression(0)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();

    for i in 0..50i64 {
        let ts: Vec<i64> = (0..10).map(|j| 1000 + i * 10 + j).collect();
        let vals: Vec<f32> = (0..10).map(|j| (i * 10 + j) as f32).collect();
        sp.write_series("drop.test", &ts, &vals).unwrap();
    }

    let st = sp.stats();
    assert!(st.queued_bytes <= 2048);
    assert!(st.dropped_records > 0);
    assert_eq!(st.queued_records + st.dropped_records, 50);
    let kept = st.queued_records;
    sp.close().unwrap();

    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);
    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .max_bytes(2048)
            .mem_bytes(512)
            .segment_bytes(4096)
            .full_policy(FullPolicy::DropOldest)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st2 = sp2.stats();
    assert_eq!(st2.drained_records, kept);
    assert_eq!(st2.queued_records, 0);
    sp2.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("drop.test").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len() as u64, kept * 10);
    assert_eq!(*pts.ts.last().unwrap(), 1499);

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn block_policy_unblocks_on_close() {
    let sdir = test_dir("tsdb-rust-spool-block");
    let sp = Arc::new(
        Spool::open(
            "127.0.0.1:1",
            SpoolOptions::new(&sdir)
                .max_bytes(300)
                .mem_bytes(300)
                .full_policy(FullPolicy::Block)
                .compression(0)
                .initial_backoff(Duration::from_secs(5))
                .max_backoff(Duration::from_secs(5)),
        )
        .unwrap(),
    );

    let ts: Vec<i64> = (1000..1010).collect();
    let vals: Vec<f32> = (0..10).map(|i| i as f32).collect();
    sp.write_series("block.test", &ts, &vals).unwrap();

    let sp_w = Arc::clone(&sp);
    let (tx, rx) = std::sync::mpsc::channel();
    let h = std::thread::spawn(move || {
        tx.send(()).unwrap();
        let ts2: Vec<i64> = (50_000..50_010).collect();
        let vals2: Vec<f32> = (0..10).map(|i| i as f32).collect();
        sp_w.write_series("block.test", &ts2, &vals2)
    });
    rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert!(!h.is_finished());

    sp.close().unwrap();
    let res = h.join().unwrap();
    assert!(matches!(res, Err(Error::Server(Status::Stopped))));

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn permanent_rejection_lock_and_auth() {
    let s = Server::start_auth("rootpass");
    let sdir = test_dir("tsdb-rust-spool-auth");
    let addr = format!("127.0.0.1:{}", s.port);
    let auth_opts = ConnectOptions::new().user("root").password("rootpass").require_auth(true);

    // Pre-create typed.s as Int64
    let mut c = Client::connect_opts(&addr, &auth_opts).unwrap();
    let id = c.series_create("typed.s", ValueType::Int64, None).unwrap();

    let sp = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .connect(auth_opts)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();

    // Second open on same dir -> Locked
    assert!(matches!(Spool::open(&addr, SpoolOptions::new(&sdir)), Err(Error::Server(Status::Locked))));

    // Validation
    assert!(matches!(sp.write_series("", &[1000], &[1.0]), Err(Error::InvalidArgument(_))));
    assert!(matches!(sp.write_series("ok", &[i64::MAX], &[1.0]), Err(Error::InvalidArgument(_))));

    // Type mismatch (Float32 into Int64) is rejected without blocking valid Int64 write
    sp.write_series("typed.s", &[1000], &[1.0]).unwrap();
    sp.write_values("typed.s", &[2000], ColumnRef { values: ValuesRef::Int64(&[77]), valid: None }).unwrap();
    sp.flush(Some(Duration::from_secs(10))).unwrap();

    let st = sp.stats();
    assert_eq!(st.rejected_records, 1);
    assert_eq!(st.drained_records, 1);
    assert_eq!(st.queued_records, 0);
    sp.close().unwrap();

    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![2000]);
    assert_eq!(rows.values.to_options::<i64>(), Some(vec![Some(77)]));

    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn multithreaded_writers() {
    let s = Server::start();
    let sdir = test_dir("tsdb-rust-spool-mt");
    let addr = format!("127.0.0.1:{}", s.port);

    let sp = Arc::new(
        Spool::open(
            &addr,
            SpoolOptions::new(&sdir)
                .max_bytes(1024 * 1024)
                .mem_bytes(4096)
                .full_policy(FullPolicy::Block)
                .initial_backoff(Duration::from_millis(20))
                .max_backoff(Duration::from_millis(80)),
        )
        .unwrap(),
    );

    let mut handles = Vec::new();
    for tid in 0..4 {
        let sp = Arc::clone(&sp);
        handles.push(std::thread::spawn(move || {
            let name = format!("mt.s{tid}");
            for i in 0..100i64 {
                sp.write_series(&name, &[1000 + i], &[(tid * 1000 + i) as f32]).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    sp.flush(Some(Duration::from_secs(10))).unwrap();
    assert_eq!(sp.stats().drained_records, 400);
    assert_eq!(sp.stats().queued_records, 0);
    sp.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    for tid in 0..4 {
        let id = c.series_lookup(&format!("mt.s{tid}")).unwrap();
        let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
        assert_eq!(pts.len(), 100);
    }

    let _ = std::fs::remove_dir_all(&sdir);
}

#[cfg(unix)]
#[test]
fn failed_rotation_does_not_panic_and_recovers() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let sdir = test_dir("tsdb-rust-spool-rotfail");
    let opts = SpoolOptions::new(&sdir)
        .mem_bytes(0)
        .max_bytes(256 * 1024)
        .segment_bytes(4096)
        .compression(0)
        .initial_backoff(Duration::from_secs(5))
        .max_backoff(Duration::from_secs(5));
    let sp = Spool::open("127.0.0.1:1", opts).unwrap();

    for i in 0..20i64 {
        let ts: Vec<i64> = (0..10).map(|j| 1000 + i * 10 + j).collect();
        let vals: Vec<f32> = (0..10).map(|j| (i * 10 + j) as f32).collect();
        sp.write_series("rot.test", &ts, &vals).unwrap();
    }

    // Make spool_dir read-only so creating segment 2 fails
    std::fs::set_permissions(&sdir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let mut saw_io = false;
    for i in 20..40i64 {
        let ts: Vec<i64> = (0..10).map(|j| 1000 + i * 10 + j).collect();
        let vals: Vec<f32> = (0..10).map(|j| (i * 10 + j) as f32).collect();
        if let Err(Error::Io(_)) = sp.write_series("rot.test", &ts, &vals) {
            saw_io = true;
            break;
        }
    }
    assert!(saw_io, "expected IO error on rotation when spool_dir is read-only");

    // Restore permissions: next write must succeed without panicking on write_file.unwrap()
    std::fs::set_permissions(&sdir, std::fs::Permissions::from_mode(0o755)).unwrap();
    sp.write_series("rot.test", &[99_999], &[42.0]).unwrap();
    let expected = sp.stats().queued_records;
    sp.close().unwrap();

    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);
    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .mem_bytes(0)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    assert_eq!(sp2.stats().drained_records, expected);
    sp2.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("rot.test").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(*pts.ts.last().unwrap(), 99_999);
    assert_eq!(*pts.values.last().unwrap(), 42.0);
    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn compression_ratios_and_batch_spill() {
    let sdir_raw = test_dir("tsdb-rust-spool-raw");
    let sdir_cmp = test_dir("tsdb-rust-spool-cmp");

    let sp_raw = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir_raw)
            .mem_bytes(16_384)
            .compression(0)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    let sp_cmp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir_cmp)
            .mem_bytes(16_384)
            .compression(1)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();

    let n = 2000usize;
    let ts: Vec<i64> = (0..n).map(|i| 1_700_000_000_000 + (i as i64) * 1000 + ((i * 7) % 5) as i64 - 2).collect();
    let f32s: Vec<f32> = (0..n).map(|i| 4.20 + 0.01 * (i % 10) as f32).collect();
    let i64s: Vec<i64> = (0..n).map(|i| 1_000_000 + (i as i64) * 5).collect();
    let bm = Bitmap::from_iter((0..n).map(|i| i % 17 != 0));

    sp_raw.write_series("bulk.f32", &ts, &f32s).unwrap();
    sp_raw.write_values("bulk.i64", &ts, ColumnRef { values: ValuesRef::Int64(&i64s), valid: Some(&bm) }).unwrap();
    sp_cmp.write_series("bulk.f32", &ts, &f32s).unwrap();
    sp_cmp.write_values("bulk.i64", &ts, ColumnRef { values: ValuesRef::Int64(&i64s), valid: Some(&bm) }).unwrap();

    // 1000 interleaved 1-row writes across 10 sensors -> compressed FLAG_BATCH spills
    for i in 0..1000i64 {
        let name = format!("edge.sensor_{}", i % 10);
        let t1 = 1_700_000_000_000 + (i / 10) * 1000;
        let v1 = 20.0 + 0.25 * (i % 10) as f32 + 0.01 * ((i / 10) % 4) as f32;
        sp_raw.write_series(&name, &[t1], &[v1]).unwrap();
        sp_cmp.write_series(&name, &[t1], &[v1]).unwrap();
    }
    sp_raw.close().unwrap();
    sp_cmp.close().unwrap();

    let sp_raw2 = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir_raw)
            .compression(0)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    let raw_bytes = sp_raw2.stats().disk_bytes;
    sp_raw2.close().unwrap();

    let sp_cmp_check = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir_cmp)
            .compression(1)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    let cmp_before = sp_cmp_check.stats();
    sp_cmp_check.close().unwrap();
    assert_eq!(cmp_before.queued_records, 1002);
    assert!(cmp_before.disk_bytes * 5 < raw_bytes, "raw={raw_bytes} cmp={}", cmp_before.disk_bytes);

    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);
    let sp_cmp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir_cmp)
            .compression(1)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();

    sp_cmp2.flush(Some(Duration::from_secs(10))).unwrap();
    assert_eq!(sp_cmp2.stats().drained_records, 1002);
    assert_eq!(sp_cmp2.stats().queued_records, 0);
    sp_cmp2.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("bulk.i64").unwrap();
    let rows = c.query_rows(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts.len(), n);
    assert_eq!(rows.values.to_options::<i64>().unwrap()[0], None);
    assert_eq!(rows.values.to_options::<i64>().unwrap()[1], Some(1_000_005));

    let id = c.series_lookup("edge.sensor_7").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len(), 100);

    let _ = std::fs::remove_dir_all(&sdir_raw);
    let _ = std::fs::remove_dir_all(&sdir_cmp);
}

#[test]
fn server_corrupt_error_does_not_drop_segment() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    let sdir = test_dir("tsdb-rust-spool-srv-corrupt");
    let sp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir)
            .mem_bytes(4096)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    let ts20: Vec<i64> = (0..20).map(|i| 1000 + i).collect();
    let fv20: Vec<f32> = (0..20).map(|i| i as f32).collect();
    sp.write_series("stub.packed", &ts20, &fv20).unwrap();
    for i in 0..10i64 {
        sp.write_series(if i % 2 == 0 { "stub.b1" } else { "stub.b2" }, &[2000 + i], &[i as f32]).unwrap();
    }
    sp.close().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let failed = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let stop_c = stop.clone();
    let failed_c = failed.clone();
    let ok_c = ok.clone();

    let th = std::thread::spawn(move || {
        while !stop_c.load(Ordering::Relaxed) {
            let Ok((mut sock, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            let _ = sock.set_nonblocking(false);
            let _ = sock.set_read_timeout(Some(Duration::from_millis(500)));
            loop {
                let mut hdr = [0u8; 9];
                if sock.read_exact(&mut hdr).is_err() {
                    break;
                }
                let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                let rid = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                let op = hdr[8];
                if flen < 5 {
                    break;
                }
                let mut body = vec![0u8; flen - 5];
                if !body.is_empty() && sock.read_exact(&mut body).is_err() {
                    break;
                }
                let mut rep = Vec::with_capacity(24);
                match op {
                    1 => {
                        // HELLO -> v12, flags=0, nmech=0
                        rep.extend_from_slice(&17u32.to_le_bytes());
                        rep.extend_from_slice(&rid.to_le_bytes());
                        rep.push(0); // REPLY
                        rep.extend_from_slice(&0i32.to_le_bytes());
                        rep.extend_from_slice(&tsdb_client::PROTOCOL_VERSION.to_le_bytes());
                        rep.extend_from_slice(&0u32.to_le_bytes());
                    }
                    2 | 12 => {
                        // SERIES / SERIES_CREATE -> sid=42
                        rep.extend_from_slice(&17u32.to_le_bytes());
                        rep.extend_from_slice(&rid.to_le_bytes());
                        rep.push(0);
                        rep.extend_from_slice(&0i32.to_le_bytes());
                        rep.extend_from_slice(&42u64.to_le_bytes());
                    }
                    4 | 14 => {
                        // INSERT / INSERT_VALUES
                        let status: i32 = if failed_c.fetch_add(1, Ordering::SeqCst) < 2 {
                            -3 // Status::Corrupt
                        } else {
                            ok_c.fetch_add(1, Ordering::SeqCst);
                            0
                        };
                        rep.extend_from_slice(&9u32.to_le_bytes());
                        rep.extend_from_slice(&rid.to_le_bytes());
                        rep.push(0);
                        rep.extend_from_slice(&status.to_le_bytes());
                    }
                    _ => {
                        rep.extend_from_slice(&9u32.to_le_bytes());
                        rep.extend_from_slice(&rid.to_le_bytes());
                        rep.push(0);
                        rep.extend_from_slice(&(-2i32).to_le_bytes());
                    }
                }
                if sock.write_all(&rep).is_err() {
                    break;
                }
            }
        }
    });

    let addr = format!("127.0.0.1:{port}");
    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(60)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp2.stats();
    assert_eq!(st.corrupt_frames, 0);
    assert_eq!(st.dropped_records, 0);
    assert_eq!(st.rejected_records, 0);
    assert_eq!(st.drained_records, 11);
    assert_eq!(st.queued_records, 0);
    assert!(st.reconnects >= 3);
    sp2.close().unwrap();

    stop.store(true, Ordering::Relaxed);
    th.join().unwrap();
    assert!(ok.load(Ordering::SeqCst) >= 3);
    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn batch_mixed_valid_and_rejected_and_drop_oldest_compressed() {
    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);
    let mut c = Client::connect(&addr).unwrap();
    c.series_create("bad.typed", ValueType::Int64, None).unwrap();

    let sdir = test_dir("tsdb-rust-spool-batch-mix");
    let sp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir)
            .mem_bytes(16_384)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    for i in 0..5i64 {
        sp.write_series("good.a", &[1000 + i], &[i as f32]).unwrap();
    }
    for i in 0..3i64 {
        sp.write_series("bad.typed", &[2000 + i], &[i as f32]).unwrap();
    }
    for i in 0..4i64 {
        sp.write_values("good.b", &[3000 + i], ColumnRef { values: ValuesRef::Int64(&[100 + i]), valid: None })
            .unwrap();
    }
    sp.close().unwrap();

    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp2.stats();
    assert_eq!(st.drained_records, 9);
    assert_eq!(st.rejected_records, 3);
    assert_eq!(st.queued_records, 0);
    sp2.close().unwrap();
    let _ = std::fs::remove_dir_all(&sdir);

    // DropOldest with default compression = -1
    let sdir2 = test_dir("tsdb-rust-spool-drop-cmp");
    let sp3 = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir2)
            .max_bytes(2048)
            .mem_bytes(512)
            .full_policy(FullPolicy::DropOldest)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    let mut rng = 0x1234_5678_9abc_def1u64;
    for i in 0..60i64 {
        let mut ts = Vec::with_capacity(16);
        let mut iv = Vec::with_capacity(16);
        for j in 0..16i64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            ts.push(10_000 + i * 100 + j * 3);
            iv.push(rng as i64);
        }
        sp3.write_values("drop.cmp", &ts, ColumnRef { values: ValuesRef::Int64(&iv), valid: None }).unwrap();
    }
    let st3 = sp3.stats();
    assert!(st3.queued_bytes <= 2048);
    assert!(st3.dropped_records > 0);
    assert_eq!(st3.queued_records + st3.dropped_records, 60);
    let kept = st3.queued_records;
    sp3.close().unwrap();

    let sp4 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir2)
            .max_bytes(2048)
            .mem_bytes(512)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp4.flush(Some(Duration::from_secs(10))).unwrap();
    assert_eq!(sp4.stats().drained_records, kept);
    sp4.close().unwrap();
    let _ = std::fs::remove_dir_all(&sdir2);
}

#[test]
fn corrupt_compressed_payload_valid_crc_skips_only_bad_frame() {
    fn test_crc32c(buf: &[u8]) -> u32 {
        let mut c = 0xffff_ffffu32;
        for &b in buf {
            c ^= u32::from(b);
            for _ in 0..8 {
                c = if c & 1 != 0 { 0x82f6_3b78 ^ (c >> 1) } else { c >> 1 };
            }
        }
        c ^ 0xffff_ffff
    }
    fn corrupt_nth(seg: &std::path::Path, target_idx: usize) {
        let mut raw = std::fs::read(seg).unwrap();
        let mut off = 16usize;
        for idx in 0..=target_idx {
            let plen = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
            if idx == target_idx {
                raw[off + 8 + plen - 1] ^= 0xff;
                raw[off + 8 + plen - 2] ^= 0x55;
                let mut crc_in = Vec::with_capacity(4 + plen);
                crc_in.extend_from_slice(&raw[off..off + 4]);
                crc_in.extend_from_slice(&raw[off + 8..off + 8 + plen]);
                let crc = test_crc32c(&crc_in);
                raw[off + 4..off + 8].copy_from_slice(&crc.to_le_bytes());
                break;
            }
            off += 8 + plen;
        }
        std::fs::write(seg, raw).unwrap();
    }

    let s = Server::start();
    let addr = format!("127.0.0.1:{}", s.port);

    // 3 coalesced FLAG_PACKED frames in ONE segment; corrupt ONLY middle frame 1
    let sdir = test_dir("tsdb-rust-spool-skip-one");
    let sp = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir)
            .mem_bytes(0)
            .segment_bytes(16_384)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    for r in 0..3i64 {
        let ts: Vec<i64> = (0..20).map(|j| 1000 + r * 20 + j).collect();
        let fv: Vec<f32> = (0..20).map(|j| (r * 100 + j) as f32).collect();
        sp.write_series("same.s", &ts, &fv).unwrap();
    }
    sp.close().unwrap();
    corrupt_nth(&sdir.join("seg-0000000000000001.spool"), 1);

    let sp2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .mem_bytes(0)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp2.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp2.stats();
    assert_eq!(st.corrupt_frames, 1);
    assert_eq!(st.dropped_records, 1);
    assert_eq!(st.drained_records, 2);
    assert_eq!(st.queued_records, 0);
    sp2.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("same.s").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len(), 40);
    assert_eq!(pts.ts[0], 1000);
    assert_eq!(pts.ts[39], 1059);
    let _ = std::fs::remove_dir_all(&sdir);

    // Same series name with interleaved path=None and path=Some("/other/vol") in one ring spill
    // must preserve last-write-wins order (final value 3.0, never reordered to 2.0).
    let sdir_lww = test_dir("tsdb-rust-spool-lww-path");
    let sp_lww = Spool::open(
        "127.0.0.1:1",
        SpoolOptions::new(&sdir_lww)
            .mem_bytes(16_384)
            .initial_backoff(Duration::from_secs(5))
            .max_backoff(Duration::from_secs(5)),
    )
    .unwrap();
    sp_lww.write_values_at("lww.path", None, &[100], ColumnRef { values: ValuesRef::Float32(&[1.0]), valid: None }).unwrap();
    sp_lww
        .write_values_at("lww.path", Some("/other/vol"), &[100], ColumnRef { values: ValuesRef::Float32(&[2.0]), valid: None })
        .unwrap();
    sp_lww.write_values_at("lww.path", None, &[100], ColumnRef { values: ValuesRef::Float32(&[3.0]), valid: None }).unwrap();
    for i in 0..10i64 {
        sp_lww.write_series("lww.filler", &[1000 + i], &[i as f32]).unwrap();
    }
    sp_lww.close().unwrap();

    c.series_create_ex("lww.path", ValueType::Float32, None, tsdb_client::SERIES_UNIQUE_TS).unwrap();
    let sp_lww2 = Spool::open(
        &addr,
        SpoolOptions::new(&sdir_lww)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();
    sp_lww2.flush(Some(Duration::from_secs(10))).unwrap();
    assert_eq!(sp_lww2.stats().drained_records, 13);
    sp_lww2.close().unwrap();

    let id = c.series_lookup("lww.path").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.ts, vec![100]);
    assert_eq!(pts.values, vec![3.0]);
    let _ = std::fs::remove_dir_all(&sdir_lww);
}

#[test]
fn close_and_reopen_under_concurrent_process_spawn_never_sees_locked() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let sdir = test_dir("tsdb-rust-spool-fork-lock");
    let stop = Arc::new(AtomicBool::new(false));
    let mut spawners = Vec::new();
    for _ in 0..4 {
        let stop_c = Arc::clone(&stop);
        spawners.push(std::thread::spawn(move || {
            while !stop_c.load(Ordering::Relaxed) {
                let _ = std::process::Command::new("true").status();
            }
        }));
    }
    for _ in 0..100 {
        let sp = Spool::open(
            "127.0.0.1:1",
            SpoolOptions::new(&sdir)
                .initial_backoff(Duration::from_secs(5))
                .max_backoff(Duration::from_secs(5)),
        )
        .unwrap();
        sp.close().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for h in spawners {
        h.join().unwrap();
    }
    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn in_flight_ring_spill_never_duplicates_rows() {
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};

    let s = Server::start();
    let sdir = test_dir("tsdb-rust-spool-inflight-spill");
    let srv_addr = format!("127.0.0.1:{}", s.port);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();

    let in_flight = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));

    let in_flight_p = Arc::clone(&in_flight);
    let release_p = Arc::clone(&release);
    let stop_p = Arc::clone(&stop);
    let proxy = std::thread::spawn(move || {
        let mut delayed = false;
        while !stop_p.load(Ordering::Acquire) {
            let Ok((mut c, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            let _ = c.set_nonblocking(false);
            let Ok(mut b) = TcpStream::connect(&srv_addr) else {
                continue;
            };
            loop {
                let mut hdr = [0u8; 9];
                if c.read_exact(&mut hdr).is_err() {
                    break;
                }
                let flen = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
                let op = hdr[8];
                let mut body = vec![0u8; flen.saturating_sub(5)];
                if !body.is_empty() && c.read_exact(&mut body).is_err() {
                    break;
                }
                if b.write_all(&hdr).is_err() || (!body.is_empty() && b.write_all(&body).is_err()) {
                    break;
                }
                let mut rhdr = [0u8; 9];
                if b.read_exact(&mut rhdr).is_err() {
                    break;
                }
                let rlen = u32::from_le_bytes(rhdr[0..4].try_into().unwrap()) as usize;
                let mut rbody = vec![0u8; rlen.saturating_sub(5)];
                if !rbody.is_empty() && b.read_exact(&mut rbody).is_err() {
                    break;
                }
                if !delayed && (op == 4 || op == 14) {
                    delayed = true;
                    in_flight_p.store(true, Ordering::Release);
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    while !release_p.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                if c.write_all(&rhdr).is_err() || (!rbody.is_empty() && c.write_all(&rbody).is_err()) {
                    break;
                }
            }
        }
    });

    let sp = Spool::open(
        &proxy_addr,
        SpoolOptions::new(&sdir)
            .mem_bytes(512)
            .max_bytes(256 * 1024)
            .compression(3)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();

    // Record 1 enters ring and is sent by drainer; proxy pauses its reply mid-flight.
    let t0 = 1_700_000_000_000i64;
    sp.write_series("inflight.dup", &[t0], &[1.0]).unwrap();
    let wait_end = std::time::Instant::now() + Duration::from_secs(5);
    while !in_flight.load(Ordering::Acquire) && std::time::Instant::now() < wait_end {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(in_flight.load(Ordering::Acquire), "first insert never reached proxy");

    // Overflow mem_bytes (512 B) to force a compressed FLAG_BATCH spill while record 1 is still in flight.
    for i in 1..=40i64 {
        sp.write_series("inflight.dup", &[t0 + i * 1000], &[(i + 1) as f32]).unwrap();
    }
    release.store(true, Ordering::Release);

    sp.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp.stats();
    assert_eq!(st.drained_records, 41);
    assert_eq!(st.queued_records, 0);
    sp.close().unwrap();

    stop.store(true, Ordering::Release);
    let _ = proxy.join();

    let mut c = Client::connect(format!("127.0.0.1:{}", s.port)).unwrap();
    let id = c.series_lookup("inflight.dup").unwrap();
    let pts = c.query_points(id, .., QueryOpts::asc()).unwrap();
    assert_eq!(pts.len(), 41, "in-flight record must not be duplicated when ring spills to FLAG_BATCH");
    assert_eq!(pts.ts, (0..41i64).map(|i| t0 + i * 1000).collect::<Vec<_>>());
    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn invalid_path_permanently_rejected_and_unique_ts_fallback() {
    let s = Server::start();
    let sdir = test_dir("tsdb-rust-spool-invalid-fallback");
    let addr = format!("127.0.0.1:{}", s.port);

    {
        let mut pre = Client::connect(&addr).unwrap();
        pre.series_create_ex("fb.uniq", ValueType::Float32, None, tsdb_client::SERIES_UNIQUE_TS).unwrap();
        pre.series_create("fb.i64", ValueType::Int64, None).unwrap();
    }

    let sp = Spool::open(
        &addr,
        SpoolOptions::new(&sdir)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(80)),
    )
    .unwrap();

    // Relative volume path on a non-existent series returns ERR_INVALID from series_create and ERR_NOTFOUND
    // from fallback lookup: must stay permanent INVALID and reject without blocking subsequent writes.
    sp.write_values_at("fb.nonexistent", Some("relative/bad/path"), &[1000], ColumnRef {
        values: ValuesRef::Float32(&[1.0]),
        valid: None,
    })
    .unwrap();
    // Type mismatch on an existing series must also be permanently rejected.
    sp.write_series("fb.i64", &[1000], &[1.0]).unwrap();
    // Pre-existing UNIQUE_TS series with matching type must succeed via fallback.
    sp.write_series("fb.uniq", &[1000], &[42.0]).unwrap();

    sp.flush(Some(Duration::from_secs(5))).unwrap();
    let st = sp.stats();
    assert_eq!(st.rejected_records, 2);
    assert_eq!(st.drained_records, 1);
    assert_eq!(st.queued_records, 0);
    sp.close().unwrap();

    let mut c = Client::connect(&addr).unwrap();
    let id = c.series_lookup("fb.uniq").unwrap();
    assert_eq!(c.query_points(id, .., QueryOpts::asc()).unwrap().values, vec![42.0]);
    let _ = std::fs::remove_dir_all(&sdir);
}

#[test]
fn connect_failure_spills_as_flag_batch() {
    // Part A: connect failure + close() -> single 10-record FLAG_BATCH frame
    {
        let sdir = test_dir("tsdb-rust-spool-connfail-close");
        let sp = Spool::open(
            "127.0.0.1:1",
            SpoolOptions::new(&sdir)
                .mem_bytes(4096)
                .segment_bytes(16384)
                .initial_backoff(Duration::from_secs(5))
                .max_backoff(Duration::from_secs(5)),
        )
        .unwrap();

        sp.write_series("offline.batch", &[1000], &[0.0]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sp.stats().last_error_code == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_ne!(sp.stats().last_error_code, 0, "drainer never observed connect failure");

        for i in 1..10i64 {
            sp.write_series("offline.batch", &[1000 + i], &[i as f32]).unwrap();
        }
        sp.close().unwrap();

        let data = std::fs::read(sdir.join("seg-0000000000000001.spool")).unwrap();
        assert!(data.len() > 16);
        let mut off = 16usize;
        let mut nframes = 0usize;
        while off < data.len() {
            let plen = u32::from_le_bytes(data[off..off + 4].try_into().unwrap()) as usize;
            let seq = u64::from_le_bytes(data[off + 8..off + 16].try_into().unwrap());
            let flags = data[off + 8 + 9];
            let rc = u32::from_le_bytes(data[off + 8 + 16..off + 8 + 20].try_into().unwrap());
            assert_eq!(flags, 0x04, "expected FLAG_BATCH frame, got flags=0x{flags:02x}");
            assert_eq!(seq, 10);
            assert_eq!(rc, 10);
            nframes += 1;
            off += 8 + plen;
        }
        assert_eq!(nframes, 1);
        assert_eq!(off, data.len());
        let _ = std::fs::remove_dir_all(&sdir);
    }

    // Part B: connect failure + mid-run mem_bytes overflow -> every frame is FLAG_BATCH
    {
        let sdir = test_dir("tsdb-rust-spool-connfail-overflow");
        let sp = Spool::open(
            "127.0.0.1:1",
            SpoolOptions::new(&sdir)
                .mem_bytes(512)
                .segment_bytes(16384)
                .initial_backoff(Duration::from_secs(5))
                .max_backoff(Duration::from_secs(5)),
        )
        .unwrap();

        sp.write_series("offline.overflow", &[1000], &[0.0]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sp.stats().last_error_code == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_ne!(sp.stats().last_error_code, 0, "drainer never observed connect failure");

        for i in 1..21i64 {
            sp.write_series("offline.overflow", &[1000 + i], &[i as f32]).unwrap();
        }
        assert!(sp.stats().disk_bytes > 0, "expected mid-run ring overflow spill before close");
        sp.close().unwrap();

        let data = std::fs::read(sdir.join("seg-0000000000000001.spool")).unwrap();
        assert!(data.len() > 16);
        let mut off = 16usize;
        let mut nframes = 0usize;
        let mut total_orig = 0u64;
        while off < data.len() {
            let plen = u32::from_le_bytes(data[off..off + 4].try_into().unwrap()) as usize;
            let flags = data[off + 8 + 9];
            let rc = u32::from_le_bytes(data[off + 8 + 16..off + 8 + 20].try_into().unwrap());
            // Frame 0 (covering seq 1) must be a multi-record FLAG_BATCH, never a split-off raw seq 1.
            if nframes == 0 {
                assert_eq!(flags, 0x04, "expected FLAG_BATCH head frame, got flags=0x{flags:02x}");
                assert!(rc > 1, "expected multi-record FLAG_BATCH head frame, got rc={rc}");
            }
            total_orig += if (flags & 0x04) != 0 { rc as u64 } else { 1 };
            nframes += 1;
            off += 8 + plen;
        }
        assert!(nframes >= 1);
        assert_eq!(total_orig, 21);
        assert_eq!(off, data.len());
        let _ = std::fs::remove_dir_all(&sdir);
    }
}
