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
    assert!(st.disk_segments >= 2);
    assert_eq!(st.mem_bytes, 0);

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
