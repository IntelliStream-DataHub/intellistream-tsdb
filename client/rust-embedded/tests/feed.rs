// SPDX-License-Identifier: AGPL-3.0-only
//! The change feed of the embedded database: on and off, every kind of write with its values, positions across a
//! reopen, the callback form, and the errors.

mod common;

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tsdb_client::{
    Bitmap, Column, ColumnRef, Error, FeedChange, FeedCursor, FeedOpts, FeedOrigin, SERIES_UNIQUE_TS, Selector, Status,
    ValueType,
};
use tsdb_embedded::{Db, FeedKeep, Options};

const T0: i64 = 1_699_999_980_000;
const SOON: Duration = Duration::from_secs(30);

/// A scratch directory, removed at the end of the test.
struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn oldest() -> FeedOpts<'static> {
    FeedOpts { from_oldest: true, ..FeedOpts::default() }
}

#[test]
fn writes_arrive_and_positions_survive_a_reopen() {
    let dir = Dir(common::test_dir("tsdb-emb-feed"));
    let opts = Options { wal_max_batch_rows: 1000, ..Options::default() };
    let db = Db::open(&dir.0, &opts).unwrap();
    // without a feed the volume ends at once
    let mut f = db.feed_open(&oldest()).unwrap();
    let ev = f.next(SOON).unwrap().unwrap();
    assert!(matches!(ev.change, FeedChange::End(Status::Invalid)));
    assert!(matches!(f.next(SOON), Err(Error::Server(Status::Invalid))));
    drop(f);
    assert!(!db.feed_info().unwrap()[0].on);

    db.feed_enable(FeedKeep { retention_s: 3600, ..FeedKeep::default() }).unwrap();
    let info = db.feed_info().unwrap();
    assert!(info[0].on && info[0].retention_s == 3600 && info[0].min_free_pct == 10);
    let a = db.series_create("a", ValueType::Float64, None).unwrap();
    let b = db.series_create("b", ValueType::Bool, None).unwrap();
    let valid: Bitmap = [true, false].into_iter().collect();
    let col = Column::new(vec![1.5f64, 0.0]);
    db.insert_series_values(a, &[T0, T0 + 1], ColumnRef::from(&col).with_validity(&valid)).unwrap();
    db.insert_series_values(b, &[T0], &Column::new(vec![true])).unwrap();
    let ts: Vec<i64> = (0..20_000).map(|i| T0 + 100 + i).collect();
    db.insert_series_values(a, &ts, &Column::new(ts.iter().map(|t| *t as f64).collect::<Vec<_>>())).unwrap();

    let mut f = db.feed_open(&oldest()).unwrap();
    assert_eq!(f.positions().len(), 1); // before the first event
    {
        let ev = f.next(SOON).unwrap().unwrap();
        let FeedChange::Rows { origin: FeedOrigin::Wal, ts, values } = ev.change else { panic!("{ev:?}") };
        assert_eq!((ev.name, ev.series, ts), ("a", a, &[T0, T0 + 1][..]));
        assert_eq!(values.to_options::<f64>().unwrap(), [Some(1.5), None]);
    }
    let at = {
        let ev = f.next(SOON).unwrap().unwrap();
        let FeedChange::Rows { values, .. } = ev.change else { panic!("{ev:?}") };
        assert_eq!((ev.name, values.as_slice::<bool>().unwrap()), ("b", &[true][..]));
        ev.cursor
    };
    assert_eq!(f.positions(), [at]);
    drop(f);
    db.close().unwrap();

    // the position holds in the next process
    let db = Db::open(&dir.0, &opts).unwrap();
    db.delete_range(a, T0..T0 + 1).unwrap();
    db.set_retention(b, 0).unwrap();
    let end = db.feed_info().unwrap()[0].last_event;
    let (mut rows, mut kinds, mut told) = (Vec::new(), Vec::new(), Vec::new());
    let at = [FeedCursor::from_bytes(at.to_bytes())];
    db.feed(&FeedOpts { cursors: &at, ..FeedOpts::default() }, |ev| {
        match ev.change {
            FeedChange::Rows { origin, ts, values } => {
                assert_eq!(origin, FeedOrigin::Bulk);
                assert!(ts.iter().zip(values.as_slice::<f64>().unwrap()).all(|(t, v)| *t as f64 == *v));
                rows.extend_from_slice(ts);
                assert_eq!(ev.completes_group(), rows.len() == 20_000);
            }
            FeedChange::Delete { start, end, .. } => kinds.push((ev.name.to_string(), start, end)),
            FeedChange::Position => told.push(ev.cursor),
            _ => {}
        }
        if ev.cursor.event >= end { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .unwrap();
    assert_eq!(rows, ts);
    assert_eq!(kinds, [("a".to_string(), T0, T0 + 1)]);
    assert_eq!(told.first(), Some(&at[0])); // where it goes on from, first of all

    // a selection, and a position of another history
    let sel = [Selector::Name("b".into())];
    let mut f = db.feed_open(&FeedOpts { selectors: Some(&sel), ..oldest() }).unwrap();
    assert_eq!(f.next(SOON).unwrap().unwrap().name, "b");
    drop(f);
    let bad = [FeedCursor { feed_id: at[0].feed_id ^ 1, ..at[0] }];
    let mut f = db.feed_open(&FeedOpts { cursors: &bad, ..FeedOpts::default() }).unwrap();
    assert!(matches!(f.next(SOON).unwrap().unwrap().change, FeedChange::End(Status::FeedReset)));
    drop(f);
    let nul = [Selector::Name("a\0b".into())];
    assert!(matches!(db.feed_open(&FeedOpts { selectors: Some(&nul), ..oldest() }), Err(Error::InvalidArgument(_))));
    db.feed_disable().unwrap();
    assert!(!db.feed_info().unwrap()[0].on);
}

#[test]
fn a_reader_on_another_thread_sees_live_writes() {
    let dir = Dir(common::test_dir("tsdb-emb-feedlive"));
    let db = Db::open(&dir.0, &Options { fsync: false, ..Options::default() }).unwrap();
    db.feed_enable(FeedKeep::default()).unwrap();
    let id = db.series("x").unwrap();
    std::thread::scope(|s| {
        let mut f = db.feed_open(&oldest()).unwrap();
        let r = s.spawn(move || {
            let mut got = Vec::new();
            while got.len() < 200 {
                let ev = f.next(SOON).unwrap().expect("an event within 30 s");
                if let FeedChange::Rows { ts, .. } = ev.change {
                    got.extend_from_slice(ts);
                }
            }
            got
        });
        for i in 0..200 {
            db.insert_series(id, &[T0 + i], &[i as f32]).unwrap();
        }
        assert_eq!(r.join().unwrap(), (0..200).map(|i| T0 + i).collect::<Vec<_>>());
    });
}

/// Every volume's position comes first of all, and again when it moved, also while another volume never pauses: a quiet
/// volume whose position was never told could not go on after a restart, and what is written to it meanwhile is lost to
/// the reader or ends with `FeedGone`.
#[test]
fn a_quiet_volume_is_told_beside_a_busy_one() {
    let dir = Dir(common::test_dir("tsdb-emb-feedvol"));
    let second = Dir(common::test_dir("tsdb-emb-feedvol2"));
    let path = second.0.to_str().unwrap();
    let db = Db::open(&dir.0, &Options { create_volumes: true, fsync: false, ..Options::default() }).unwrap();
    let busy = db.series("busy").unwrap();
    let quiet = db.series_at("quiet", path).unwrap();
    let left_out = db.series_at("left-out", path).unwrap();
    db.feed_enable(FeedKeep::default()).unwrap();
    db.insert_series(quiet, &[T0], &[0.0]).unwrap(); // before the feed began: never delivered

    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        // never a second without an event, which is when a loop that only looks at a quiet moment would tell
        s.spawn(|| {
            for i in 0.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                db.insert_series(busy, &[T0 + i], &[0.0]).unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        let _stop = StopOnDrop(&stop); // also when an assertion fails: the scope waits for the writer

        let ids = [busy, quiet];
        let mut stored: HashMap<u32, FeedCursor> = HashMap::new();
        let mut seen = Vec::new(); // the busy volume's rows, over both runs
        let (mut n, mut first, mut moved, start) = (0, Vec::new(), false, Instant::now());
        db.feed(&FeedOpts { ids: Some(&ids), ..FeedOpts::default() }, |ev| {
            match ev.change {
                FeedChange::Position if n < 2 => first.push(ev.cursor.volume),
                FeedChange::Position => moved |= ev.cursor.volume == 1 && ev.cursor != stored[&1],
                FeedChange::Rows { ts, .. } if ev.series == busy => seen.extend_from_slice(ts),
                ref ch => panic!("{ch:?}"),
            }
            stored.insert(ev.cursor.volume, ev.cursor);
            n += 1;
            if n == 2 {
                db.insert_series(left_out, &[T0], &[0.0]).unwrap(); // moves the quiet volume, without an event
            }
            if moved || start.elapsed() > SOON { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        })
        .unwrap();
        assert_eq!(first, [0, 1], "not the positions of both volumes first of all");
        assert!(moved, "no position of the quiet volume in {SOON:?} and {n} events");

        // what is written while nobody reads comes from the stored positions, and what was before them does not
        db.insert_series(quiet, &[T0 + 1], &[1.0]).unwrap();
        let cursors: Vec<_> = stored.into_values().collect();
        let mut got = None;
        db.feed(&FeedOpts { ids: Some(&ids), cursors: &cursors, ..FeedOpts::default() }, |ev| {
            match ev.change {
                FeedChange::Position => {}
                FeedChange::Rows { ts, .. } if ev.series == busy => seen.extend_from_slice(ts),
                FeedChange::Rows { ts, .. } => got = Some((ev.series, ts.to_vec())),
                ref ch => panic!("{ch:?}"),
            }
            if got.is_some() || start.elapsed() > 2 * SOON { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        })
        .unwrap();
        assert_eq!(got, Some((quiet, vec![T0 + 1])));
        assert!(seen.windows(2).all(|w| w[1] == w[0] + 1), "a gap or a repeat in the busy volume's rows");
    });
}

/// The position that comes once a second can come in the middle of a large insert: a reader that applies whole groups
/// must not take it for the end of one.
#[test]
fn a_position_inside_a_large_insert_does_not_complete_it() {
    let dir = Dir(common::test_dir("tsdb-emb-feedgroup"));
    let db = Db::open(&dir.0, &Options { fsync: false, ..Options::default() }).unwrap();
    db.feed_enable(FeedKeep::default()).unwrap();
    let id = db.series("big").unwrap();
    let ts: Vec<i64> = (0..100_000).map(|i| T0 + i).collect();
    db.insert_series(id, &ts, &vec![0.0; ts.len()]).unwrap();
    let (mut rows, mut inside) = (0, 0);
    db.feed(&oldest(), |ev| {
        match ev.change {
            FeedChange::Rows { ts, .. } => {
                rows += ts.len();
                assert_eq!(ev.completes_group(), rows == 100_000);
                std::thread::sleep(Duration::from_millis(150)); // more than a second for its 13 events
            }
            FeedChange::Position if rows > 0 && rows < 100_000 => {
                assert!(!ev.completes_group(), "{ev:?} after {rows} rows");
                inside += 1;
            }
            FeedChange::Position => assert!(ev.completes_group()),
            ref ch => panic!("{ch:?}"),
        }
        if rows == 100_000 { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .unwrap();
    assert!(inside > 0);
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// An event says what its series is, which decides how a copy applies it: replace, add, or add up.
#[test]
fn events_carry_the_series_flags() {
    let dir = Dir(common::test_dir("tsdb-emb-feedflags"));
    let db = Db::open(&dir.0, &Options { fsync: false, ..Options::default() }).unwrap();
    db.feed_enable(FeedKeep::default()).unwrap();
    let u = db.series_create_unique("f.unique", ValueType::Float64, None).unwrap();
    let d = db.series_create("f.default", ValueType::Float64, None).unwrap();
    let n = db.counter_create("f.counter", None).unwrap();
    for id in [u, d] {
        db.insert_series_values(id, &[T0], &Column::new(vec![1.0f64])).unwrap();
        db.delete_range(id, T0..T0 + 1).unwrap();
    }
    db.counter_add(n, T0, 5).unwrap();
    let mut got = Vec::new();
    db.feed(&oldest(), |ev| {
        match ev.change {
            FeedChange::Position => assert_eq!(ev.series_flags, 0),
            FeedChange::Rows { .. } => got.push((ev.series, "rows", ev.series_flags)),
            FeedChange::Delete { .. } => got.push((ev.series, "delete", ev.series_flags)),
            ref ch => panic!("{ch:?}"),
        }
        if ev.series == n { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .unwrap();
    let fl = SERIES_UNIQUE_TS;
    assert_eq!(got, [(u, "rows", fl), (u, "delete", fl), (d, "rows", 0), (d, "delete", 0), (n, "rows", 0)]);
}

/// A list that came out empty is a mistake of the caller, not a wish for everything.
#[test]
fn an_empty_list_is_refused() {
    let dir = Dir(common::test_dir("tsdb-emb-feedempty"));
    let db = Db::open(&dir.0, &Options { fsync: false, ..Options::default() }).unwrap();
    db.feed_enable(FeedKeep::default()).unwrap();
    let id = db.series("x").unwrap();
    let all = FeedOpts::default();
    for o in [
        FeedOpts { ids: Some(&[]), ..all },
        FeedOpts { selectors: Some(&[]), ..all },
        FeedOpts { volumes: Some(&[]), ..all },
        FeedOpts { ids: Some(&[id]), selectors: Some(&[]), ..all },
    ] {
        assert!(matches!(db.feed_open(&o), Err(Error::InvalidArgument(_))), "{o:?}");
        assert!(matches!(db.feed(&o, |ev| panic!("{ev:?}")), Err(Error::InvalidArgument(_))), "{o:?}");
    }
    drop(db.feed_open(&FeedOpts { ids: Some(&[id]), volumes: Some(&[0]), ..all }).unwrap());
}
