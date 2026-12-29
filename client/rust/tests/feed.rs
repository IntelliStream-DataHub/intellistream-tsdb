// SPDX-License-Identifier: Apache-2.0
//! The change feed (protocol version 18) against a real tsdbd: every kind of write arrives in order and with its
//! values, a stored position goes on where it was, a selection and the rights hold, a break stops the stream and leaves
//! the connection usable, and a server of version 17 gets no request.

mod common;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::ops::ControlFlow;
use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use common::{Server, T0, test_dir, tsdbd};
use tsdb_client::{
    Bitmap, Client, Column, ColumnRef, ConnectOptions, Error, FeedChange, FeedCursor, FeedOpts, FeedOrigin, Native,
    ReconnectOptions, Rights, SERIES_UNIQUE_TS, Selector, Status, ValueType,
};

/// A server on a database whose feed was turned on by the CLI, as an operator does.
fn feed_server(root_pw: Option<&str>) -> Server {
    let dir = test_dir("tsdb-rust-feed");
    if let Some(pw) = root_pw {
        common::user_cli(&dir, Some(pw), &["add", "root", "--superuser"]);
    }
    let out = Command::new(tsdbd().with_file_name("tsdb")).arg(&dir).args(["feed", "enable"]).output().unwrap();
    assert!(out.status.success(), "feed enable: {}", String::from_utf8_lossy(&out.stderr));
    Server::spawn(dir, root_pw.is_some())
}

/// Everything an event says, owned.
#[derive(Debug, Clone, PartialEq)]
enum Got {
    Rows(String, FeedOrigin, Vec<i64>, Vec<Option<String>>),
    Delete(String, FeedOrigin, i64, i64),
    Retention(String, i64),
    Drop(i64),
}

/// The values as text, exact for every type; `None` is null.
fn text(c: &Column) -> Vec<Option<String>> {
    fn of<T: Native + std::fmt::Debug>(c: &Column) -> Option<Vec<Option<String>>> {
        Some(c.iter::<T>()?.map(|v| v.map(|v| format!("{v:?}"))).collect())
    }
    of::<f32>(c).or_else(|| of::<f64>(c)).or_else(|| of::<i64>(c)).unwrap()
}

/// Reads until `n` changes came (positions do not count); the changes and the position behind each.
fn take(c: &mut Client, opts: &FeedOpts<'_>, n: usize) -> Vec<(Got, FeedCursor)> {
    let mut out = Vec::new();
    c.feed(opts, |ev| {
        let name = ev.name.to_string();
        let g = match ev.change {
            FeedChange::Rows { origin, ts, values } => {
                assert_eq!(ts.len(), values.len());
                Got::Rows(name, origin, ts.to_vec(), text(values))
            }
            FeedChange::Delete { origin, start, end } => Got::Delete(name, origin, start, end),
            FeedChange::Retention { limit_ms } => Got::Retention(name, limit_ms),
            FeedChange::Drop { end } => Got::Drop(end),
            FeedChange::Position => return ControlFlow::Continue(()),
            ref e => panic!("{e:?}"),
        };
        out.push((g, ev.cursor));
        if out.len() == n { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .unwrap();
    out
}

#[test]
fn every_kind_of_write_and_going_on() {
    let srv = feed_server(None);
    let mut w = srv.client();
    let a = w.series_create("feed.a", ValueType::Float64, None).unwrap();
    let b = w.series_create("feed.b", ValueType::Int64, None).unwrap();
    // a small write with a null among its values, one of another type, a large one, a delete, a replace, a limit
    let valid: Bitmap = [true, false, true].into_iter().collect();
    let col = Column::new(vec![1.5f64, 0.0, -2.5]);
    w.insert_series_values(a, &[T0, T0 + 1, T0 + 2], ColumnRef::from(&col).with_validity(&valid)).unwrap();
    w.insert_series_values(b, &[T0], &Column::new(vec![(1i64 << 60) + 1])).unwrap();
    let ts: Vec<i64> = (0..200_000).map(|i| T0 + 10_000 + i).collect();
    w.insert_series_values(b, &ts, &Column::new(ts.clone())).unwrap();
    w.delete_range(a, T0..T0 + 1).unwrap();
    w.replace_range(a, T0 + 1..T0 + 3, &[T0 + 1], &Column::new(vec![7.0f64])).unwrap();
    w.set_retention(b, 400 * 86_400_000).unwrap();

    let all = FeedOpts { from_oldest: true, ..FeedOpts::default() };
    let mut c = srv.client();
    let first = take(&mut c, &all, 2);
    assert_eq!(
        first[0].0,
        Got::Rows(
            "feed.a".into(),
            FeedOrigin::Wal,
            vec![T0, T0 + 1, T0 + 2],
            vec![Some("1.5".into()), None, Some("-2.5".into())]
        )
    );
    assert_eq!(
        first[1].0,
        Got::Rows("feed.b".into(), FeedOrigin::Wal, vec![T0], vec![Some("1152921504606846977".into())])
    );
    // the connection is usable after the break, and a stored position goes on right behind it
    assert_eq!(c.series_lookup("feed.b").unwrap(), b);
    let at = [FeedCursor::from_bytes(first[1].1.to_bytes())];
    let (mut large, mut rest) = (Vec::new(), Vec::new());
    let mut complete = false;
    c.feed(&FeedOpts { cursors: &at, ..FeedOpts::default() }, |ev| {
        match ev.change {
            FeedChange::Rows { origin: FeedOrigin::Bulk, ts, values } => {
                assert!(!complete, "rows after the last event of the group");
                assert!(values.as_slice::<i64>() == Some(ts));
                large.extend_from_slice(ts);
                complete = ev.completes_group();
            }
            FeedChange::Position => {}
            ch => rest.push(format!("{} {ch:?}", ev.name)),
        }
        if matches!(ev.change, FeedChange::Retention { .. }) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .unwrap();
    assert!(complete && large == ts, "complete {complete}, {} rows of {}, others {rest:.300?}", large.len(), ts.len());
    assert_eq!(rest.len(), 4, "{rest:?}");
    assert_eq!(rest[0], format!("feed.a Delete {{ origin: Delete, start: {T0}, end: {} }}", T0 + 1));
    assert_eq!(rest[1], format!("feed.a Delete {{ origin: Replace, start: {}, end: {} }}", T0 + 1, T0 + 3));
    assert!(rest[2].starts_with("feed.a Rows { origin: Replace") && rest[2].contains("7.0"), "{}", rest[2]);
    assert_eq!(rest[3], format!("feed.b Retention {{ limit_ms: {} }}", 400i64 * 86_400_000));

    // a selection by name, by id and by volume
    let sel = [Selector::Prefix("feed.a".into())];
    let got = take(&mut c, &FeedOpts { selectors: Some(&sel), from_oldest: true, ..FeedOpts::default() }, 4);
    assert!(got.iter().all(|g| matches!(&g.0, Got::Rows(n, ..) | Got::Delete(n, ..) if n == "feed.a")), "{got:?}");
    let got = take(&mut c, &FeedOpts { ids: Some(&[b]), volumes: Some(&[0]), ..all }, 1);
    assert!(matches!(&got[0].0, Got::Rows(n, _, _, v) if n == "feed.b" && v.len() == 1));

    let info = c.feed_info().unwrap();
    assert_eq!((info.len(), info[0].volume, info[0].on), (1, 0, true));
    assert_eq!((info[0].retention_s, info[0].max_bytes, info[0].min_free_pct), (86_400, 64 << 30, 10));
    assert_eq!(info[0].feed_id, at[0].feed_id);
    assert!(info[0].last_event >= at[0].event);
}

#[test]
fn live_and_the_server_stops() {
    let mut srv = feed_server(None);
    let (addr, (tx, rx)) = (srv.addr(), mpsc::channel());
    let reader = thread::spawn(move || {
        let mut c = Client::connect(addr).unwrap();
        c.feed(&FeedOpts::default(), |ev| {
            match ev.change {
                FeedChange::Position => tx.send(None).unwrap(),
                FeedChange::Rows { ts, .. } => tx.send(Some(ts[0])).unwrap(),
                ref ch => panic!("{ch:?}"),
            }
            ControlFlow::Continue(())
        })
    });
    let wait = Duration::from_secs(60);
    // the first position says that the stream has begun: what is written from here on arrives
    assert_eq!(rx.recv_timeout(wait).unwrap(), None);
    let mut w = srv.client();
    let id = w.series("feed.live").unwrap();
    for i in 0..5 {
        w.insert_series(id, &[T0 + i], &[1.0]).unwrap();
        let got = loop {
            if let Some(t) = rx.recv_timeout(wait).unwrap() {
                break t;
            }
        };
        assert_eq!(got, T0 + i);
    }
    drop(w);
    assert!(srv.stop().success());
    // a stopping server says so, or its socket closed first; never Ok, and never a silent new subscription
    match reader.join().unwrap() {
        Err(Error::Server(Status::Unavailable) | Error::Io(_)) => {}
        r => panic!("{r:?}"),
    }
}

#[test]
fn rights_and_refusals() {
    let seed = std::process::id();
    let root_pw: String = (0u32..16)
        .map(|i| (b'a' + ((seed.wrapping_add(i * 7)) % 26) as u8) as char)
        .collect();
    let eve_pw: String = (0u32..16)
        .map(|i| (b'a' + ((seed.wrapping_add(i * 11 + 3)) % 26) as u8) as char)
        .collect();
    let srv = feed_server(Some(&root_pw));
    let as_user =
        |u: &str, pw: &str| Client::connect_opts(srv.addr(), &tsdb_client::ConnectOptions::new().user(u).password(pw));
    let mut root = as_user("root", &root_pw).unwrap();
    let mine = root.series("mine.x").unwrap();
    let other = root.series("other.x").unwrap();
    root.user_create("eve", &eve_pw, false, None).unwrap();
    root.grant("eve", &Selector::Prefix("mine.".into()), Rights::READ).unwrap();
    root.insert_series(other, &[T0], &[1.0]).unwrap();
    root.insert_series(mine, &[T0], &[2.0]).unwrap();
    let mut eve = as_user("eve", &eve_pw).unwrap();
    let got = take(&mut eve, &FeedOpts { from_oldest: true, ..FeedOpts::default() }, 1);
    assert!(matches!(&got[0].0, Got::Rows(n, ..) if n == "mine.x"), "{got:?}");

    // a position of another history, and one that is of no volume read
    let bad = FeedCursor { feed_id: got[0].1.feed_id ^ 1, ..got[0].1 };
    let mut ends = Vec::new();
    let r = root.feed(&FeedOpts { cursors: &[bad], ..FeedOpts::default() }, |ev| {
        if let FeedChange::End(s) = ev.change {
            ends.push(s);
        }
        ControlFlow::Continue(())
    });
    assert!(matches!(r, Err(Error::Server(Status::FeedReset))), "{r:?}");
    assert_eq!(ends, [Status::FeedReset]);
    let r = root.feed(&FeedOpts { cursors: &[got[0].1], volumes: Some(&[7]), ..FeedOpts::default() }, |_| {
        ControlFlow::Break(())
    });
    assert!(matches!(r, Err(Error::Server(Status::Invalid | Status::NotFound))), "{r:?}");
    let long = [Selector::Name("x".repeat(1025))];
    let r = root.feed(&FeedOpts { selectors: Some(&long), ..FeedOpts::default() }, |_| ControlFlow::Break(()));
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    root.series_lookup("mine.x").unwrap(); // the connection lived through all of it

    // no feed on this one
    let plain = Server::start();
    let mut c = plain.client();
    let r = c.feed(&FeedOpts::default(), |_| ControlFlow::Continue(()));
    assert!(matches!(r, Err(Error::Server(Status::Invalid))), "{r:?}");
    assert!(!c.feed_info().unwrap()[0].on);
}

/// An event says what its series is, which decides how a copy applies it: replace, add, or add up.
#[test]
fn events_carry_the_series_flags() {
    let srv = feed_server(None);
    let mut c = srv.client();
    let u = c.series_create_unique("f.unique", ValueType::Float64, None).unwrap();
    let d = c.series_create("f.default", ValueType::Float64, None).unwrap();
    let n = c.counter_create("f.counter", None).unwrap();
    for id in [u, d] {
        c.insert_series_values(id, &[T0], &Column::new(vec![1.0f64])).unwrap();
        c.insert_series_values(id, &[T0], &Column::new(vec![2.0f64])).unwrap();
        c.delete_range(id, T0..T0 + 1).unwrap();
    }
    c.set_retention(u, 400 * 86_400_000).unwrap();
    c.counter_add(n, T0, 5).unwrap();
    let (mut got, mut first) = (Vec::new(), None);
    c.feed(&FeedOpts { from_oldest: true, ..FeedOpts::default() }, |ev| {
        first.get_or_insert(matches!(ev.change, FeedChange::Position));
        let kind = match ev.change {
            FeedChange::Rows { values, .. } => {
                assert_eq!(values.value_type() == ValueType::Counter, ev.series == n);
                "rows"
            }
            FeedChange::Delete { .. } => "delete",
            FeedChange::Retention { .. } => "retention",
            FeedChange::Position => {
                assert_eq!((ev.series, ev.series_flags), (0, 0));
                return ControlFlow::Continue(());
            }
            ref ch => panic!("{ch:?}"),
        };
        got.push((ev.series, kind, ev.series_flags));
        if ev.series == n { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .unwrap();
    assert_eq!(first, Some(true), "the positions come before anything else");
    let of = |id, fl| [(id, "rows", fl), (id, "rows", fl), (id, "delete", fl)];
    let mut want = [of(u, SERIES_UNIQUE_TS), of(d, 0)].concat();
    want.extend([(u, "retention", SERIES_UNIQUE_TS), (n, "rows", 0)]);
    assert_eq!(got, want);
    for id in [u, d, n] {
        assert_eq!(c.series_flags(id).unwrap(), if id == u { SERIES_UNIQUE_TS } else { 0 });
    }
}

/// A list that came out empty is a mistake of the caller, not a wish for everything.
#[test]
fn an_empty_list_is_refused() {
    let srv = feed_server(None);
    let mut c = srv.client();
    let id = c.series("x").unwrap();
    let all = FeedOpts::default();
    let names = [Selector::Name("x".into())];
    for o in [
        FeedOpts { ids: Some(&[]), ..all },
        FeedOpts { selectors: Some(&[]), ..all },
        FeedOpts { volumes: Some(&[]), ..all },
        FeedOpts { ids: Some(&[id]), selectors: Some(&[]), ..all },
        FeedOpts { ids: Some(&[]), selectors: Some(&names), ..all },
    ] {
        let r = c.feed(&o, |ev| panic!("{ev:?}"));
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{o:?}: {r:?}");
    }
    c.feed(&FeedOpts { ids: Some(&[id]), selectors: Some(&names), volumes: Some(&[0]), ..all }, |_| {
        ControlFlow::Break(())
    })
    .unwrap();
}

/// A connection lost before the call is made again, as for every other call; one lost during the feed ends it, because
/// only the caller knows the position to go on from.
#[test]
fn feed_reconnects_before_and_never_during() {
    let srv = feed_server(None);
    let lose = |c: &mut Client| {
        // nothing is written, so the server says nothing for 5 s after the first positions
        c.set_timeout(Some(Duration::from_millis(500))).unwrap();
        let mut n = 0;
        let r = c.feed(&FeedOpts::default(), |_| {
            n += 1;
            ControlFlow::Continue(())
        });
        assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
        assert!(n <= 1 && c.is_broken(), "{n} positions of one volume: it subscribed again by itself");
        c.set_timeout(Some(Duration::from_secs(60))).unwrap();
    };
    let opts = ConnectOptions::new().reconnect(ReconnectOptions::enabled());
    let mut c = Client::connect_addr(&srv.addr(), &opts).unwrap();
    lose(&mut c);
    c.feed(&FeedOpts::default(), |_| ControlFlow::Break(())).unwrap();
    lose(&mut c);
    c.series("x").unwrap();

    let mut plain = srv.client();
    lose(&mut plain);
    let r = plain.feed(&FeedOpts::default(), |_| ControlFlow::Break(()));
    assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
}

/// A server that says it speaks version 17 must not get either op.
#[test]
fn an_older_server_is_not_asked() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let srv = thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let mut b = [0u8; 9 + 20];
        s.read_exact(&mut b).unwrap();
        let mut r = 17u32.to_le_bytes().to_vec();
        r.extend_from_slice(&b[4..8]);
        r.push(0);
        r.extend_from_slice(&0i32.to_le_bytes());
        r.extend_from_slice(&17u32.to_le_bytes());
        r.extend_from_slice(&[0; 4]);
        s.write_all(&r).unwrap();
        let mut rest = Vec::new();
        s.read_to_end(&mut rest).unwrap();
        rest
    });
    let mut c = Client::connect(&*addr).unwrap();
    let r = c.feed(&FeedOpts::default(), |_| ControlFlow::Continue(()));
    assert!(matches!(r, Err(Error::Server(Status::Invalid))), "{r:?}");
    assert!(matches!(c.feed_info(), Err(Error::Server(Status::Invalid))));
    drop(c);
    assert_eq!(srv.join().unwrap(), Vec::<u8>::new());
}

#[test]
fn durable_slot_round_trip() {
    let srv = feed_server(None);
    let mut w = srv.client();
    let s = w.series_create("slot.x", ValueType::Float64, None).unwrap();
    w.insert_series_values(s, &[T0], &Column::new(vec![1.0f64])).unwrap();

    let mut c = srv.client();
    let spec = tsdb_client::FeedSlotSpec {
        name: "rust-slot",
        owner: None,
        volumes: None,
        max_age_s: 3600,
        max_bytes: 16 << 20,
    };
    let start = c.feed_slot_create(&spec, tsdb_client::FEED_SLOT_ALL_VOLUMES).unwrap();
    assert_eq!(start.len(), 1);
    assert_eq!(c.feed_slot_list().unwrap().len(), 1);

    w.insert_series_values(s, &[T0 + 1000], &Column::new(vec![2.0f64])).unwrap();
    let mut got = Vec::new();
    c.feed_slot("rust-slot", &FeedOpts::default(), |ev| {
        if let FeedChange::Rows { ts, .. } = ev.change {
            got.push((ts[0], ev.cursor));
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })
    .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, T0 + 1000);
    c.feed_advance("rust-slot", &[got[0].1], 0).unwrap();

    w.insert_series_values(s, &[T0 + 2000], &Column::new(vec![3.0f64])).unwrap();
    let mut got2 = Vec::new();
    c.feed_slot("rust-slot", &FeedOpts::default(), |ev| {
        if let FeedChange::Rows { ts, .. } = ev.change {
            got2.push(ts[0]);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })
    .unwrap();
    assert_eq!(got2, vec![T0 + 2000]);

    c.feed_slot_drop("rust-slot").unwrap();
    assert!(c.feed_slot_list().unwrap().is_empty());
}
