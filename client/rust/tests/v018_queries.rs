// SPDX-License-Identifier: Apache-2.0
//! Protocol version 18: a filter on the value, the first and last value of every bucket, and resampling. The answers of
//! a real tsdbd are compared with what this file computes from the rows, the multi-series calls with the single ones,
//! and a server of version 17 must get none of the new forms.

mod common;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

use common::{Server, T0};
use tsdb_client::{
    Bitmap, Buckets, Client, Column, ColumnRef, Database, Error, Group, MultiOpts, QueryOpts, ResampleMethod,
    ResampleOpts, Result, SeriesId, Status, Unit, ValueFilter, ValueType,
};

const N: i64 = 20_000;
const STEP: i64 = 1_000;

/// Row `i`'s value; every 97th row is null.
fn v(i: i64) -> Option<f64> {
    (i % 97 != 3).then(|| ((i * 37) % 1000) as f64 / 4.0)
}

fn load(c: &mut Client) -> (SeriesId, SeriesId, SeriesId) {
    let ts: Vec<i64> = (0..N).map(|i| T0 + i * STEP).collect();
    let valid: Bitmap = (0..N).map(|i| v(i).is_some()).collect();
    let f = c.series_create("v18.f64", ValueType::Float64, None).unwrap();
    let col = Column::new((0..N).map(|i| v(i).unwrap_or(0.0)).collect::<Vec<f64>>());
    c.insert_series_values(f, &ts, ColumnRef::from(&col).with_validity(&valid)).unwrap();
    // a meter past 2^53, where a double cannot tell neighbours apart
    let m = c.series_create("v18.i64", ValueType::Int64, None).unwrap();
    let col = Column::new((0..N).map(|i| (1i64 << 60) + 3 * i).collect::<Vec<i64>>());
    c.insert_series_values(m, &ts, &col).unwrap();
    let s = c.series_create("v18.state", ValueType::State, None).unwrap();
    let codes = [c.state(s, "on").unwrap(), c.state(s, "off").unwrap()];
    let col = Column::new((0..N).map(|i| codes[(i / 10 % 2) as usize]).collect::<Vec<u32>>());
    c.insert_series_values(s, &ts, &col).unwrap();
    c.flush().unwrap();
    (f, m, s)
}

fn invalid<T: std::fmt::Debug>(r: Result<T>) {
    assert!(matches!(r, Err(Error::Server(Status::Invalid))), "{r:?}");
}

#[test]
fn filters() {
    let srv = Server::start();
    let mut c = srv.client();
    let (f, m, s) = load(&mut c);
    let hot = QueryOpts::asc().filter(ValueFilter::between(200.0, 249.0));
    let want: Vec<(i64, f64)> =
        (0..N).filter_map(|i| v(i).map(|x| (T0 + i * STEP, x))).filter(|p| (200.0..=249.0).contains(&p.1)).collect();
    let rows = c.query_rows(f, .., hot).unwrap();
    let got: Vec<(i64, f64)> = rows.ts.iter().copied().zip(rows.values.iter::<f64>().unwrap().flatten()).collect();
    assert!(!want.is_empty());
    assert_eq!(got, want);
    // newest first, limited: the limit counts matching rows
    let last = c.query_rows(f, .., QueryOpts { filter: hot.filter, ..QueryOpts::desc().limit(3) }).unwrap();
    assert_eq!(last.ts, want.iter().rev().take(3).map(|p| p.0).collect::<Vec<_>>());
    // aggregates of the matching rows, by the fixed, the calendar (a zone: bounds) and the bounds form
    let one = &c.query_agg_ex(f, .., 0, hot).unwrap()[0];
    assert_eq!((one.count, one.sum), (want.len() as u64, want.iter().map(|p| p.1).sum::<f64>()));
    let oslo = Group::new(Unit::Hour).timezone("Europe/Oslo");
    for g in [Group::new(Unit::Hour), oslo] {
        let b = c.query_group(f, .., Some(&g), hot).unwrap();
        assert_eq!(b.iter().map(|b| b.count).sum::<u64>(), want.len() as u64);
        let b = c.query_spread_group(f, .., Some(&g), hot).unwrap();
        assert_eq!(b.iter().map(|b| b.bucket.count).sum::<u64>(), want.len() as u64);
    }
    let b = c.query_bounds(f, .., &[T0, T0 + 5_000_000], hot).unwrap();
    assert_eq!(b[0].count, want.iter().filter(|p| p.0 < T0 + 5_000_000).count() as u64);
    // at most 10 points, all of them matching rows
    let l = c.query_lttb(f, .., 10, hot).unwrap();
    assert_eq!(l.len(), 10);
    assert!(l.ts.iter().all(|t| want.iter().any(|p| p.0 == *t)));
    // int64 bounds are exact where doubles are not
    let x = (1i64 << 60) + 3 * 1234;
    let r = c.query_rows(m, .., QueryOpts::asc().filter(ValueFilter::equals_int(x))).unwrap();
    assert_eq!(r.ts, [T0 + 1234 * STEP]);
    assert!(c.query_rows(m, .., QueryOpts::asc().filter(ValueFilter::equals_int(x + 1))).unwrap().is_empty());
    // a state can only be compared for equality
    let on = c.state_lookup(s, "on").unwrap() as i64;
    let r = c.query_agg_ex(s, .., 0, QueryOpts::asc().filter(ValueFilter::equals_int(on))).unwrap();
    assert_eq!(r[0].count, N as u64 / 2);
    invalid(c.query_agg_ex(s, .., 0, QueryOpts::asc().filter(ValueFilter::between_int(0, on + 1))));
    // where there are no rows too, also in local days, for which the client asks about the rows first
    let none = T0 - 90_000_000_000..T0 - 80_000_000_000;
    let no = QueryOpts::asc().filter(ValueFilter::between_int(0, on + 1));
    for g in [Group::days(), Group::days().timezone("Europe/Oslo")] {
        invalid(c.query_group(s, none.clone(), Some(&g), no));
        invalid(c.query_spread_group(s, none.clone(), Some(&g), no));
        invalid(c.query_first_last_group(s, none.clone(), Some(&g), no));
        let yes = QueryOpts::asc().filter(ValueFilter::equals_int(on));
        assert!(c.query_group(s, none.clone(), Some(&g), yes).unwrap().is_empty());
        // many series in one call: each has the answer of the single call
        let (ids, b, mo) = ([s, f, 0x1_0000_ffff], Buckets::Group(&g), MultiOpts::default());
        let one = c.query_group(ids[2], none.clone(), Some(&g), no);
        let mut r = c.query_buckets_multi(&ids, none.clone(), b, no, mo).unwrap();
        assert_eq!(format!("{:?}", r[2]), format!("{one:?}"));
        assert!(matches!(&r[1], Ok(v) if v.is_empty()), "{:?}", r[1]);
        invalid(r.swap_remove(0));
        invalid(c.query_spread_multi(&ids, none.clone(), b, no, mo).unwrap().swap_remove(0));
        invalid(c.query_first_last_multi(&ids, none.clone(), b, no, mo).unwrap().swap_remove(0));
    }
    invalid(c.query_rows(f, .., QueryOpts::asc().filter(ValueFilter::between(2.0, 1.0))));
    invalid(c.query_rows(f, .., QueryOpts::asc().filter(ValueFilter::at_least(f64::NAN))));
    // the fluent form is the same query
    let p = c.points(f).matching(ValueFilter::between(200.0, 249.0)).execute_rows().unwrap();
    assert_eq!(p.ts, rows.ts);
}

#[test]
fn first_and_last() {
    let srv = Server::start();
    let mut c = srv.client();
    let (f, m, s) = load(&mut c);
    let iv = 60_000;
    let b = c.query_first_last(f, T0.., iv, QueryOpts::asc()).unwrap();
    let plain = c.query_agg_ex(f, T0.., iv, QueryOpts::asc()).unwrap();
    assert_eq!(b.iter().map(|b| b.bucket).collect::<Vec<_>>(), plain);
    for x in &b {
        let known: Vec<(i64, f64)> = (0..N)
            .map(|i| (T0 + i * STEP, v(i)))
            .filter(|p| p.0 >= x.bucket.start && p.0 < x.bucket.start + iv)
            .filter_map(|(t, v)| v.map(|v| (t, v)))
            .collect();
        assert_eq!((x.first_ts, x.first), known[0]);
        assert_eq!((x.last_ts, x.last), *known.last().unwrap());
        assert_eq!(x.delta(), x.last - x.first);
    }
    // a meter's change is exact
    let d = c.query_first_last(m, .., 0, QueryOpts::asc()).unwrap();
    assert_eq!(d[0].exact_delta(), 3 * (N - 1));
    let d = c.query_first_last(s, .., 0, QueryOpts::asc()).unwrap();
    assert!(d[0].first.is_nan());
    assert_eq!(d[0].ifirst, c.state_lookup(s, "on").unwrap() as i64);
    let oslo = Group::new(Unit::Hour).timezone("Europe/Oslo");
    let g = c.query_first_last_group(f, .., Some(&oslo), QueryOpts::asc()).unwrap();
    assert_eq!(g, c.query_first_last_group(f, .., Some(&Group::new(Unit::Hour)), QueryOpts::asc()).unwrap());
    let one = c.query_first_last_bounds(f, .., &[T0], QueryOpts::asc()).unwrap();
    assert_eq!((one[0].first, one[0].last), (g[0].first, g[g.len() - 1].last));
    assert_eq!(c.aggregate(f).every_ms(iv).between_ms(T0, i64::MAX).execute_first_last().unwrap(), b);
    assert!(c.query_first_last(f, .., iv, QueryOpts::asc().limit(0)).unwrap().is_empty());
    invalid(c.query_first_last(f, .., -1, QueryOpts::asc()));
}

#[test]
fn resampling() {
    let srv = Server::start();
    let mut c = srv.client();
    let id = c.series_create("v18.sparse", ValueType::Float64, None).unwrap();
    c.insert_series_values(id, &[T0, T0 + 100, T0 + 1_000], &[0.0f64, 10.0, 100.0][..]).unwrap();
    let grid = |c: &mut Client, o: ResampleOpts| {
        let r = c.query_resample(id, T0 - 50..T0 + 1_100, 50, o).unwrap();
        (r.ts.clone(), r.values.iter::<f64>().unwrap().collect::<Vec<_>>())
    };
    let (ts, p) = grid(&mut c, ResampleOpts::default());
    assert_eq!(ts, (0..23).map(|i| T0 - 50 + i * 50).collect::<Vec<_>>());
    assert_eq!(&p[..5], &[None, Some(0.0), Some(0.0), Some(10.0), Some(10.0)]);
    assert_eq!(p[22], Some(100.0)); // it holds past the last reading
    let (_, l) = grid(&mut c, ResampleOpts::new(ResampleMethod::Linear));
    assert_eq!(&l[..5], &[None, Some(0.0), Some(5.0), Some(10.0), Some(15.0)]);
    assert_eq!(l[22], None);
    // the readings 900 ms apart are not joined
    let (_, g) = grid(&mut c, ResampleOpts::new(ResampleMethod::Linear).max_gap(500));
    assert_eq!((g[3], g[4], g[21]), (Some(10.0), None, Some(100.0)));
    let r = c.query_resample(id, T0..T0 + 1_100, 50, ResampleOpts::default().desc().limit(2)).unwrap();
    assert_eq!(r.ts, [T0 + 1_050, T0 + 1_000]);
    for m in [ResampleMethod::Nearest, ResampleMethod::Pchip, ResampleMethod::Akima] {
        let (_, v) = grid(&mut c, ResampleOpts::new(m));
        assert_eq!((v[1], v[3], v[21]), (Some(0.0), Some(10.0), Some(100.0)), "{m:?}");
    }
    invalid(c.query_resample(id, T0..T0 + 100, -1, ResampleOpts::default()));
    let r = c.query_resample(id, T0..T0 + (1 << 40), 1, ResampleOpts::default());
    assert!(matches!(r, Err(Error::Server(Status::TooManyBuckets))), "{r:?}");
}

#[test]
fn multi_is_the_single_calls() {
    let srv = Server::start();
    let mut c = srv.client();
    let (f, m, s) = load(&mut c);
    let ids = [f, m, s, f, 0x1_0000_ffff];
    let m0 = MultiOpts::default();
    let key = |r: &dyn std::fmt::Debug| format!("{r:?}");
    let flt = QueryOpts::asc().filter(ValueFilter::equals_int(1));
    let oslo = Group::new(Unit::Day).timezone("Europe/Oslo");
    for b in [Buckets::One, Buckets::Every(3_600_000), Buckets::Group(&oslo), Buckets::Bounds(&[T0, T0 + 77_000])] {
        for o in [QueryOpts::asc(), QueryOpts::desc().limit(2), flt] {
            let fl = c.query_first_last_multi(&ids, .., b, o, m0).unwrap();
            let sp = c.query_spread_multi(&ids, .., b, o, m0).unwrap();
            for (i, &id) in ids.iter().enumerate() {
                let (x, y) = match b {
                    Buckets::One => (c.query_first_last(id, .., 0, o), c.query_spread(id, .., 0, o)),
                    Buckets::Every(v) => (c.query_first_last(id, .., v, o), c.query_spread(id, .., v, o)),
                    Buckets::Group(g) => {
                        (c.query_first_last_group(id, .., Some(g), o), c.query_spread_group(id, .., Some(g), o))
                    }
                    Buckets::Bounds(v) => {
                        (c.query_first_last_bounds(id, .., v, o), c.query_spread_bounds(id, .., v, o))
                    }
                    _ => unreachable!(),
                };
                assert_eq!(key(&fl[i]), key(&x), "series {i} {b:?} {o:?}");
                assert_eq!(key(&sp[i]), key(&y), "series {i} {b:?} {o:?}");
            }
        }
    }
    let rows = c.query_rows_multi(&ids, .., flt, m0).unwrap();
    let lttb = c.query_lttb_multi(&ids, .., 5, flt, m0).unwrap();
    for (i, &id) in ids.iter().enumerate() {
        assert_eq!(key(&rows[i]), key(&c.query_rows(id, .., flt)));
        assert_eq!(key(&lttb[i]), key(&c.query_lttb(id, .., 5, flt)));
    }
    for method in [ResampleMethod::Previous, ResampleMethod::Linear, ResampleMethod::Akima] {
        let o = ResampleOpts::new(method).max_gap(5_000).limit(500);
        let r = c.query_resample_multi(&ids, T0 + 300..T0 + 900_000, 700, o, m0).unwrap();
        for (i, &id) in ids.iter().enumerate() {
            let one = Database::query_resample(&mut c, id, T0 + 300..T0 + 900_000, 700, o);
            assert_eq!(key(&r[i]), key(&one), "series {i} {method:?}");
        }
    }
}

/// A server of version 17 that answers HELLO and nothing else: a call that sent it anything would hang or fail
/// differently.
#[test]
fn an_older_server_gets_none_of_it() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let h = thread::spawn(move || {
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
    let mut c = Client::connect(&addr).unwrap();
    let (id, m) = (1 << 32, MultiOpts::default());
    let f = QueryOpts::asc().filter(ValueFilter::at_least(1.0));
    let oslo = Group::new(Unit::Day).timezone("Europe/Oslo");
    invalid(c.query_points(id, .., f));
    invalid(c.query_rows(id, .., f));
    invalid(c.query_lttb(id, .., 10, f));
    invalid(c.query_agg_ex(id, .., 0, f));
    invalid(c.query_group(id, .., Some(&oslo), f));
    invalid(c.query_bounds(id, .., &[1], f));
    invalid(c.query_first_last(id, .., 0, QueryOpts::asc()));
    invalid(c.query_first_last_group(id, .., Some(&oslo), QueryOpts::asc()));
    invalid(c.query_first_last_bounds(id, .., &[1], QueryOpts::asc()));
    invalid(c.query_resample(id, 0..10, 1, ResampleOpts::default()));
    invalid(c.query_rows_multi(&[id], .., f, m));
    invalid(c.query_buckets_multi(&[id], .., Buckets::Group(&oslo), f, m));
    invalid(c.query_first_last_multi(&[id], .., Buckets::One, QueryOpts::asc(), m));
    invalid(c.query_resample_multi(&[id], 0..10, 1, ResampleOpts::default(), m));
    drop(c);
    assert!(h.join().unwrap().is_empty(), "something was sent to the older server");
}
