// SPDX-License-Identifier: Apache-2.0
//! Tests for client-side deadband (including store-on-change) and swinging-door filters.

mod common;

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use tsdb_client::{
    Column, ConnectOptions, FilterConfig, FullPolicy, LOSSY_F_DEADBAND, LOSSY_F_SWINGDOOR, LossyMode, QueryOpts,
    QueryStats, Rights, Selector, SeriesFilter, Spool, SpoolOptions, ValueType,
};

// ------------------------------------------------------------------ minimal JSON parser for canonical vectors

struct JsonParser<'a> {
    s: &'a [u8],
    i: usize,
}

#[derive(Debug, Clone)]
enum JsonVal {
    Null,
    Num(String),
    Str(String),
    Arr(Vec<JsonVal>),
    Obj(Vec<(String, JsonVal)>),
}

impl JsonVal {
    fn as_str(&self) -> &str {
        match self {
            JsonVal::Str(s) => s,
            _ => panic!("expected string, got {self:?}"),
        }
    }
    fn as_i64(&self) -> i64 {
        match self {
            JsonVal::Num(n) => n.parse().expect("valid i64"),
            _ => panic!("expected i64, got {self:?}"),
        }
    }
    fn as_opt_f64(&self) -> Option<f64> {
        match self {
            JsonVal::Null => None,
            JsonVal::Num(n) => Some(n.parse().expect("valid f64")),
            _ => panic!("expected number or null, got {self:?}"),
        }
    }
    fn as_arr(&self) -> &[JsonVal] {
        match self {
            JsonVal::Arr(a) => a,
            _ => panic!("expected array, got {self:?}"),
        }
    }
    fn get(&self, key: &str) -> &JsonVal {
        match self {
            JsonVal::Obj(entries) => &entries.iter().find(|(k, _)| k == key).expect("missing key").1,
            _ => panic!("expected object, got {self:?}"),
        }
    }
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.i < self.s.len() && self.s[self.i].is_ascii_whitespace() {
            self.i += 1;
        }
    }
    fn parse(&mut self) -> JsonVal {
        self.skip_ws();
        match self.s[self.i] {
            b'{' => {
                self.i += 1;
                let mut entries = Vec::new();
                self.skip_ws();
                if self.s[self.i] == b'}' {
                    self.i += 1;
                    return JsonVal::Obj(entries);
                }
                loop {
                    self.skip_ws();
                    let k = self.parse_str();
                    self.skip_ws();
                    assert_eq!(self.s[self.i], b':');
                    self.i += 1;
                    let v = self.parse();
                    entries.push((k, v));
                    self.skip_ws();
                    if self.s[self.i] == b',' {
                        self.i += 1;
                        continue;
                    }
                    assert_eq!(self.s[self.i], b'}');
                    self.i += 1;
                    break;
                }
                JsonVal::Obj(entries)
            }
            b'[' => {
                self.i += 1;
                let mut arr = Vec::new();
                self.skip_ws();
                if self.s[self.i] == b']' {
                    self.i += 1;
                    return JsonVal::Arr(arr);
                }
                loop {
                    arr.push(self.parse());
                    self.skip_ws();
                    if self.s[self.i] == b',' {
                        self.i += 1;
                        continue;
                    }
                    assert_eq!(self.s[self.i], b']');
                    self.i += 1;
                    break;
                }
                JsonVal::Arr(arr)
            }
            b'"' => JsonVal::Str(self.parse_str()),
            b'n' => {
                assert_eq!(&self.s[self.i..self.i + 4], b"null");
                self.i += 4;
                JsonVal::Null
            }
            _ => {
                let start = self.i;
                while self.i < self.s.len()
                    && matches!(self.s[self.i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    self.i += 1;
                }
                let raw = std::str::from_utf8(&self.s[start..self.i]).unwrap().to_owned();
                JsonVal::Num(raw)
            }
        }
    }
    fn parse_str(&mut self) -> String {
        assert_eq!(self.s[self.i], b'"');
        self.i += 1;
        let start = self.i;
        while self.s[self.i] != b'"' {
            assert_ne!(self.s[self.i], b'\\', "unexpected escape in vector JSON");
            self.i += 1;
        }
        let s = std::str::from_utf8(&self.s[start..self.i]).unwrap().to_owned();
        self.i += 1;
        s
    }
}

fn assert_opt_f64_bits_eq(got: Option<f64>, exp: Option<f64>, ctx: &str) {
    match (got, exp) {
        (None, None) => {}
        (Some(a), Some(b)) => assert_eq!(
            a.to_bits(),
            b.to_bits(),
            "{ctx}: bit mismatch got={a:?} (0x{:016x}) exp={b:?} (0x{:016x})",
            a.to_bits(),
            b.to_bits()
        ),
        _ => panic!("{ctx}: got={got:?} exp={exp:?}"),
    }
}

// ------------------------------------------------------------------ 1. canonical vectors

#[test]
fn canonical_vectors_exact_match() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/data/lossy_filter_vectors.json");
    let text = fs::read_to_string(&path).expect("read canonical vectors json");
    let root = JsonParser { s: text.as_bytes(), i: 0 }.parse();
    let vectors = root.get("vectors").as_arr();
    assert_eq!(vectors.len(), 10, "expected 10 canonical vectors");

    for vec_obj in vectors {
        let name = vec_obj.get("name").as_str();
        let mode = vec_obj.get("mode").as_str();
        let band = vec_obj.get("band").as_opt_f64().unwrap();
        let max_gap_ms = vec_obj.get("max_gap_ms").as_i64();

        let cfg = match mode {
            "deadband" => FilterConfig::deadband(band, max_gap_ms).unwrap(),
            "swingdoor" => FilterConfig::swing_door(band, max_gap_ms).unwrap(),
            other => panic!("unknown mode {other}"),
        };

        let input = vec_obj.get("input").as_arr();
        let expected = vec_obj.get("expected").as_arr();

        let mut flt = SeriesFilter::new(cfg);
        let mut got = Vec::new();
        for pt in input {
            let ts = pt.get("ts").as_i64();
            let val = pt.get("val").as_opt_f64();
            got.extend(flt.push(ts, val));
        }
        if let Some((t, v)) = flt.flush() {
            got.push((t, Some(v)));
        }

        assert_eq!(got.len(), expected.len(), "vector {name}: length mismatch got={got:?} exp={expected:?}");
        for (idx, (&(gt, gv), exp_pt)) in got.iter().zip(expected.iter()).enumerate() {
            let et = exp_pt.get("ts").as_i64();
            let ev = exp_pt.get("val").as_opt_f64();
            assert_eq!(gt, et, "vector {name}[{idx}]: ts mismatch");
            assert_opt_f64_bits_eq(gv, ev, &format!("vector {name}[{idx}]"));
        }

        let st = flt.stats();
        assert_eq!(st.input, input.len() as u64, "vector {name}: stats.input");
        assert_eq!(st.kept, expected.len() as u64, "vector {name}: stats.kept");
        assert_eq!(st.kept + st.dropped, st.input, "vector {name}: kept + dropped == input");
    }
}

// ------------------------------------------------------------------ 2. reconstruction & TWA property tests

fn step_twa(pts: &[(i64, f64)]) -> f64 {
    let mut area = 0.0;
    let total = (pts.last().unwrap().0 - pts[0].0) as f64;
    for w in pts.windows(2) {
        area += w[0].1 * (w[1].0 - w[0].0) as f64;
    }
    area / total
}

fn linear_twa(pts: &[(i64, f64)]) -> f64 {
    let mut area = 0.0;
    let total = (pts.last().unwrap().0 - pts[0].0) as f64;
    for w in pts.windows(2) {
        area += 0.5 * (w[0].1 + w[1].1) * (w[1].0 - w[0].0) as f64;
    }
    area / total
}

fn sample_signals() -> Vec<(&'static str, Vec<(i64, f64)>)> {
    let mut prng: u64 = 0x1234_5678_9abc_def0;
    let mut next_u = || {
        prng ^= prng << 13;
        prng ^= prng >> 7;
        prng ^= prng << 17;
        prng
    };
    let mut rand_walk = Vec::with_capacity(200);
    let mut cur = 50.0;
    for i in 0..200 {
        let delta = ((next_u() % 1000) as f64 / 500.0 - 1.0) * 1.5;
        cur += delta;
        rand_walk.push((i * 1000, cur));
    }

    vec![
        ("sine", (0..200).map(|i| (i * 500, 100.0 + 20.0 * (i as f64 * 0.11).sin())).collect()),
        (
            "ramp_with_knees",
            (0..200)
                .map(|i| {
                    let x = i as f64;
                    let v = if i < 60 { x * 0.5 } else if i < 130 { 30.0 + (x - 60.0) * -0.2 } else { 16.0 };
                    (i * 1000, v)
                })
                .collect(),
        ),
        ("random_walk", rand_walk),
    ]
}

#[test]
fn deadband_property_point_and_twa_bounds() {
    for (sig_name, pts) in sample_signals() {
        for &band in &[0.0, 0.05, 0.5, 2.0] {
            for &max_gap in &[0i64, 5000] {
                let ts: Vec<i64> = pts.iter().map(|p| p.0).collect();
                let vals: Vec<f64> = pts.iter().map(|p| p.1).collect();
                let mut flt = SeriesFilter::new(FilterConfig::deadband(band, max_gap).unwrap());
                let (kts, kvals) = flt.filter_f64(&ts, &vals).unwrap();
                let kept: Vec<(i64, f64)> = kts.into_iter().zip(kvals).collect();

                // Every raw sample stays within ±band of the held anchor value.
                let mut ki = 0usize;
                for &(t, v) in &pts {
                    while ki + 1 < kept.len() && kept[ki + 1].0 <= t {
                        ki += 1;
                    }
                    let err = (v - kept[ki].1).abs();
                    assert!(
                        err <= band + 1e-12,
                        "deadband {sig_name} band={band} gap={max_gap} t={t}: err={err} > band"
                    );
                }

                // Extend kept series to the final timestamp with held last value for fair TWA span.
                let mut kept_ext = kept.clone();
                let last_ts = pts.last().unwrap().0;
                if kept_ext.last().unwrap().0 < last_ts {
                    kept_ext.push((last_ts, kept_ext.last().unwrap().1));
                }
                let twa_err = (step_twa(&pts) - step_twa(&kept_ext)).abs();
                assert!(
                    twa_err <= band + 1e-9,
                    "deadband TWA {sig_name} band={band} gap={max_gap}: err={twa_err} > band"
                );
            }
        }
    }
}

#[test]
fn swingdoor_property_point_and_twa_bounds() {
    for (sig_name, pts) in sample_signals() {
        for &band in &[0.0, 0.05, 0.5, 2.0] {
            for &max_gap in &[0i64, 5000] {
                let ts: Vec<i64> = pts.iter().map(|p| p.0).collect();
                let vals: Vec<f64> = pts.iter().map(|p| p.1).collect();
                let mut flt = SeriesFilter::new(FilterConfig::swing_door(band, max_gap).unwrap());
                let (mut kts, mut kvals) = flt.filter_f64(&ts, &vals).unwrap();
                if let Some((t, v)) = flt.flush() {
                    kts.push(t);
                    kvals.push(v);
                }
                let kept: Vec<(i64, f64)> = kts.into_iter().zip(kvals).collect();
                assert_eq!(kept.first().unwrap().0, pts.first().unwrap().0);
                assert_eq!(kept.last().unwrap().0, pts.last().unwrap().0);

                // Every raw sample stays within ±band of linear interpolation between adjacent kept anchors.
                let mut ki = 0usize;
                for &(t, v) in &pts {
                    while ki + 1 < kept.len() && kept[ki + 1].0 < t {
                        ki += 1;
                    }
                    let interp = if kept[ki].0 == t {
                        kept[ki].1
                    } else {
                        let (t0, v0) = kept[ki];
                        let (t1, v1) = kept[ki + 1];
                        v0 + (v1 - v0) * ((t - t0) as f64 / (t1 - t0) as f64)
                    };
                    let err = (v - interp).abs();
                    assert!(
                        err <= band + 1e-9,
                        "swingdoor {sig_name} band={band} gap={max_gap} t={t}: err={err} > band"
                    );
                }

                let twa_err = (linear_twa(&pts) - linear_twa(&kept)).abs();
                assert!(
                    twa_err <= band + 1e-9,
                    "swingdoor TWA {sig_name} band={band} gap={max_gap}: err={twa_err} > band"
                );
            }
        }
    }
}

#[test]
fn query_stats_lossy_warning_text() {
    let exact = QueryStats::default();
    assert_eq!(exact.lossy_warning(), None);

    let db = QueryStats { lossy_flags: LOSSY_F_DEADBAND, ..Default::default() };
    let w_db = db.lossy_warning().expect("deadband warning");
    assert!(w_db.contains("deadband") && w_db.contains("TWA"), "{w_db}");

    let sd = QueryStats { lossy_flags: LOSSY_F_SWINGDOOR, ..Default::default() };
    let w_sd = sd.lossy_warning().expect("swingdoor warning");
    assert!(w_sd.contains("swinging-door") && w_sd.contains("TWA"), "{w_sd}");

    let both = QueryStats { lossy_flags: LOSSY_F_DEADBAND | LOSSY_F_SWINGDOOR, ..Default::default() };
    let w_both = both.lossy_warning().expect("combined warning");
    assert!(w_both.contains("deadband") && w_both.contains("swinging-door") && w_both.contains("TWA"), "{w_both}");
}

// ------------------------------------------------------------------ 3. end-to-end against tsdbd

#[test]
fn end_to_end_client_and_spool_filters() {
    let srv = common::Server::start();
    let mut c = srv.client();

    // Exact series has no warning.
    let exact_id = c.series_create("sensor.exact", ValueType::Float64, None).unwrap();
    c.insert_series_values(exact_id, &[1000, 2000], &Column::new(vec![1.0f64, 2.0])).unwrap();
    let _ = c.query_rows(exact_id, .., QueryOpts::asc()).unwrap();
    assert_eq!(c.last_query_stats().unwrap().lossy_warning(), None);

    // Deadband series created via create_series_filtered + insert_series_filtered.
    let db_cfg = FilterConfig::deadband(0.5, 0).unwrap();
    let db_id = c.create_series_filtered("sensor.db", ValueType::Float64, None, 0, &db_cfg).unwrap();
    let mut db_flt = SeriesFilter::new(db_cfg);
    let ts = [1000i64, 2000, 3000, 4000, 5000];
    let vals = [10.0f64, 10.2, 10.5, 10.6, 10.6];
    let col = Column::new(vals.to_vec());
    let written = c.insert_series_filtered(db_id, &mut db_flt, &ts, &col, false).unwrap();
    assert_eq!(written, 2); // 1000:10.0 and 4000:10.6
    let rows = c.query_rows(db_id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![1000, 4000]);
    assert_eq!(rows.values.to_options::<f64>().unwrap(), vec![Some(10.0), Some(10.6)]);
    let st = c.last_query_stats().unwrap();
    assert_ne!(st.lossy_flags & LOSSY_F_DEADBAND, 0);
    assert!(st.lossy_warning().unwrap().contains("deadband"));
    let meta = c.series_lossy(db_id).unwrap();
    assert_eq!(meta.mode, LossyMode::Deadband);
    assert_eq!(meta.band, 0.5);

    // declare_filter on existing float32 series + swinging-door insert_series_filtered with flush.
    let sd_id = c.series_create("sensor.sd", ValueType::Float32, None).unwrap();
    let sd_cfg = FilterConfig::swing_door(0.0, 0).unwrap();
    let _ = c.declare_filter(sd_id, &sd_cfg).unwrap();
    let mut sd_flt = SeriesFilter::new(sd_cfg);
    let ramp_ts = [1000i64, 2000, 3000, 4000, 5000];
    let ramp_vals = [10.0f32, 12.0, 14.0, 16.0, 18.0];
    let w1 = c.insert_series_filtered(sd_id, &mut sd_flt, &ramp_ts[..4], &ramp_vals[..4], false).unwrap();
    assert_eq!(w1, 1); // only anchor emitted; 4000 pending
    let w2 = c.insert_series_filtered(sd_id, &mut sd_flt, &ramp_ts[4..], &ramp_vals[4..], true).unwrap();
    assert_eq!(w2, 1); // flush emits 5000:18.0
    let rows = c.query_rows(sd_id, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![1000, 5000]);
    assert_eq!(rows.values.to_options::<f32>().unwrap(), vec![Some(10.0), Some(18.0)]);
    let st = c.last_query_stats().unwrap();
    assert_ne!(st.lossy_flags & LOSSY_F_SWINGDOOR, 0);
    assert!(st.lossy_warning().unwrap().contains("swinging-door"));

    // Spool::set_filter filters writes, flushes pending points, and declares the filter on connect.
    let spool_dir = common::test_dir("filter-spool");
    let opts = SpoolOptions::new(&spool_dir)
        .initial_backoff(Duration::from_millis(20))
        .max_backoff(Duration::from_millis(100));
    let spool = Spool::open(&format!("127.0.0.1:{}", srv.port), opts).unwrap();
    let sp_cfg = FilterConfig::swing_door(0.0, 0).unwrap();
    spool.set_filter("spool.sd", Some(sp_cfg)).unwrap();
    spool.write_series("spool.sd", &[1000, 2000, 3000, 4000], &[1.0, 2.0, 3.0, 4.0]).unwrap();
    spool.flush(Some(Duration::from_secs(10))).unwrap();
    spool.close().unwrap();

    let sp_id = c.series_lookup("spool.sd").unwrap();
    let sp_meta = c.series_lossy(sp_id).unwrap();
    assert_eq!(sp_meta.mode, LossyMode::SwingDoor);
    assert_eq!(sp_meta.band, 0.0);
    let sp_rows = c.query_rows(sp_id, .., QueryOpts::asc()).unwrap();
    assert_eq!(sp_rows.ts, vec![1000, 4000]);
    assert_eq!(sp_rows.values.to_options::<f32>().unwrap(), vec![Some(1.0), Some(4.0)]);
    let sp_st = c.last_query_stats().unwrap();
    assert_ne!(sp_st.lossy_flags & LOSSY_F_SWINGDOOR, 0);
    assert!(sp_st.lossy_warning().is_some());

    // Spool::set_filter + close() without explicit flush() still persists pending point.
    let spool_dir2 = common::test_dir("filter-spool-close");
    {
        let sp = Spool::open(
            &format!("127.0.0.1:{}", srv.port),
            SpoolOptions::new(&spool_dir2)
                .initial_backoff(Duration::from_millis(20))
                .max_backoff(Duration::from_millis(100)),
        )
        .unwrap();
        sp.set_filter("spool.close_sd", Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
        sp.write_series("spool.close_sd", &[1000, 2000, 3000], &[5.0, 10.0, 15.0]).unwrap();
        sp.close().unwrap();
    }
    {
        let sp = Spool::open(
            &format!("127.0.0.1:{}", srv.port),
            SpoolOptions::new(&spool_dir2)
                .initial_backoff(Duration::from_millis(20))
                .max_backoff(Duration::from_millis(100)),
        )
        .unwrap();
        sp.set_filter("spool.close_sd", Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
        sp.flush(Some(Duration::from_secs(10))).unwrap();
        sp.close().unwrap();
    }
    let sp2_id = c.series_lookup("spool.close_sd").unwrap();
    let sp2_meta = c.series_lossy(sp2_id).unwrap();
    assert_eq!(sp2_meta.mode, LossyMode::SwingDoor);
    assert_eq!(sp2_meta.band, 0.0);
    let sp2_rows = c.query_rows(sp2_id, .., QueryOpts::asc()).unwrap();
    assert_eq!(sp2_rows.ts, vec![1000, 3000]);
    assert_eq!(sp2_rows.values.to_options::<f32>().unwrap(), vec![Some(5.0), Some(15.0)]);

    let _ = fs::remove_dir_all(&spool_dir);
    let _ = fs::remove_dir_all(&spool_dir2);
}

#[test]
fn failed_insert_does_not_commit_filter_state() {
    let srv = common::Server::start();
    let mut c = srv.client();
    let sid = c.series_create("retry.sd", ValueType::Float64, None).unwrap();
    let mut flt = SeriesFilter::new(FilterConfig::swing_door(0.0, 0).unwrap());

    // Batch 1 succeeds: emits t=0, holds t=2000 as pending.
    let c1 = Column::new(vec![0.0f64, 1.0, 2.0]);
    assert_eq!(c.insert_series_filtered(sid, &mut flt, &[0, 1000, 2000], &c1, false).unwrap(), 1);
    let stats_after_b1 = flt.stats();

    // Batch 2 targets a bogus series id so the insert fails; filter state must stay unchanged.
    let c2 = Column::new(vec![10.0f64]);
    let err = c.insert_series_filtered(999_999, &mut flt, &[3000], &c2, true);
    assert!(err.is_err());
    assert_eq!(flt.stats(), stats_after_b1);

    // Retrying batch 2 against the real series emits both the pending t=2000 and t=3000.
    let written = c.insert_series_filtered(sid, &mut flt, &[3000], &c2, true).unwrap();
    assert_eq!(written, 2);
    let rows = c.query_rows(sid, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![0, 2000, 3000]);
    assert_eq!(rows.values.to_options::<f64>().unwrap(), vec![Some(0.0), Some(2.0), Some(10.0)]);
}

#[test]
fn extreme_timestamps_do_not_overflow_swingdoor() {
    let mut flt = SeriesFilter::new(FilterConfig::swing_door(0.5, 0).unwrap());
    let t0 = i64::MIN / 2;
    let t1 = i64::MAX / 2;
    let mut out = flt.push(t0, Some(0.0));
    out.extend(flt.push(0, Some(1.0)));
    out.extend(flt.push(t1, Some(2.0)));
    if let Some((t, v)) = flt.flush() {
        out.push((t, Some(v)));
    }
    assert_eq!(out.first().unwrap().0, t0);
    assert_eq!(out.last().unwrap().0, t1);
}

#[test]
fn spool_block_flush_timeout_and_close_without_eviction() {
    // Pick an unreachable local port by binding and dropping a listener.
    let dead_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = common::test_dir("filter-spool-block");
    let sp = Spool::open(
        &format!("127.0.0.1:{dead_port}"),
        SpoolOptions::new(&dir)
            .max_bytes(256)
            .mem_bytes(256)
            .full_policy(FullPolicy::Block)
            .compression(0)
            .initial_backoff(Duration::from_millis(50))
            .max_backoff(Duration::from_millis(100)),
    )
    .unwrap();
    sp.set_filter("blk.sd", Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
    // Write 1 emits anchor (fits in 256 B) and holds 2000 as pending.
    sp.write_series("blk.sd", &[1000, 2000], &[1.0, 2.0]).unwrap();
    // Fill remaining space with an unrelated small write so the pending frame cannot fit.
    let mut filled = 0usize;
    for i in 0..10 {
        let mut s = String::from("pad");
        s.push_str(&i.to_string());
        if sp.stats().queued_bytes + 80 > 256 {
            break;
        }
        sp.write_series(&s, &[1000], &[0.0]).unwrap();
        filled += 1;
    }
    assert!(filled >= 1);

    // flush(Some(timeout)) must time out instead of blocking forever.
    let t0 = std::time::Instant::now();
    let res = sp.flush(Some(Duration::from_millis(120)));
    assert!(matches!(res, Err(tsdb_client::Error::Io(_))), "expected TimedOut, got {res:?}");
    assert!(t0.elapsed() < Duration::from_secs(3));

    // close() on a full Block spool must NOT evict accepted records.
    sp.close().unwrap();
    let st = sp.stats();
    assert_eq!(st.dropped_records, 0, "Block close() must never evict accepted records");
    assert_eq!(st.queued_records, (1 + filled + 1) as u64, "all accepted records + flushed pending point persisted");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn spool_clear_filter_retains_declaration_for_queued_frames() {
    let srv = common::Server::start();
    let dir = common::test_dir("filter-spool-clear");
    let mut c = srv.client();
    let sp = Spool::open(
        &srv.addr(),
        SpoolOptions::new(&dir).initial_backoff(Duration::from_millis(20)).max_backoff(Duration::from_millis(50)),
    )
    .unwrap();
    sp.set_filter("clear.sd", Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
    sp.write_series("clear.sd", &[1000, 2000, 3000], &[1.0, 2.0, 3.0]).unwrap();
    // Clearing flushes pending (3000, 3.0) and retains declaration in memory for queued frames.
    // (Deterministic retention without a live server is also checked in spool unit tests.)
    sp.set_filter("clear.sd", None).unwrap();
    sp.flush(Some(Duration::from_secs(10))).unwrap();
    sp.close().unwrap();

    let sid = c.series_lookup("clear.sd").unwrap();
    let meta = c.series_lossy(sid).unwrap();
    assert_eq!(meta.mode, LossyMode::SwingDoor);
    let rows = c.query_rows(sid, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![1000, 3000]);
    assert_eq!(rows.values.to_options::<f32>().unwrap(), vec![Some(1.0), Some(3.0)]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn spool_flush_multiple_pending_series_individually() {
    let srv = common::Server::start();
    let dir = common::test_dir("filter-spool-multi-pending");
    let sp = Spool::open(
        &srv.addr(),
        SpoolOptions::new(&dir)
            .max_bytes(512)
            .mem_bytes(0)
            .full_policy(FullPolicy::Block)
            .compression(0)
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(50)),
    )
    .unwrap();
    for i in 0..8 {
        let name = format!("mp.s{i}");
        sp.set_filter(&name, Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
        sp.write_series(&name, &[1000, 2000], &[1.0, 2.0]).unwrap();
    }
    sp.flush(Some(Duration::from_secs(10))).unwrap();
    sp.close().unwrap();

    let mut c = srv.client();
    for i in 0..8 {
        let name = format!("mp.s{i}");
        let sid = c.series_lookup(&name).unwrap();
        assert_eq!(c.series_lossy(sid).unwrap().mode, LossyMode::SwingDoor);
        let rows = c.query_rows(sid, .., QueryOpts::asc()).unwrap();
        assert_eq!(rows.ts, vec![1000, 2000]);
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn spool_denied_declaration_delivers_rows_without_dropping() {
    let seed = std::process::id();
    let root_pw: String = (0u32..16)
        .map(|i| (b'a' + ((seed.wrapping_add(i * 7)) % 26) as u8) as char)
        .collect();
    let writer_pw: String = (0u32..16)
        .map(|i| (b'a' + ((seed.wrapping_add(i * 11 + 3)) % 26) as u8) as char)
        .collect();
    let mut srv = common::Server::start_auth(&root_pw);
    {
        let mut root = tsdb_client::Client::connect_opts(
            srv.addr(),
            &ConnectOptions::new().user("root").password(&root_pw),
        )
        .unwrap();
        // Writer has read+insert+create, but NO retention right (required by SERIES_CREATE_LOSSY / SET_LOSSY).
        root.user_create("writer", &writer_pw, false, None).unwrap();
        root.grant(
            "writer",
            &Selector::All,
            Rights::READ | Rights::INSERT | Rights::CREATE,
        )
        .unwrap();
    }

    let dir = common::test_dir("filter-spool-denied");
    let sp = Spool::open(
        &srv.addr(),
        SpoolOptions::new(&dir)
            .connect(ConnectOptions::new().user("writer").password(&writer_pw))
            .initial_backoff(Duration::from_millis(20))
            .max_backoff(Duration::from_millis(100)),
    )
    .unwrap();
    sp.set_filter("denied.sd", Some(FilterConfig::swing_door(0.0, 0).unwrap())).unwrap();
    sp.write_series("denied.sd", &[1000, 2000, 3000], &[1.0, 2.0, 3.0]).unwrap();
    sp.flush(Some(Duration::from_secs(10))).unwrap();
    let st = sp.stats();
    assert_eq!(st.rejected_records, 0, "denied declaration must not discard rows");
    assert_eq!(st.queued_records, 0);
    assert_ne!(st.last_error_code, 0, "denied declaration should be surfaced in stats.last_error_code");
    sp.close().unwrap();

    let mut root = tsdb_client::Client::connect_opts(
        srv.addr(),
        &ConnectOptions::new().user("root").password(&root_pw),
    )
    .unwrap();
    let sid = root.series_lookup("denied.sd").unwrap();
    let rows = root.query_rows(sid, .., QueryOpts::asc()).unwrap();
    assert_eq!(rows.ts, vec![1000, 3000]);
    assert_eq!(rows.values.to_options::<f32>().unwrap(), vec![Some(1.0), Some(3.0)]);
    let _ = srv.stop();
    let _ = fs::remove_dir_all(&dir);
}
