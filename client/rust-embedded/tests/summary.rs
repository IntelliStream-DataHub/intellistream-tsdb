// SPDX-License-Identifier: AGPL-3.0-only
//! Tests for Phase D age-based summary policies, rules, approximate queries, and summary stats on embedded Db.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use tsdb_client::{
    Buckets, Column, Error, LOSSY_RULE_ALL_VOLUMES, LOSSY_RULE_EXISTING, LossySelector, MultiOpts, QueryOpts, Status,
    TwaOpts, ValueType,
};
use tsdb_embedded::{
    Db, EmbeddedSummaryPolicy as SummaryPolicy, Options, TSDB_LOSSY_F_SUMMARY, TSDB_LOSSY_F_SUMMARY_APPROX,
    TSDB_SUMMARY_MAX_INTERVAL_MS, TSDB_SUMMARY_MIN_HORIZON_MS, TSDB_SUMMARY_MIN_INTERVAL_MS,
};

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!("tsdb-emb-sum-{name}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&p);
    p
}

#[test]
fn embedded_summary_policy_rules_approx_and_stats() {
    assert_eq!(TSDB_SUMMARY_MIN_HORIZON_MS, 3 * 86_400_000);
    assert_eq!(TSDB_SUMMARY_MIN_INTERVAL_MS, 60_000);
    assert_eq!(TSDB_SUMMARY_MAX_INTERVAL_MS, 86_400_000);

    let dir = temp_dir("basic");
    let db = Db::open(&dir, &Options { fsync: false, merge_threads: 0, ..Default::default() }).unwrap();

    let iv: i64 = 5 * 60_000;
    let t_old: i64 = 1_577_836_800_000;
    let s = db.series_create("plant.sum_f64", ValueType::Float64, None).unwrap();
    assert_eq!(db.series_summary(s).unwrap(), SummaryPolicy::disabled());

    let ts: Vec<i64> = (0..10).map(|i| t_old + (i / 5) * iv + (i % 5) * 60_000).collect();
    let vals: Vec<f64> = (1..=10).map(|i| i as f64).collect();
    db.insert_series_values(s, &ts, &Column::new(vals)).unwrap();
    db.flush().unwrap();

    let pol = SummaryPolicy::new(TSDB_SUMMARY_MIN_HORIZON_MS, iv);
    db.series_set_summary(s, &pol).unwrap();
    assert_eq!(db.series_summary(s).unwrap(), pol);

    // Late write below horizon returns TSDB_ERR_SUMMARIZED (-20).
    let err = db.insert_series_values(s, &[t_old + 123_000], &Column::new(vec![99.0f64])).unwrap_err();
    assert!(matches!(err, Error::Server(Status::Summarized)), "expected Summarized, got {err:?}");
    assert_eq!(err.code(), -20);

    // Aligned query succeeds and populates QueryStats summary fields.
    let bk = db.query_agg_ex(s, t_old..t_old + 2 * iv, iv, QueryOpts::asc()).unwrap();
    assert_eq!(bk.len(), 2);
    assert_eq!(bk[0].count, 5);
    assert_eq!(bk[1].count, 5);
    let qs = db.last_query_stats();
    assert_ne!(qs.lossy_flags & TSDB_LOSSY_F_SUMMARY, 0);
    assert_eq!(qs.lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX, 0);
    assert_eq!(qs.rows_from_summary, 10);
    assert_eq!(qs.granules_from_summary, 2);

    // Unaligned query refused without approximate, succeeds with approximate.
    assert!(matches!(
        db.query_agg_ex(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc()),
        Err(Error::Server(Status::Invalid))
    ));
    let bk_a = db.query_agg_ex(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc().approximate(true)).unwrap();
    assert!(bk_a.len() >= 2);
    let qs_a = db.last_query_stats();
    assert_eq!(
        qs_a.lossy_flags & (TSDB_LOSSY_F_SUMMARY | TSDB_LOSSY_F_SUMMARY_APPROX),
        TSDB_LOSSY_F_SUMMARY | TSDB_LOSSY_F_SUMMARY_APPROX
    );
    assert_eq!(qs_a.rows_from_summary, 10);

    // TWA unaligned refused without approximate, succeeds with approximate.
    assert!(matches!(
        db.query_twa(s, t_old..t_old + 2 * iv, 60_000, TwaOpts::step()),
        Err(Error::Server(Status::Invalid))
    ));
    let tb = db.query_twa(s, t_old..t_old + 2 * iv, 60_000, TwaOpts::step().approximate(true)).unwrap();
    assert!(!tb.is_empty());
    assert_ne!(db.last_query_stats().lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX, 0);

    // Multi-series query with approximate.
    let mr = db
        .query_buckets_multi(
            &[s],
            t_old..t_old + 2 * iv,
            Buckets::Every(60_000),
            QueryOpts::asc().approximate(true),
            MultiOpts::default(),
        )
        .unwrap();
    assert!(!mr[0].as_ref().unwrap().is_empty());

    // Summary rules add/list/apply/drop.
    let rid = db
        .summary_rule_add(0, &LossySelector::Prefix("sumrule.".into()), &pol, LOSSY_RULE_EXISTING)
        .unwrap();
    assert!(rid >= 1);
    let rules = db.summary_rule_list(LOSSY_RULE_ALL_VOLUMES).unwrap();
    assert!(rules.iter().any(|r| r.id == rid && r.policy == pol && r.flags == LOSSY_RULE_EXISTING));

    let s2 = db.series_create("sumrule.temp", ValueType::Float64, None).unwrap();
    assert_eq!(db.series_summary(s2).unwrap(), pol);

    db.summary_rule_drop(0, rid).unwrap();
    assert!(!db.summary_rule_list(0).unwrap().iter().any(|r| r.id == rid));

    db.series_set_summary(s, &SummaryPolicy::disabled()).unwrap();
    assert_eq!(db.series_summary(s).unwrap(), SummaryPolicy::disabled());

    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
