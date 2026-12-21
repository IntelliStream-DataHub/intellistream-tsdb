// SPDX-License-Identifier: Apache-2.0
//! Tests for Phase D age-based summary policies, rules, approximate queries, and summary stats.

mod common;

use common::Server;
use tsdb_client::{
    Buckets, Column, Error, LOSSY_F_SUMMARY, LOSSY_F_SUMMARY_APPROX, LOSSY_RULE_ALL_VOLUMES, LOSSY_RULE_EXISTING,
    LossySelector, MultiOpts, QueryOpts, SUMMARY_MAX_INTERVAL_MS, SUMMARY_MIN_HORIZON_MS, SUMMARY_MIN_INTERVAL_MS,
    Status, SummaryPolicy, TwaOpts, ValueType,
};

#[test]
fn summary_policy_rules_approx_and_stats() {
    let srv = Server::start();
    let mut c = srv.client();

    assert_eq!(SUMMARY_MIN_HORIZON_MS, 3 * 86_400_000);
    assert_eq!(SUMMARY_MIN_INTERVAL_MS, 60_000);
    assert_eq!(SUMMARY_MAX_INTERVAL_MS, 86_400_000);

    let iv: i64 = 5 * 60_000;
    // 2020-01-01T00:00:00Z — far older than SUMMARY_MIN_HORIZON_MS.
    let t_old: i64 = 1_577_836_800_000;
    let s = c.series_create("plant.sum_f64", ValueType::Float64, None).unwrap();

    // Default policy is disabled.
    assert_eq!(c.series_summary(s).unwrap(), SummaryPolicy::disabled());

    // Insert 5 rows in each of two 5-minute windows.
    let ts: Vec<i64> = (0..10).map(|i| t_old + (i / 5) * iv + (i % 5) * 60_000).collect();
    let vals: Vec<f64> = (1..=10).map(|i| i as f64).collect();
    c.insert_series_values(s, &ts, &Column::new(vals)).unwrap();
    c.flush().unwrap();

    // Set and get policy.
    let pol = SummaryPolicy::new(SUMMARY_MIN_HORIZON_MS, iv);
    c.series_set_summary(s, &pol).unwrap();
    assert_eq!(c.series_summary(s).unwrap(), pol);

    // Late write below summary horizon is rejected with TSDB_ERR_SUMMARIZED (-20).
    let err = c
        .insert_series_values(s, &[t_old + 123_000], &Column::new(vec![99.0f64]))
        .unwrap_err();
    assert!(matches!(err, Error::Server(Status::Summarized)), "expected Summarized, got {err:?}");
    assert_eq!(err.code(), -20);

    // Aligned QUERY_BUCKETS succeeds and reports summary stats.
    let bk = c.query_agg_ex(s, t_old..t_old + 2 * iv, iv, QueryOpts::asc()).unwrap();
    assert_eq!(bk.len(), 2);
    assert_eq!(bk[0].count, 5);
    assert_eq!(bk[1].count, 5);
    let qs = c.last_query_stats().unwrap();
    assert_ne!(qs.lossy_flags & LOSSY_F_SUMMARY, 0);
    assert_eq!(qs.lossy_flags & LOSSY_F_SUMMARY_APPROX, 0);
    assert_eq!(qs.rows_from_summary, 10);
    assert_eq!(qs.granules_from_summary, 2);

    // Unaligned / finer QUERY_BUCKETS refused without approximate, succeeds with approximate.
    assert!(matches!(
        c.query_agg_ex(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc()),
        Err(Error::Server(Status::Invalid))
    ));
    let bk_a = c.query_agg_ex(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc().approximate(true)).unwrap();
    assert!(bk_a.len() >= 2);
    let qs_a = c.last_query_stats().unwrap();
    assert_eq!(qs_a.lossy_flags & (LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX), LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX);
    assert_eq!(qs_a.rows_from_summary, 10);

    // QUERY_BOUNDS: refused unaligned, succeeds with approximate.
    let bounds = [t_old, t_old + 60_000, t_old + iv];
    assert!(matches!(
        c.query_bounds(s, t_old..t_old + 2 * iv, &bounds, QueryOpts::asc()),
        Err(Error::Server(Status::Invalid))
    ));
    let bb = c.query_bounds(s, t_old..t_old + 2 * iv, &bounds, QueryOpts::asc().approximate(true)).unwrap();
    assert!(!bb.is_empty());
    assert_ne!(c.last_query_stats().unwrap().lossy_flags & LOSSY_F_SUMMARY_APPROX, 0);

    // QUERY_SPREAD: refused unaligned, succeeds with approximate.
    assert!(matches!(
        c.query_spread(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc()),
        Err(Error::Server(Status::Invalid))
    ));
    let sp = c.query_spread(s, t_old..t_old + 2 * iv, 60_000, QueryOpts::asc().approximate(true)).unwrap();
    assert!(!sp.is_empty());
    assert_ne!(c.last_query_stats().unwrap().lossy_flags & LOSSY_F_SUMMARY_APPROX, 0);

    // QUERY_TWA: refused unaligned, succeeds with approximate.
    assert!(matches!(
        c.query_twa(s, t_old..t_old + 2 * iv, 60_000, TwaOpts::step()),
        Err(Error::Server(Status::Invalid))
    ));
    let tb = c.query_twa(s, t_old..t_old + 2 * iv, 60_000, TwaOpts::step().approximate(true)).unwrap();
    assert!(!tb.is_empty());
    assert_ne!(c.last_query_stats().unwrap().lossy_flags & LOSSY_F_SUMMARY_APPROX, 0);

    // QUERY_MULTI: succeeds with approximate, refused without.
    let mr_strict = c
        .query_buckets_multi(&[s], t_old..t_old + 2 * iv, Buckets::Every(60_000), QueryOpts::asc(), MultiOpts::default())
        .unwrap();
    assert!(matches!(mr_strict[0], Err(Error::Server(Status::Invalid))));
    let mr_approx = c
        .query_buckets_multi(
            &[s],
            t_old..t_old + 2 * iv,
            Buckets::Every(60_000),
            QueryOpts::asc().approximate(true),
            MultiOpts::default(),
        )
        .unwrap();
    assert!(!mr_approx[0].as_ref().unwrap().is_empty());

    // QUERY_MULTI TWA with approximate.
    let mr_twa = c
        .query_twa_multi(
            &[s],
            t_old..t_old + 2 * iv,
            Buckets::Every(60_000),
            TwaOpts::step().approximate(true),
            MultiOpts::default(),
        )
        .unwrap();
    assert!(!mr_twa[0].as_ref().unwrap().is_empty());

    // Summary rules: add on volume 0, list, match new series, drop.
    let rpol = SummaryPolicy::new(SUMMARY_MIN_HORIZON_MS, iv);
    let rid = c
        .summary_rule_add(0, &LossySelector::Prefix("sumrule.".into()), &rpol, LOSSY_RULE_EXISTING)
        .unwrap();
    assert!(rid >= 1);
    let rules = c.summary_rule_list(0).unwrap();
    assert!(rules.iter().any(|r| r.id == rid && r.policy == rpol && r.flags == LOSSY_RULE_EXISTING));

    let s2 = c.series_create("sumrule.temp", ValueType::Float64, None).unwrap();
    assert_eq!(c.series_summary(s2).unwrap(), rpol);

    // Adding on LOSSY_RULE_ALL_VOLUMES returns 0 per wire contract and lists back.
    let all_rid = c
        .summary_rule_add(LOSSY_RULE_ALL_VOLUMES, &LossySelector::Prefix("allsum.".into()), &rpol, 0)
        .unwrap();
    assert_eq!(all_rid, 0);
    let all_rules = c.summary_rule_list(LOSSY_RULE_ALL_VOLUMES).unwrap();
    assert!(all_rules.iter().any(|r| r.selector == LossySelector::Prefix("allsum.".into())));

    c.summary_rule_drop(0, rid).unwrap();
    let after_drop = c.summary_rule_list(0).unwrap();
    assert!(!after_drop.iter().any(|r| r.id == rid));

    // Disable summary policy on s.
    c.series_set_summary(s, &SummaryPolicy::disabled()).unwrap();
    assert_eq!(c.series_summary(s).unwrap(), SummaryPolicy::disabled());
}
