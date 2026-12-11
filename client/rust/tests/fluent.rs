// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for the human-readable fluent query APIs on Client and ClusterClient.

mod common;

use std::time::{Duration, UNIX_EPOCH};

use common::Server;
use tsdb_client::{ClusterClient, ClusterOptions, ColumnRef, Group, ValueType};

#[test]
fn fluent_queries_on_client_and_cluster() {
    let dir = common::test_dir("tsdb-rust-fluent");
    let srv = Server::spawn(dir, false);
    let mut client = srv.client();

    let flow = client.series_create("pump7.flow", ValueType::Float64, None).unwrap();
    let t0_ms: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
    let start = UNIX_EPOCH + Duration::from_millis(t0_ms as u64);
    let end = start + Duration::from_secs(2 * 3600);

    let ts = [
        t0_ms,
        t0_ms + 5 * 60_000,
        t0_ms + 10 * 60_000,
        t0_ms + 40 * 60_000,
        t0_ms + 3600_000,
        t0_ms + 3600_000 + 5 * 60_000,
    ];
    let vals = [10.0_f64, 20.0, 30.0, 999.0, 100.0, 100.0];
    client.insert_series_values(flow, &ts, ColumnRef::from(vals.as_slice())).unwrap();

    // Linear time-weighted average per hour with a 10-minute max gap
    let hourly = client
        .time_weighted_average(flow)
        .between(start, end)
        .every(Duration::from_secs(3600))
        .interpolate_linearly()
        .ignore_gaps_longer_than(Duration::from_secs(600))
        .execute()
        .unwrap();

    assert_eq!(hourly.len(), 2);
    assert_eq!(hourly[0].window_start(), start);
    assert!(hourly[0].has_data());
    assert!((hourly[0].average() - 20.0).abs() < 1e-6);
    assert_eq!(hourly[0].covered_duration(), Duration::from_secs(600));
    assert_eq!(hourly[0].sample_count(), 4);

    assert_eq!(hourly[1].window_start(), start + Duration::from_secs(3600));
    assert!((hourly[1].average() - 100.0).abs() < 1e-6);
    assert_eq!(hourly[1].covered_duration(), Duration::from_secs(300));

    // Aggregate via calendar Group
    let agg = client
        .aggregate(flow)
        .between(start, end)
        .by_calendar(Group::hours().in_time_zone("UTC"))
        .oldest_first()
        .execute()
        .unwrap();
    assert_eq!(agg.len(), 2);
    assert_eq!(agg[0].window_start(), start);
    assert_eq!(agg[0].sample_count(), 4);
    assert!((agg[0].min - 10.0).abs() < 1e-6);

    // Spread with readable variance/stddev accessors
    let spread = client
        .spread(flow)
        .between(start, end)
        .every(Duration::from_secs(3600))
        .execute()
        .unwrap();
    assert_eq!(spread.len(), 2);
    assert!(spread[0].population_std_dev() > 0.0);
    assert!(spread[0].sample_std_dev() > 0.0);
    assert!((spread[1].population_variance()).abs() < 1e-9);

    // Downsample & raw points
    let ds = client.downsample(flow).between(start, end).max_points(4).execute().unwrap();
    assert!(ds.len() >= 2 && ds.len() <= 4);

    let raw = client
        .points(flow)
        .between(start, end)
        .newest_first()
        .limit(2)
        .execute_rows()
        .unwrap();
    assert_eq!(raw.len(), 2);

    // Duration-based retention on a dedicated series so TTL cannot affect later queries on `flow`
    let ret_series = client.series_create("pump7.retention_client", ValueType::Float64, None).unwrap();
    client.set_retention_duration(ret_series, Duration::from_secs(30 * 86_400)).unwrap();
    assert_eq!(client.retention_duration(ret_series).unwrap(), Duration::from_secs(30 * 86_400));
    client.set_retention_duration(ret_series, Duration::ZERO).unwrap();

    // Same fluent API on ClusterClient
    let cluster = ClusterClient::connect(&format!("127.0.0.1:{}", srv.port), ClusterOptions::new()).unwrap();
    let ch = cluster
        .time_weighted_average(flow)
        .between(start, end)
        .every(Duration::from_secs(3600))
        .interpolate_linearly()
        .ignore_gaps_longer_than(Duration::from_secs(600))
        .execute()
        .unwrap();
    assert_eq!(ch.len(), 2);
    assert!((ch[0].average() - 20.0).abs() < 1e-6);
    assert!((ch[1].average() - 100.0).abs() < 1e-6);

    let cs = cluster
        .spread(flow)
        .between(start, end)
        .by_calendar(Group::hours().in_time_zone("UTC"))
        .execute()
        .unwrap();
    assert_eq!(cs.len(), 2);

    let ca = cluster.aggregate(flow).between(start, end).every(Duration::from_secs(3600)).execute().unwrap();
    assert_eq!(ca.len(), 2);

    let cd = cluster.downsample(flow).between(start, end).max_points(4).execute().unwrap();
    assert!(cd.len() >= 2 && cd.len() <= 4);

    let ret_cluster = cluster.series_create("pump7.retention_cluster", ValueType::Float64, None).unwrap();
    cluster.set_retention_duration(ret_cluster, Duration::from_secs(7 * 86_400)).unwrap();
    assert_eq!(cluster.retention_duration(ret_cluster).unwrap(), Duration::from_secs(7 * 86_400));
    cluster.set_retention_duration(ret_cluster, Duration::ZERO).unwrap();
    cluster.close();
}
