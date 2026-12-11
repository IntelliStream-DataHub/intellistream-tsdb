# SPDX-License-Identifier: Apache-2.0
"""End-to-end tests for the human-readable datetime/timedelta query APIs on Client and ClusterClient."""

from datetime import datetime, timedelta, timezone

import pytest

import tsdb_client


START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
END = START + timedelta(hours=2)


def _seed_flow(client):
    flow = client.series_create("pump7.flow", "float64")
    t0 = int(START.timestamp() * 1000)
    ts = [
        t0,
        t0 + 5 * 60_000,
        t0 + 10 * 60_000,
        t0 + 40 * 60_000,
        t0 + 3600_000,
        t0 + 3600_000 + 5 * 60_000,
    ]
    client.insert_series_values(flow, ts, [10.0, 20.0, 30.0, 999.0, 100.0, 100.0])
    return flow


def test_readable_client_apis(client):
    flow = _seed_flow(client)

    hourly = client.time_weighted_average(
        flow,
        start=START,
        end=END,
        every=timedelta(hours=1),
        interpolation="linear",
        max_gap=timedelta(minutes=10),
    )
    assert len(hourly) == 2
    assert hourly[0].window_start == START
    assert hourly[0].has_data is True
    assert hourly[0].average == pytest.approx(20.0, abs=1e-6)
    assert hourly[0].covered_duration == timedelta(minutes=10)
    assert hourly[0].sample_count == 4

    assert hourly[1].window_start == START + timedelta(hours=1)
    assert hourly[1].average == pytest.approx(100.0, abs=1e-6)
    assert hourly[1].covered_duration == timedelta(minutes=5)
    assert list(hourly.average) == pytest.approx([20.0, 100.0], abs=1e-6)

    agg = client.aggregate(flow, start=START, end=END, unit="hour", timezone="UTC")
    assert len(agg) == 2
    assert agg[0].window_start == START
    assert agg[0].sample_count == 4
    assert agg[0].average == pytest.approx((10.0 + 20.0 + 30.0 + 999.0) / 4.0, abs=1e-6)

    sp = client.spread(flow, start=START, end=END, every=timedelta(hours=1))
    assert len(sp) == 2
    assert sp[0].population_std_dev > 0.0
    assert sp[0].sample_std_dev > 0.0
    assert sp[1].population_variance == pytest.approx(0.0, abs=1e-9)

    ts_ds, _ = client.downsample(flow, max_points=4, start=START, end=END)
    assert 2 <= len(ts_ds) <= 4

    ts_raw, vals_raw = client.points(flow, start=START, end=END, newest_first=True, limit=2)
    assert len(ts_raw) == 2
    assert float(vals_raw[0]) == pytest.approx(100.0, abs=1e-6)

    # Unbounded single-bucket queries have start == i64::MIN; window_start must return None instead of raising
    assert client.aggregate(flow)[0].window_start is None
    assert client.spread(flow)[0].window_start is None
    assert client.time_weighted_average(flow)[0].window_start is None

    # Mutually exclusive bucketing arguments and timezone/count without unit must raise ValueError
    with pytest.raises(ValueError):
        client.aggregate(flow, every=timedelta(hours=1), unit="hour")
    with pytest.raises(ValueError):
        client.aggregate(flow, every=timedelta(hours=1), timezone="UTC")
    with pytest.raises(ValueError):
        client.spread(flow, every=timedelta(hours=1), count=2)
    with pytest.raises(ValueError):
        client.time_weighted_average(flow, unit="hour", bounds=[0, 1000])
    # Naive datetimes must be rejected instead of silently interpreted in host local time
    with pytest.raises(ValueError):
        client.aggregate(flow, start=datetime(2026, 1, 1), end=END, every=timedelta(hours=1))


def test_readable_cluster_client_apis(server, client):
    flow = _seed_flow(client)
    with tsdb_client.ClusterClient(f"127.0.0.1:{server.port}") as cluster:
        hourly = cluster.time_weighted_average(
            flow,
            start=START,
            end=END,
            every=timedelta(hours=1),
            interpolation="linear",
            max_gap=timedelta(minutes=10),
        )
        assert len(hourly) == 2
        assert hourly[0].average == pytest.approx(20.0, abs=1e-6)
        assert hourly[1].average == pytest.approx(100.0, abs=1e-6)

        agg = cluster.aggregate(flow, start=START, end=END, every=timedelta(hours=1))
        assert len(agg) == 2

        sp = cluster.spread(flow, start=START, end=END, unit="hour", timezone="UTC")
        assert len(sp) == 2

        ts_ds, _ = cluster.downsample(flow, max_points=4, start=START, end=END)
        assert 2 <= len(ts_ds) <= 4
