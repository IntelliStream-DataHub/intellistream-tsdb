# SPDX-License-Identifier: Apache-2.0
"""Tests for Phase D age-based summary policies, rules, approximate queries, and summary stats."""

import pytest

from tsdb_client import (
    Client,
    ERR_INVALID,
    ERR_SUMMARIZED,
    LOSSY_F_SUMMARY,
    LOSSY_F_SUMMARY_APPROX,
    LOSSY_RULE_ALL_VOLUMES,
    SUMMARY_MAX_INTERVAL_MS,
    SUMMARY_MIN_HORIZON_MS,
    SUMMARY_MIN_INTERVAL_MS,
    SummaryPolicy,
    TsdbError,
)


def test_summary_policy_rules_approx_and_stats(server):
    assert SUMMARY_MIN_HORIZON_MS == 3 * 86_400_000
    assert SUMMARY_MIN_INTERVAL_MS == 60_000
    assert SUMMARY_MAX_INTERVAL_MS == 86_400_000

    iv = 5 * 60_000
    t_old = 1_577_836_800_000  # 2020-01-01T00:00:00Z

    with Client("127.0.0.1", server.port) as c:
        s = c.series_create("plant.sum_f64", "float64")
        assert c.series_summary(s) == SummaryPolicy.disabled()

        ts = [t_old + (i // 5) * iv + (i % 5) * 60_000 for i in range(10)]
        vals = [float(i + 1) for i in range(10)]
        c.insert_series_values(s, ts, vals, value_type="float64")
        c.flush()

        pol = SummaryPolicy(SUMMARY_MIN_HORIZON_MS, iv)
        assert pol.is_enabled
        c.series_set_summary(s, pol)
        assert c.series_summary(s) == pol

        # Write below summary horizon -> ERR_SUMMARIZED (-20).
        with pytest.raises(TsdbError) as exc:
            c.insert_series_values(s, [t_old + 123_000], [99.0], value_type="float64")
        assert exc.value.code == ERR_SUMMARIZED

        # Aligned query succeeds and populates summary stats.
        bk = c.query_agg(s, t_old, t_old + 2 * iv, iv)
        assert len(bk) == 2
        assert bk[0].count == 5
        assert bk[1].count == 5
        qs = c.last_query_stats()
        assert qs.lossy_flags & LOSSY_F_SUMMARY
        assert not (qs.lossy_flags & LOSSY_F_SUMMARY_APPROX)
        assert qs.rows_from_summary == 10
        assert qs.granules_from_summary == 2

        # Unaligned / finer bucket refused without approximate, succeeds with approximate.
        with pytest.raises(TsdbError) as exc:
            c.query_agg(s, t_old, t_old + 2 * iv, 60_000)
        assert exc.value.code == ERR_INVALID

        bk_a = c.query_agg(s, t_old, t_old + 2 * iv, 60_000, approximate=True)
        assert len(bk_a) >= 2
        qs_a = c.last_query_stats()
        assert (qs_a.lossy_flags & (LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX)) == (
            LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX
        )
        assert qs_a.rows_from_summary == 10

        # Bounds, spread, TWA, multi.
        bounds = [t_old, t_old + 60_000, t_old + iv]
        with pytest.raises(TsdbError):
            c.query_bounds(s, bounds, t_old, t_old + 2 * iv)
        assert len(c.query_bounds(s, bounds, t_old, t_old + 2 * iv, approximate=True)) >= 1
        assert c.last_query_stats().lossy_flags & LOSSY_F_SUMMARY_APPROX

        with pytest.raises(TsdbError):
            c.query_spread(s, t_old, t_old + 2 * iv, 60_000)
        assert len(c.query_spread(s, t_old, t_old + 2 * iv, 60_000, approximate=True)) >= 1
        assert c.last_query_stats().lossy_flags & LOSSY_F_SUMMARY_APPROX

        with pytest.raises(TsdbError):
            c.query_twa(s, t_old, t_old + 2 * iv, 60_000)
        assert len(c.query_twa(s, t_old, t_old + 2 * iv, 60_000, approximate=True)) >= 1
        assert c.last_query_stats().lossy_flags & LOSSY_F_SUMMARY_APPROX

        mr = c.query_buckets_multi([s], t_old, t_old + 2 * iv, 60_000, approximate=True)
        assert len(mr[0]) >= 1

        mr_twa = c.query_twa_multi([s], t_old, t_old + 2 * iv, 60_000, approximate=True)
        assert len(mr_twa[0]) >= 1

        # Rules: add, list, apply to new series, drop.
        rid = c.summary_rule_add("prefix:sumrule.", pol, volume=0, existing=True)
        assert rid >= 1
        rules = c.summary_rule_list(0)
        assert any(r.id == rid and r.existing and r.policy == pol for r in rules)

        s2 = c.series_create("sumrule.temp", "float64")
        assert c.series_summary(s2) == pol

        assert c.summary_rule_add("prefix:allsum.", pol, volume=LOSSY_RULE_ALL_VOLUMES) == 0
        all_rules = c.summary_rule_list()
        assert any(r.selector == "prefix:allsum." for r in all_rules)

        c.summary_rule_drop(rid, volume=0)
        assert not any(r.id == rid for r in c.summary_rule_list(0))

        c.series_set_summary(s, SummaryPolicy.disabled())
        assert c.series_summary(s) == SummaryPolicy.disabled()
