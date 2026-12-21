# SPDX-License-Identifier: AGPL-3.0-only
"""Tests for Phase D age-based summary policies, rules, approximate queries, and summary stats on embedded Db."""

import pytest

from tsdb_client import ERR_INVALID, ERR_SUMMARIZED, TsdbError
from tsdb_embedded import (
    Db,
    LOSSY_F_SUMMARY,
    LOSSY_F_SUMMARY_APPROX,
    LOSSY_RULE_ALL_VOLUMES,
    SUMMARY_MAX_INTERVAL_MS,
    SUMMARY_MIN_HORIZON_MS,
    SUMMARY_MIN_INTERVAL_MS,
    SummaryPolicy,
)


def test_embedded_summary_policy_rules_approx_and_stats(tmp_path):
    assert SUMMARY_MIN_HORIZON_MS == 3 * 86_400_000
    assert SUMMARY_MIN_INTERVAL_MS == 60_000
    assert SUMMARY_MAX_INTERVAL_MS == 86_400_000

    iv = 5 * 60_000
    t_old = 1_577_836_800_000

    with Db(str(tmp_path / "db"), fsync=False, merge_threads=0) as db:
        s = db.series_create("plant.sum_f64", "float64")
        assert db.series_summary(s) == SummaryPolicy.disabled()

        ts = [t_old + (i // 5) * iv + (i % 5) * 60_000 for i in range(10)]
        vals = [float(i + 1) for i in range(10)]
        db.insert_series_values(s, ts, vals, value_type="float64")
        db.flush()

        pol = SummaryPolicy(SUMMARY_MIN_HORIZON_MS, iv)
        db.series_set_summary(s, pol)
        assert db.series_summary(s) == pol

        with pytest.raises(TsdbError) as exc:
            db.insert_series_values(s, [t_old + 123_000], [99.0], value_type="float64")
        assert exc.value.code == ERR_SUMMARIZED

        bk = db.query_agg(s, t_old, t_old + 2 * iv, iv)
        assert len(bk) == 2
        assert bk[0].count == 5
        assert bk[1].count == 5
        qs = db.last_query_stats()
        assert qs.lossy_flags & LOSSY_F_SUMMARY
        assert not (qs.lossy_flags & LOSSY_F_SUMMARY_APPROX)
        assert qs.rows_from_summary == 10
        assert qs.granules_from_summary == 2

        with pytest.raises(TsdbError) as exc:
            db.query_agg(s, t_old, t_old + 2 * iv, 60_000)
        assert exc.value.code == ERR_INVALID

        bk_a = db.query_agg(s, t_old, t_old + 2 * iv, 60_000, approximate=True)
        assert len(bk_a) >= 2
        qs_a = db.last_query_stats()
        assert (qs_a.lossy_flags & (LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX)) == (
            LOSSY_F_SUMMARY | LOSSY_F_SUMMARY_APPROX
        )
        assert qs_a.rows_from_summary == 10

        with pytest.raises(TsdbError):
            db.query_twa(s, t_old, t_old + 2 * iv, 60_000)
        assert len(db.query_twa(s, t_old, t_old + 2 * iv, 60_000, approximate=True)) >= 1
        assert db.last_query_stats().lossy_flags & LOSSY_F_SUMMARY_APPROX

        mr = db.query_buckets_multi([s], t_old, t_old + 2 * iv, 60_000, approximate=True)
        assert len(mr[0]) >= 1

        rid = db.summary_rule_add("prefix:sumrule.", pol, volume=0, existing=True)
        assert rid >= 1
        rules = db.summary_rule_list(LOSSY_RULE_ALL_VOLUMES)
        assert any(r.id == rid and r.existing and r.policy == pol for r in rules)

        s2 = db.series_create("sumrule.temp", "float64")
        assert db.series_summary(s2) == pol

        db.summary_rule_drop(rid, volume=0)
        assert not any(r.id == rid for r in db.summary_rule_list(0))

        db.series_set_summary(s, SummaryPolicy.disabled())
        assert db.series_summary(s) == SummaryPolicy.disabled()
