# SPDX-License-Identifier: AGPL-3.0-only
"""Value filters, first and last values and resampling on Db: what tsdbd answers for the same rows (tsdb_client's
test_v018.py checks those answers against a model)."""

import numpy as np
import pytest

import farfilter  # client/python/tests, see conftest.py
from conftest import plain
from tsdb_client import Client, TsdbError
from tsdb_embedded import Db

T0 = 1_700_000_000_000 - 1_700_000_000_000 % 86_400_000  # a UTC midnight
N = 3000
FILTERS = [None, (10, 20), (None, 3.5), 1, (4, None), (1, 0), (4, 1 << 70), (1 << 70, None)]


def fill(c):
    ts = T0 + np.arange(N, dtype=np.int64) * 60_000
    i = np.arange(N)
    ids = []
    for ty, v in (("float32", (np.sin(i / 7) * 50).astype(np.float32)), ("float64", np.sqrt(i)),
                  ("int64", i * i % 1009), ("bool", i % 5 == 0)):
        s = c.series_create(f"v18.{ty}", ty)
        c.insert_series_values(s, ts, np.ma.MaskedArray(v, mask=i % 89 == 5))
        ids.append(s)
    c.flush()
    return ids


def answers(c, ids):
    """Every new call and argument, errors as their codes."""
    out = []

    def add(what, f):
        try:
            r = f()
        except TsdbError as e:
            r = e.code
        out.append((what, r if isinstance(r, int) else plain(r)))

    for s in ids:
        for f in FILTERS:
            k = dict(filter=f, order="desc", limit=700)
            if s == ids[0]:
                add((s, f, "raw"), lambda: c.query_raw(s, numpy=False, **k))
            add((s, f, "values"), lambda: c.query_values(s, numpy=False, **k))
            add((s, f, "lttb"), lambda: c.query_lttb(s, 9, numpy=False, **k))
            for q in ("agg", "spread", "first_last"):
                g = "query_group" if q == "agg" else f"query_{q}_group"
                b = "query_bounds" if q == "agg" else f"query_{q}_bounds"
                add((s, f, q), lambda: list(getattr(c, f"query_{q}")(s, interval_ms=3_600_000, **k)))
                add((s, f, g), lambda: list(getattr(c, g)(s, unit="day", timezone="Europe/Oslo", **k)))
                add((s, f, b), lambda: list(getattr(c, b)(s, [T0 + 7, T0 + 9_000_000], **k)))
        for m in ("previous", "nearest", "linear", "pchip", "akima"):
            for step in (7000, 0, -1):
                add((s, m, step), lambda: c.query_resample(s, T0, T0 + 5_400_000, step, method=m, max_gap_ms=25_000,
                                                          order="desc", limit=600, numpy=False))
    return out


def test_db_answers_what_tsdbd_answers(server, tmp_path):
    with Db(tmp_path / "db", fsync=False, merge_threads=0) as d, Client("127.0.0.1", server.port, timeout=30) as c:
        ids = fill(d)
        assert ids == fill(c)
        a, b = answers(d, ids), answers(c, ids)
        assert len(a) == len(b) and sum(not isinstance(r, int) for _, r in a) > 150
        for x, y in zip(a, b):
            assert repr(x) == repr(y)


@pytest.mark.parametrize("f", FILTERS[:5])
def test_multi_is_the_single_calls(tmp_path, f):
    with Db(tmp_path / "db", fsync=False, merge_threads=0) as d:
        ids = fill(d)[:3]
        for m, one in ((d.query_buckets_multi, d.query_agg), (d.query_spread_multi, d.query_spread),
                       (d.query_first_last_multi, d.query_first_last)):
            r = m(ids, interval_ms=3_600_000, filter=f)
            assert [r[i] for i in range(3)] == [one(s, interval_ms=3_600_000, filter=f) for s in ids]
        r = d.query_values_multi(ids, filter=f, numpy=False)
        assert [r[i] for i in range(3)] == [d.query_values(s, filter=f, numpy=False) for s in ids]
        r = d.query_lttb_multi(ids, 9, filter=f, numpy=False)
        assert [r[i] for i in range(3)] == [d.query_lttb(s, 9, filter=f, numpy=False) for s in ids]
        r = d.query_resample_multi(ids, T0, T0 + 999_999, 7000, method="akima", numpy=False)
        assert [r[i] for i in range(3)] == [d.query_resample(s, T0, T0 + 999_999, 7000, method="akima", numpy=False)
                                            for s in ids]
        one, = d.query_raw_many([ids[0]], filter=f)
        assert np.array_equal(one[0], d.query_raw(ids[0], filter=f)[0])


def test_far_filters_of_every_call(tmp_path):
    with Db(tmp_path / "db", fsync=False) as d:
        farfilter.check(d, farfilter.fill(d))
