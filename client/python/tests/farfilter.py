# SPDX-License-Identifier: Apache-2.0
"""The filter (2**53 + 1, 2**70) fits no single filter of the protocol: every call that takes one has to ask what its
series hold. Run on each class that has such calls, those of tsdb_embedded too."""

from datetime import timedelta

import pytest

T0 = 1_700_000_000_000
FAR = ((1 << 53) + 1, 1 << 70)
ROWS = {  # the second value alone lies in the range; the first is what rounding lets in, the last what no bound does
    "int64": [(1 << 53), (1 << 53) + 1],
    "float64": [2.0**53, 2.0**53 + 2, 1e30],
    "float32": [2.0**53, 2.0**54, 1e30],
}


def fill(c):
    s = {}
    for ty, v in ROWS.items():
        s[ty] = c.series_create("far." + ty, ty)
        c.insert_series_values(s[ty], [T0 + i for i in range(len(v))], v)
    return s


def check(c, s):
    """Makes every call of `c` that has a filter."""
    want, ms, called = [T0 + 1], timedelta(milliseconds=1), set()

    def call(name, *args, **k):
        called.add(name)
        return getattr(c, name)(*args, filter=FAR, **k)

    has = {n for n in dir(c) if "filter=" in (getattr(getattr(c, n), "__text_signature__", None) or "")}
    for ty, i in s.items():
        for name, k in (("query_values", {}), ("query_lttb", dict(threshold=9)), ("downsample", dict(max_points=9))):
            if name in has:
                assert list(call(name, i, numpy=False, **k)[0]) == want, (name, ty)
        if "points" in has:
            assert list(call("points", i, typed=True, numpy=False)[0]) == want, ty
        for b in ("agg", "spread", "first_last"):
            f = "" if b == "agg" else f"{b}_"
            for name, k in ((f"query_{b}", dict(interval_ms=1)), (f"query_{f}group", dict(unit="day")),
                            (f"query_{f}bounds", dict(bounds=[T0, T0 + 9])),
                            ("aggregate" if b == "agg" else b, dict(every=ms))):
                if name in has:
                    assert [x.count for x in call(name, i, **k)] == [1], (name, ty)
    for name in ("query_raw", "query_points", "points"):  # float32 only
        if name in has:
            assert list(call(name, s["float32"], numpy=False)[0]) == want, name
    if "query_raw_many" in has:
        assert [list(p[0]) for p in call("query_raw_many", [s["float32"]])] == [want]
    if "query_values_multi" in has:
        for ids in ([s["int64"]], [s["float64"], s["float32"]]):
            for name, k in (("query_values_multi", {}), ("query_lttb_multi", dict(threshold=9))):
                r = call(name, ids, numpy=False, **k)
                assert [list(r[j][0]) for j in range(len(ids))] == [want] * len(ids), name
            for name in ("query_buckets_multi", "query_spread_multi", "query_first_last_multi"):
                r = call(name, ids, interval_ms=1)
                assert [[x.count for x in r[j]] for j in range(len(ids))] == [[1]] * len(ids), name
        with pytest.raises(ValueError, match="in two calls"):
            call("query_values_multi", [s["int64"], s["float64"]])
        r = call("query_values_multi", [s["int64"], (1 << 32) + 999], errors="status", numpy=False)
        assert list(r[0][0]) == want
    if "query_values" in has:
        # an unknown series: as with any other filter
        assert len(call("query_values", (1 << 32) + 999)[0]) == len(c.query_values((1 << 32) + 999, filter=1)[0]) == 0
    assert called == has - {"create_series_filtered", "insert_series_filtered"}  # those filter what is written
