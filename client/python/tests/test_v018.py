# SPDX-License-Identifier: Apache-2.0
"""The queries of protocol version 18: value filters, first and last values, and resampling, against a model in numpy;
the multi-series calls against the single ones, on Client and Pool."""

from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

import farfilter
from tsdb_client import ERR_INVALID, Client, ClusterClient, Pool, TsdbError

T0 = 1_700_000_000_000 - 1_700_000_000_000 % 86_400_000  # a UTC midnight
N = 3000
MIN = 60_000
METHODS = ["previous", "nearest", "linear", "pchip", "akima"]


@pytest.fixture
def db(server):
    """A client, and per type (id, timestamps, values as a masked array)."""
    ts = T0 + np.arange(N, dtype=np.int64) * MIN
    i = np.arange(N)
    data = {
        "float32": (np.sin(i / 7) * 50).astype(np.float32),
        "float64": np.sqrt(i),
        "int64": i * i % 1009 + (1 << 60),
        "bool": i % 5 == 0,
    }
    with Client("127.0.0.1", server.port, timeout=30) as c:
        series = {}
        for ty, v in data.items():
            v = np.ma.MaskedArray(v, mask=i % 89 == 5)
            s = c.series_create(f"v18.{ty}", ty)
            c.insert_series_values(s, ts, v)
            series[ty] = (s, ts, v)
        c.flush()
        yield c, series


def check_rows(got, ts, v):
    assert np.array_equal(got[0], ts)
    assert np.array_equal(np.ma.getmaskarray(got[1]), np.ma.getmaskarray(v))
    assert np.array_equal(np.ma.compressed(got[1]), np.ma.compressed(v))


@pytest.mark.parametrize(
    "ty, filter, keep",
    [
        ("float32", (10, 20), lambda v: (v >= 10) & (v <= 20)),
        ("float32", (None, -45.5), lambda v: v <= -45.5),
        ("float64", (50.0, None), lambda v: v >= 50),
        ("float64", 7, lambda v: v == 7),
        ("float64", (np.float32(3.0), np.int64(4)), lambda v: (v >= 3) & (v <= 4)),
        ("int64", ((1 << 60) + 1, (1 << 60) + 3), lambda v: (v >= (1 << 60) + 1) & (v <= (1 << 60) + 3)),
        ("bool", True, lambda v: v),
        ("bool", 0, lambda v: ~v),
    ],
)
def test_filter(db, ty, filter, keep):
    c, series = db
    s, ts, v = series[ty]
    m = keep(np.ma.getdata(v)) & ~np.ma.getmaskarray(v)
    assert m.any()
    check_rows(c.query_values(s, filter=filter), ts[m], v[m])
    check_rows(c.query_values(s, order="desc", limit=3, filter=filter), ts[m][::-1][:3], v[m][::-1][:3])
    check_rows(c.points(s, filter=filter), ts[m], v[m])
    if ty == "float32":
        check_rows(c.query_raw(s, filter=filter), ts[m], v[m])
        check_rows(c.query_points(s, filter=filter), ts[m], v[m])
    n = int(m.sum())
    for b in (c.query_agg(s, filter=filter), c.query_group(s, filter=filter), c.query_bounds(s, [T0], filter=filter),
              c.query_spread(s, filter=filter), c.query_first_last(s, filter=filter), c.aggregate(s, filter=filter),
              c.spread(s, filter=filter), c.first_last(s, filter=filter)):
        assert [x.count for x in b] == [n]
    assert c.query_agg(s, filter=filter)[0].max == float(np.max(np.ma.getdata(v)[m]))
    ts8 = c.query_lttb(s, 8, filter=filter)[0]
    assert np.array_equal(ts8, c.downsample(s, max_points=8, filter=filter)[0])
    assert len(ts8) == min(n, 8) and set(ts8.tolist()) <= set(ts[m].tolist())


def test_bad_filters(db):
    c, series = db
    f, b = series["float32"][0], series["bool"][0]
    for bad, exc in (((1, 2, 3), ValueError), ((None, None), ValueError), ("hot", TypeError), ([1, 2], TypeError),
                     ((1, "x"), TypeError)):
        with pytest.raises(exc):
            c.query_values(f, filter=bad)
    for s, bad in ((f, (2, 1)), (f, float("nan")), (b, (0, 1))):
        with pytest.raises(TsdbError) as e:
            c.query_values(s, filter=bad)
        assert e.value.code == ERR_INVALID
    # where there are no rows too, also in local days, for which the client asks about the rows first
    for zone in ("UTC", "Europe/Oslo"):
        kw = dict(start=T0 - 90_000_000_000, end=T0 - 80_000_000_000, unit="day", timezone=zone)
        for q in (c.query_group, c.query_spread_group, c.query_first_last_group):
            with pytest.raises(TsdbError) as e:
                q(b, filter=(0, 1), **kw)
            assert e.value.code == ERR_INVALID
            assert len(q(b, filter=(1, 1), **kw)) == 0
        # many series in one call: each has the answer of the single call
        for q in (c.query_buckets_multi, c.query_spread_multi, c.query_first_last_multi):
            r = q([b, f], filter=(0, 1), errors="status", **kw)
            assert r.status.tolist() == [ERR_INVALID, 0] and len(r[1]) == 0


def test_int_filters_beyond_int64(client):
    """A Python int that no int64 holds is a bound like any other. It must not make the comparison one of rounded
    doubles ((2**53 + 1, 2**70) let 2**53 through), nor be left out for floats, which do reach it."""
    top, odd, inf = (1 << 63) - 1, (1 << 53) + 1, float("inf")  # odd: no double holds it
    ints = [-top, -odd, -odd + 1, -1, 0, 7, odd - 1, odd, odd + 1, top]
    floats = [-inf, -1e30, -(2.0**70), -(2.0**63), -(2.0**53) - 2, -(2.0**53), -1.0, 0.0, 7.0, 2.0**53, 2.0**53 + 2,
              2.0**63, 2.0**70, 1e30, inf]
    series = [(client.series_create("big.i", "int64"), ints), (client.series_create("big.f", "float64"), floats)]
    for s, v in series:
        client.insert_series_values(s, [T0 + i for i in range(len(v))], v)
    big, huge = 1 << 70, 10**400  # float(huge) overflows
    for lo, hi in [(0, big), (-big, 0), (-big, big), (-big, None), (None, big), (big, None), (None, -big), (big, 2 * big),
                   (odd - 1, big), (-huge, 7), (0, huge), (huge, None), (0, np.uint64(top + 5)), (0, 1 << 63),
                   (1 << 63, None), (None, -(1 << 64)), (np.int64(0), huge), (odd, big), (odd, huge), (-big, -odd),
                   (-huge, odd), (-odd, big), (-top, big), (-big, top), (top, 1 << 63)]:
        low, high = -inf if lo in (None, -huge) else lo, inf if hi in (None, huge) else int(hi)
        low = inf if low == huge else low  # the nearest double, as of every int out there
        for s, v in series:
            got = client.query_values(s, filter=(lo, hi), numpy=False)[1]
            assert got == [x for x in v if low <= x <= high], (lo, hi)
    s, _ = series[0]
    assert client.query_values(s, filter=(odd, big), numpy=False)[1] == [odd, odd + 1, top]
    for v in (big, -big, huge):
        assert client.query_values(s, filter=v, numpy=False)[1] == []
    assert client.query_values(series[1][0], filter=big, numpy=False)[1] == [2.0**70]
    # as every min > max, also of two that are the same double
    for bad in ((big, 0), (0, -big), (big, odd), (big, -big), (1 << 63, top), (-top - 1, -top - 2), (big + 1, big)):
        for s, _ in series:
            with pytest.raises(TsdbError) as e:
                client.query_values(s, filter=bad)
            assert e.value.code == ERR_INVALID


def test_far_filters_of_every_call(server):
    at = ("127.0.0.1", server.port)
    with Client(*at) as c, ClusterClient(f"127.0.0.1:{server.port}") as cluster, Pool(*at, connections=2) as pool:
        s = farfilter.fill(c)
        for x in (c, cluster, pool):
            farfilter.check(x, s)


def test_first_last(db):
    c, series = db
    for ty, (s, ts, v) in series.items():
        b = c.query_first_last(s, interval_ms=3_600_000)
        known = ~np.ma.getmaskarray(v)
        k = 0
        for h in range(0, N, 60):
            i = np.flatnonzero(known[h : h + 60]) + h
            x, lo, hi = b[k], i[0], i[-1]
            data = np.ma.getdata(v)
            assert (x.start, x.count, x.first_ts, x.last_ts) == (T0 + h * MIN, len(i), ts[lo], ts[hi])
            assert (x.first, x.last) == (float(data[lo]), float(data[hi]))
            if ty in ("int64", "bool"):
                assert (x.ifirst, x.ilast) == (int(data[lo]), int(data[hi]))
                assert x.exact_delta == int(data[hi]) - int(data[lo])
            assert x.delta == x.last - x.first
            k += 1
        assert k == len(b)
        for n in ("first_ts", "last_ts", "first", "last", "ifirst", "ilast", "delta", "exact_delta"):
            assert getattr(b, n).tolist() == [getattr(x, n) for x in b], n
        assert b.exact_delta.dtype == np.int64
        assert b == c.first_last(s, every=timedelta(hours=1)) == c.query_first_last_group(s, unit="hour")
        assert b[3:5] == list(b)[3:5] and b != c.query_agg(s, interval_ms=3_600_000)
        bounds = [T0 + 7, T0 + 10_000_000]
        assert c.query_first_last_bounds(s, bounds) == c.first_last(s, bounds=bounds)
        assert "ifirst=" in repr(b[0])
    with pytest.raises(AttributeError):
        c.query_agg(s)[0].first
    for n in ("delta", "exact_delta"):
        with pytest.raises(AttributeError):
            getattr(c.query_agg(s), n)


def test_exact_delta_is_exact(client):
    s = client.series_create("exact", "int64")
    top = (1 << 63) - 1
    v = [1 << 53, (1 << 54) + 1, 5, 4, 0, top, -top, top]  # two an hour
    client.insert_series_values(s, [T0 + i * 30 * MIN for i in range(8)], v)
    b = client.query_first_last(s, interval_ms=60 * MIN)
    want = [y - x for x, y in zip(v[::2], v[1::2])]
    assert [x.exact_delta for x in b] == want and want[0] % 2 == 1
    assert b.delta.tolist()[0] != want[0]  # what a double makes of it
    assert b[:3].exact_delta.dtype == np.int64 and b[:3].exact_delta.tolist() == want[:3]
    assert b.exact_delta.dtype == object and b.exact_delta.tolist() == want  # the last one fits no int64


def test_resample(db):
    c, series = db
    s, ts, v = series["float64"]
    end = T0 + 80 * MIN  # up to the first null, at row 5, and past it
    grid = np.arange(T0, end, 20_000)
    t, got = c.query_resample(s, T0, end, 20_000, method="linear")
    assert np.array_equal(t, grid) and got.dtype == np.float64
    x = (grid - T0) / MIN
    null = (x > 4) & (x < 6)
    assert np.array_equal(np.ma.getmaskarray(got), null)
    assert np.allclose(got[~null], np.interp(x, np.arange(N), np.sqrt(np.arange(N)))[~null], rtol=1e-12)
    t, got = c.query_resample(s, T0 + 20_000, T0 + 3 * MIN, 20_000, method="previous")
    assert got.tolist() == [0.0, 0.0, 1.0, 1.0, 1.0, float(np.sqrt(2)), float(np.sqrt(2)), float(np.sqrt(2))]
    for m in METHODS:
        # a time with a reading has that reading
        t, got = c.query_resample(s, T0 + 10 * MIN, T0 + 20 * MIN, MIN, method=m)
        check_rows((t, got), ts[10:20], v[10:20])
        a = c.query_resample(s, T0, end, 7_000, method=m, max_gap_ms=25_000, order="desc", limit=50, numpy=False)
        d = c.resample(s, every=timedelta(seconds=7), start=datetime.fromtimestamp(T0 / 1000, timezone.utc), end=end,
                       method=m, max_gap=timedelta(seconds=25), newest_first=True, limit=50, numpy=False)
        assert a == d and len(a[0]) == 50 and None in a[1]
    i = series["int64"][0]
    assert c.query_resample(i, T0, T0 + MIN, 1000)[1].dtype == np.int64
    assert c.query_resample(i, T0, T0 + MIN, 1000, method="pchip")[1].dtype == np.float64
    with pytest.raises(ValueError):
        c.query_resample(s, T0, end, 1000, method="cubic")
    for args in ((s, T0, end, -1, "linear"), (series["bool"][0], T0, end, 1000, "linear")):
        with pytest.raises(TsdbError) as e:
            c.query_resample(*args[:4], method=args[4])
        assert e.value.code == ERR_INVALID


@pytest.mark.parametrize("pooled", [False, True])
def test_multi_is_the_single_calls(db, server, pooled):
    c, series = db
    ids = [s for s, _, _ in series.values()]
    if pooled:
        with Pool("127.0.0.1", server.port, 2, timeout=30) as p:
            multi(p, c, ids)
            f = ids[0]
            r = p.query_raw_many([f, f], filter=(10, 20))
            one = c.query_raw(f, filter=(10, 20))
            assert all(np.array_equal(x, y) for q in r for x, y in zip(q, one))
    else:
        multi(c, c, ids)


def multi(t, c, ids):
    nums = ids[:3]
    r = t.query_values_multi(nums, filter=(3, 1 << 61))
    for i, s in enumerate(nums):
        check_rows(r[i], *c.query_values(s, filter=(3, 1 << 61)))
    r = t.query_lttb_multi(nums, 9, filter=(3, None))
    for i, s in enumerate(nums):
        check_rows(r[i], *c.query_lttb(s, 9, filter=(3, None)))
    kw = dict(unit="day", timezone="Europe/Oslo", filter=(3, None))
    for m, one in ((t.query_buckets_multi, c.query_group), (t.query_spread_multi, c.query_spread_group),
                   (t.query_first_last_multi, c.query_first_last_group)):
        r = m(nums, **kw)
        for i, s in enumerate(nums):
            assert r[i] == one(s, **kw)
    r = t.query_first_last_multi(ids, interval_ms=3_600_000, order="desc", limit=2)
    assert r.kind == "first_last" and r.first.tolist() == [x.first for i in range(4) for x in r[i]]
    for i, s in enumerate(ids):
        assert r[i] == c.query_first_last(s, interval_ms=3_600_000, order="desc", limit=2)
    end = T0 + 90 * MIN
    for m in METHODS:
        r = t.query_resample_multi(ids, T0, end, 7000, method=m, max_gap_ms=100_000, errors="status")
        assert r.kind == "resample"
        for i, s in enumerate(ids):
            if r.status[i] == 0:
                check_rows(r[i], *c.query_resample(s, T0, end, 7000, method=m, max_gap_ms=100_000))
        assert r.status.tolist() == [0, 0, 0, 0 if m in METHODS[:2] else ERR_INVALID]
    with pytest.raises(ValueError):
        t.query_resample_multi(ids, None, end, 7000)


def test_cluster_client(db, server):
    c, series = db
    s = series["float64"][0]
    with ClusterClient(f"127.0.0.1:{server.port}") as k:
        check_rows(k.query_values(s, filter=(3, 9)), *c.query_values(s, filter=(3, 9)))
        assert k.first_last(s, every=3_600_000) == c.first_last(s, every=3_600_000)
        assert k.aggregate(s, filter=(3, 9)) == c.aggregate(s, filter=(3, 9))
        a = dict(every=7000, start=T0, end=T0 + 90 * MIN, method="akima")
        check_rows(k.resample(s, **a), *c.resample(s, **a))
