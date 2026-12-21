# SPDX-License-Identifier: Apache-2.0
"""Tests for client-side deadband (including store-on-change) and swinging-door filters."""

import json
import math
import pathlib
import struct

import numpy as np
import pytest

import tsdb_client as tc

VECTORS_PATH = pathlib.Path(__file__).resolve().parents[3] / "tests" / "data" / "lossy_filter_vectors.json"


def _f64_bits(x: float) -> int:
    return struct.unpack("<Q", struct.pack("<d", x))[0]


def _step_twa(pts: list[tuple[int, float]]) -> float:
    total = pts[-1][0] - pts[0][0]
    area = sum(pts[i][1] * (pts[i + 1][0] - pts[i][0]) for i in range(len(pts) - 1))
    return area / total


def _linear_twa(pts: list[tuple[int, float]]) -> float:
    total = pts[-1][0] - pts[0][0]
    area = sum(0.5 * (pts[i][1] + pts[i + 1][1]) * (pts[i + 1][0] - pts[i][0]) for i in range(len(pts) - 1))
    return area / total


def _make_filter(mode: str, band: float, max_gap_ms: int) -> tc.SeriesFilter:
    if mode == "deadband":
        if band == 0.0:
            return tc.SeriesFilter.store_on_change(max_gap_ms)
        return tc.SeriesFilter.deadband(band, max_gap_ms)
    if mode == "swingdoor":
        return tc.SeriesFilter.swing_door(band, max_gap_ms)
    raise AssertionError(f"unknown mode {mode!r}")


def test_canonical_vectors_exact_match():
    data = json.loads(VECTORS_PATH.read_text())
    vectors = data["vectors"]
    assert len(vectors) == 10

    for vec in vectors:
        name = vec["name"]
        flt = _make_filter(vec["mode"], vec["band"], vec["max_gap_ms"])
        got: list[tuple[int, float | None]] = []
        for pt in vec["input"]:
            got.extend(flt.push(pt["ts"], pt["val"]))
        tail = flt.flush()
        if tail is not None:
            got.append(tail)

        expected = [(p["ts"], p["val"]) for p in vec["expected"]]
        assert len(got) == len(expected), f"{name}: len {len(got)} != {len(expected)}"
        for i, ((gt, gv), (et, ev)) in enumerate(zip(got, expected)):
            assert gt == et, f"{name}[{i}]: ts {gt} != {et}"
            if ev is None:
                assert gv is None, f"{name}[{i}]: expected None, got {gv!r}"
            else:
                assert gv is not None, f"{name}[{i}]: expected {ev!r}, got None"
                assert _f64_bits(gv) == _f64_bits(ev), (
                    f"{name}[{i}]: bit mismatch got={gv!r} exp={ev!r}"
                )

        st = flt.stats
        assert st["input"] == len(vec["input"])
        assert st["kept"] == len(expected)
        assert st["kept"] + st["dropped"] == st["input"]


def test_filter_batch_and_validation():
    with pytest.raises(ValueError):
        tc.SeriesFilter.deadband(-0.1)
    with pytest.raises(ValueError):
        tc.SeriesFilter.deadband(float("nan"))
    with pytest.raises(ValueError):
        tc.SeriesFilter.swing_door(0.5, -1)
    with pytest.raises(ValueError):
        tc.SeriesFilter.store_on_change(-10)

    flt = tc.SeriesFilter.deadband(0.5, 0)
    assert flt.config.mode == "deadband"
    assert flt.config.band == 0.5
    assert flt.config.max_gap_ms == 0

    ts = np.array([1000, 2000, 3000, 4000, 5000], dtype=np.int64)
    vals = [10.0, 10.2, None, 10.3, 11.0]
    kts, kvals = flt.filter(ts, vals)
    assert kts == [1000, 3000, 4000, 5000]
    assert kvals == [10.0, None, 10.3, 11.0]

    flt.reset()
    assert flt.stats == {"input": 0, "kept": 0, "dropped": 0}
    assert flt.flush() is None


def test_deadband_and_swingdoor_properties():
    signals = [
        [(i * 500, 100.0 + 20.0 * math.sin(i * 0.11)) for i in range(200)],
        [(i * 1000, i * 0.5 if i < 60 else 30.0 - 0.2 * (i - 60) if i < 130 else 16.0) for i in range(200)],
    ]
    for pts in signals:
        ts = [p[0] for p in pts]
        vals = [p[1] for p in pts]
        for band in (0.0, 0.05, 0.5, 2.0):
            for max_gap in (0, 5000):
                # Deadband
                db = tc.SeriesFilter.deadband(band, max_gap)
                kts, kvals = db.filter(ts, vals)
                kept = list(zip(kts, kvals))
                ki = 0
                for t, v in pts:
                    while ki + 1 < len(kept) and kept[ki + 1][0] <= t:
                        ki += 1
                    assert abs(v - kept[ki][1]) <= band + 1e-12
                kept_ext = kept + ([(pts[-1][0], kept[-1][1])] if kept[-1][0] < pts[-1][0] else [])
                assert abs(_step_twa(pts) - _step_twa(kept_ext)) <= band + 1e-9

                # Swinging door
                sd = tc.SeriesFilter.swing_door(band, max_gap)
                kts, kvals = sd.filter(ts, vals)
                tail = sd.flush()
                if tail is not None:
                    kts.append(tail[0])
                    kvals.append(tail[1])
                kept = list(zip(kts, kvals))
                ki = 0
                for t, v in pts:
                    while ki + 1 < len(kept) and kept[ki + 1][0] < t:
                        ki += 1
                    if kept[ki][0] == t:
                        interp = kept[ki][1]
                    else:
                        t0, v0 = kept[ki]
                        t1, v1 = kept[ki + 1]
                        interp = v0 + (v1 - v0) * ((t - t0) / (t1 - t0))
                    assert abs(v - interp) <= band + 1e-9
                assert abs(_linear_twa(pts) - _linear_twa(kept)) <= band + 1e-9


def test_end_to_end_client_and_spool_filters(server, tmp_path):
    with tc.Client("127.0.0.1", server.port) as c:
        # Exact series has no warning.
        exact_id = c.series_create("py.exact", "float64")
        c.insert_series_values(exact_id, [1000, 2000], [1.0, 2.0])
        _ = c.query_values(exact_id, numpy=False)
        assert c.last_query_stats().lossy_warning() is None

        # create_series_filtered + insert_series_filtered (deadband)
        db_flt = tc.SeriesFilter.deadband(0.5)
        db_id = c.create_series_filtered("py.db", "float64", db_flt.config)
        written = c.insert_series_filtered(
            db_id, db_flt, [1000, 2000, 3000, 4000, 5000], [10.0, 10.2, 10.5, 10.6, 10.6]
        )
        assert written == 2
        ts, vals = c.query_values(db_id, numpy=False)
        assert ts == [1000, 4000]
        assert vals == [10.0, 10.6]
        st = c.last_query_stats()
        assert st.lossy_flags & tc.LOSSY_F_DEADBAND
        w = st.lossy_warning()
        assert w is not None and "deadband" in w and "TWA" in w

        # declare_filter + swinging door with flush=False then flush=True
        sd_id = c.series_create("py.sd", "float32")
        sd_flt = tc.SeriesFilter.swing_door(0.0)
        c.declare_filter(sd_id, sd_flt.config)
        w1 = c.insert_series_filtered(
            sd_id, sd_flt, [1000, 2000, 3000, 4000], [10.0, 12.0, 14.0, 16.0], flush=False
        )
        assert w1 == 1
        w2 = c.insert_series_filtered(sd_id, sd_flt, [5000], [18.0], flush=True)
        assert w2 == 1
        ts, vals = c.query_values(sd_id, numpy=False)
        assert ts == [1000, 5000]
        assert vals == [10.0, 18.0]
        st = c.last_query_stats()
        assert st.lossy_flags & tc.LOSSY_F_SWINGDOOR
        w = st.lossy_warning()
        assert w is not None and "swinging-door" in w and "TWA" in w

        # Spool.set_filter filters writes, flushes pending, and declares filter on connect
        spool_dir = tmp_path / "spool"
        with tc.Spool(
            f"127.0.0.1:{server.port}",
            spool_dir,
            initial_backoff_s=0.02,
            max_backoff_s=0.1,
        ) as sp:
            sp.set_filter("py.spool_sd", tc.LossyConfig.swingdoor(0.0))
            sp.write("py.spool_sd", [1000, 2000, 3000, 4000], [1.0, 2.0, 3.0, 4.0], value_type="float32")
            sp.flush(timeout=10.0)

        sp_id = c.series("py.spool_sd", create=False)
        meta = c.series_lossy(sp_id)
        assert meta.mode == "swingdoor"
        assert meta.band == 0.0
        ts, vals = c.query_values(sp_id, numpy=False)
        assert ts == [1000, 4000]
        assert vals == [1.0, 4.0]
        assert c.last_query_stats().lossy_flags & tc.LOSSY_F_SWINGDOOR


def test_threaded_shared_filter_no_gil_deadlock(server):
    import threading

    with tc.Client("127.0.0.1", server.port) as c:
        flt = tc.SeriesFilter.deadband(0.1)
        sid = c.create_series_filtered("py.threaded_db", "float64", flt.config)
        stop = threading.Event()
        errors: list[BaseException] = []

        def writer():
            try:
                t = 0
                for _ in range(100):
                    c.insert_series_filtered(sid, flt, [t, t + 10], [1.0, 2.0])
                    t += 20
            except BaseException as exc:
                errors.append(exc)
            finally:
                stop.set()

        def observer():
            try:
                while not stop.is_set():
                    _ = flt.stats
                    _ = flt.config
                    _ = repr(flt)
            except BaseException as exc:
                errors.append(exc)

        t1 = threading.Thread(target=writer)
        t2 = threading.Thread(target=observer)
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        assert not t1.is_alive(), "writer thread deadlocked on GIL/filter mutex"
        assert not t2.is_alive(), "observer thread deadlocked on GIL/filter mutex"
        assert not errors, f"unexpected thread errors: {errors}"
        assert flt.stats["input"] == 200
