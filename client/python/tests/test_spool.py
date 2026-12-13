# SPDX-License-Identifier: Apache-2.0
"""Tests for tsdb_client.Spool (client-side offline disk spool)."""

import threading
import time

import pytest
import tsdb_client as tc

from conftest import Server


def test_online_all_types_and_nulls(server, tmp_path):
    addr = f"127.0.0.1:{server.port}"
    sdir = tmp_path / "spool"

    with tc.Client("127.0.0.1", server.port) as pre:
        pre.series_create("s.f32", "float32", unique_ts=True)

    with tc.Spool(addr, sdir, initial_backoff_s=0.02, max_backoff_s=0.1) as sp:
        sp.write("s.f32", [1000, 2000, 3000], [1.5, 2.5, 3.5])
        sp.write("s.f32", [2000], [20.5])  # last-write-wins
        sp.write("s.f64", [1000, 2000, 3000], [1.25, None, 3.75], value_type="float64")
        sp.write("s.i64", [1000, 2000, 3000], [-42, None, 9_000_000_000_000], value_type="int64")
        sp.write("s.bool", [1000, 2000, 3000], [True, None, False], value_type="bool")
        sp.write("s.state", [1000, 2000, 3000], [1, 2, 1], value_type="state")
        sp.write("s.f32", [], [])  # empty no-op

        sp.flush(10.0)
        st = sp.stats()
        assert st["queued_records"] == 0
        assert st["queued_bytes"] == 0
        assert st["drained_records"] == 6
        assert st["dropped_records"] == 0
        assert st["rejected_records"] == 0
        assert st["connected"] is True

    with tc.Client("127.0.0.1", server.port) as c:
        _, vals = c.query_raw(c.series("s.f32", create=False), numpy=False)
        assert vals == [1.5, 20.5, 3.5]

        _, vals = c.query_values(c.series("s.f64", create=False), numpy=False)
        assert vals == [1.25, None, 3.75]

        _, vals = c.query_values(c.series("s.i64", create=False), numpy=False)
        assert vals == [-42, None, 9_000_000_000_000]

        _, vals = c.query_values(c.series("s.bool", create=False), numpy=False)
        assert vals == [True, None, False]

        _, vals = c.query_values(c.series("s.state", create=False), numpy=False)
        assert vals == [1, 2, 1]


def test_offline_spill_reopen_and_fresh_server(tmp_path):
    sdir = tmp_path / "spool"
    s1 = Server(tmp_path)
    try:
        sp = tc.Spool(
            f"127.0.0.1:{s1.port}",
            sdir,
            max_bytes=256 * 1024,
            mem_bytes=2048,
            segment_bytes=8192,
            initial_backoff_s=0.02,
            max_backoff_s=0.08,
        )
        sp.write("pump.flow", [10_000], [1.0])
        sp.flush(5.0)
    finally:
        s1.stop()

    # Server is down -> writes spill to multiple disk segments
    for i in range(150):
        ts = [20_000 + i * 10 + j for j in range(10)]
        vals = [float(i * 10 + j) for j in range(10)]
        sp.write("pump.flow", ts, vals)

    st = sp.stats()
    assert st["queued_records"] == 150
    assert st["disk_bytes"] > 0
    assert st["disk_segments"] >= 1

    with pytest.raises(tc.TsdbError) as ei:
        sp.flush(0.1)
    assert ei.value.code == tc.ERR_IO
    sp.close()

    # Reopen against a brand new server DB with different SeriesIds
    s2 = Server(tmp_path)
    try:
        with tc.Client("127.0.0.1", s2.port) as c:
            c.series("other.series.first")

        with tc.Spool(
            f"127.0.0.1:{s2.port}",
            sdir,
            max_bytes=256 * 1024,
            mem_bytes=2048,
            segment_bytes=8192,
            initial_backoff_s=0.02,
            max_backoff_s=0.08,
        ) as sp2:
            sp2.flush(10.0)
            st2 = sp2.stats()
            assert st2["queued_records"] == 0
            assert st2["disk_segments"] == 0
            assert st2["drained_records"] == 150
            assert st2["corrupt_frames"] == 0

        with tc.Client("127.0.0.1", s2.port) as c:
            ts, vals = c.query_raw(c.series("pump.flow", create=False), numpy=False)
            assert len(ts) == 1500
            assert ts[0] == 20_000 and vals[0] == 0.0
            assert ts[-1] == 21_499 and vals[-1] == 1499.0
    finally:
        s2.stop()


def test_drop_oldest_and_corrupt_tail(tmp_path):
    sdir = tmp_path / "spool_drop"
    sp = tc.Spool(
        "127.0.0.1:1",
        sdir,
        max_bytes=2048,
        mem_bytes=512,
        segment_bytes=4096,
        full_policy="drop_oldest",
        compression=0,
        initial_backoff_s=5.0,
        max_backoff_s=5.0,
    )
    for i in range(50):
        ts = [1000 + i * 10 + j for j in range(10)]
        vals = [float(i * 10 + j) for j in range(10)]
        sp.write("drop.test", ts, vals)
    st = sp.stats()
    assert st["queued_bytes"] <= 2048
    assert st["dropped_records"] > 0
    assert st["queued_records"] + st["dropped_records"] == 50
    kept = st["queued_records"]
    sp.close()

    # Corrupt the last byte of the newest segment
    segs = sorted(sdir.glob("seg-*.spool"))
    assert segs
    data = bytearray(segs[-1].read_bytes())
    data[-1] ^= 0xFF
    segs[-1].write_bytes(bytes(data))

    s = Server(tmp_path)
    try:
        with tc.Spool(
            f"127.0.0.1:{s.port}",
            sdir,
            max_bytes=2048,
            mem_bytes=512,
            segment_bytes=4096,
            initial_backoff_s=0.02,
            max_backoff_s=0.08,
        ) as sp2:
            sp2.flush(10.0)
            st2 = sp2.stats()
            assert st2["corrupt_frames"] == 1
            assert st2["drained_records"] == kept - 1
            assert st2["queued_records"] == 0
    finally:
        s.stop()


def test_block_policy_and_validation_and_lock(tmp_path):
    sdir = tmp_path / "spool_block"

    with pytest.raises(ValueError):
        tc.Spool("127.0.0.1:1", sdir, full_policy="nope")

    sp = tc.Spool(
        "127.0.0.1:1",
        sdir,
        max_bytes=300,
        mem_bytes=300,
        full_policy="block",
        compression=0,
        initial_backoff_s=5.0,
        max_backoff_s=5.0,
    )

    # Exclusive directory lock
    with pytest.raises(tc.TsdbError) as ei:
        tc.Spool("127.0.0.1:1", sdir)
    assert ei.value.code == tc.ERR_LOCKED

    ts = list(range(1000, 1010))
    vals = [float(i) for i in range(10)]
    sp.write("block.test", ts, vals)

    started = threading.Event()
    err_holder = []

    def writer():
        started.set()
        try:
            sp.write("block.test", list(range(50_000, 50_010)), vals)
        except Exception as e:
            err_holder.append(e)

    t = threading.Thread(target=writer)
    t.start()
    started.wait(2.0)
    time.sleep(0.05)
    assert t.is_alive()

    sp.close()
    t.join(5.0)
    assert not t.is_alive()
    assert len(err_holder) == 1
    assert isinstance(err_holder[0], tc.TsdbError)
    assert err_holder[0].code == tc.ERR_STOPPED


def test_auth_and_permanent_rejection(tmp_path):
    s = Server(tmp_path, root_password="secret")
    sdir = tmp_path / "spool_auth"
    try:
        with tc.Client("127.0.0.1", s.port, user="root", password="secret", require_auth=True) as c:
            sid = c.series_create("typed.s", "int64")

        with tc.Spool(
            f"127.0.0.1:{s.port}",
            sdir,
            user="root",
            password="secret",
            require_auth=True,
            initial_backoff_s=0.02,
            max_backoff_s=0.08,
        ) as sp:
            sp.write("typed.s", [1000], [1.0], value_type="float32")  # type mismatch -> rejected
            sp.write("typed.s", [2000], [77], value_type="int64")
            sp.flush(10.0)
            st = sp.stats()
            assert st["rejected_records"] == 1
            assert st["drained_records"] == 1
            assert st["queued_records"] == 0

        with tc.Client("127.0.0.1", s.port, user="root", password="secret", require_auth=True) as c:
            ts, vals = c.query_values(sid, numpy=False)
            assert ts == [2000] and vals == [77]
    finally:
        s.stop()


def test_compression_ratios_and_batch_spill(tmp_path):
    sdir_raw = tmp_path / "spool_raw"
    sdir_cmp = tmp_path / "spool_cmp"

    sp_raw = tc.Spool("127.0.0.1:1", sdir_raw, mem_bytes=16_384, compression=0, initial_backoff_s=5.0, max_backoff_s=5.0)
    sp_cmp = tc.Spool("127.0.0.1:1", sdir_cmp, mem_bytes=16_384, compression=1, initial_backoff_s=5.0, max_backoff_s=5.0)

    n = 1000
    ts = [1_700_000_000_000 + i * 1000 + ((i * 7) % 5) - 2 for i in range(n)]
    f32s = [4.20 + 0.01 * (i % 10) for i in range(n)]
    i64s = [None if i % 17 == 0 else 1_000_000 + i * 5 for i in range(n)]

    sp_raw.write("bulk.f32", ts, f32s)
    sp_raw.write("bulk.i64", ts, i64s, value_type="int64")
    sp_cmp.write("bulk.f32", ts, f32s)
    sp_cmp.write("bulk.i64", ts, i64s, value_type="int64")

    for i in range(500):
        name = f"edge.sensor_{i % 10}"
        t1 = 1_700_000_000_000 + (i // 10) * 1000
        v1 = 20.0 + 0.25 * (i % 10) + 0.01 * ((i // 10) % 4)
        sp_raw.write(name, [t1], [v1])
        sp_cmp.write(name, [t1], [v1])

    sp_raw.close()
    sp_cmp.close()

    sp_raw2 = tc.Spool("127.0.0.1:1", sdir_raw, compression=0, initial_backoff_s=5.0, max_backoff_s=5.0)
    raw_bytes = sp_raw2.stats()["disk_bytes"]
    sp_raw2.close()

    sp_cmp_check = tc.Spool("127.0.0.1:1", sdir_cmp, compression=1, initial_backoff_s=5.0, max_backoff_s=5.0)
    before = sp_cmp_check.stats()
    sp_cmp_check.close()
    assert before["queued_records"] == 502
    assert before["disk_bytes"] * 5 < raw_bytes

    s = Server(tmp_path)
    try:
        with tc.Spool(
            f"127.0.0.1:{s.port}", sdir_cmp, compression=1, initial_backoff_s=0.02, max_backoff_s=0.08
        ) as sp2:
            sp2.flush(10.0)
            after = sp2.stats()
            assert after["drained_records"] == 502
            assert after["queued_records"] == 0

        with tc.Client("127.0.0.1", s.port) as c:
            _, vals = c.query_values(c.series("bulk.i64", create=False), numpy=False)
            assert len(vals) == n and vals[0] is None and vals[1] == 1_000_005
            ts_e, _ = c.query_raw(c.series("edge.sensor_3", create=False), numpy=False)
            assert len(ts_e) == 50
    finally:
        s.stop()
