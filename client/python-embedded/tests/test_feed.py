# SPDX-License-Identifier: AGPL-3.0-only
"""The change feed of Db: on and off, the events, positions across a reopen, close() while a feed runs, a quiet volume
beside a busy one."""

import fcntl
import struct
import sys
import threading
import time

import pytest
import tsdb_client as tc
import tsdb_embedded as te
from nohang import no_hang  # noqa: F401 (client/python/tests, see conftest.py; a fixture of every test here)

T0 = 1_699_999_980_000


def until(got, end):
    """A callback that collects events and stops once everything up to event `end` has come."""

    def f(ev):
        if ev.kind != "position":
            got.append(ev)
        return ev.cursor.event < end

    return f


def last_event(db):
    return db.feed_info()[0]["last_event"]


def test_feed(tmp_path):
    with te.Db(tmp_path / "db") as db:
        with pytest.raises(tc.TsdbError) as e:
            db.feed(lambda ev: None)
        assert e.value.code == tc.ERR_INVALID and db.feed_info()[0]["on"] is False
        db.feed_enable(retention_s=3600)
        assert db.feed_info()[0]["on"] and db.feed_info()[0]["retention_s"] == 3600
        s = db.series_create("a", "float64")
        db.insert_series_values(s, [T0, T0 + 1], [1.5, None])
        got = []
        db.feed(until(got, last_event(db)), from_oldest=True, numpy=False)
        (ev,) = got
        assert isinstance(ev, te.FeedEvent) and isinstance(ev.cursor, te.FeedCursor)
        assert (ev.kind, ev.origin, ev.name, ev.ts, ev.values) == ("rows", "wal", "a", [T0, T0 + 1], [1.5, None])
        at = bytes(ev.cursor)

        # the callback may query the same Db, but not close it: that is an error, not a deadlock
        def inside(ev):
            assert db.query_values(s, numpy=False)[0][0] == T0
            db.close()

        with pytest.raises(tc.TsdbError, match="stop it first"):
            db.feed(inside, from_oldest=True)
    with te.Db(tmp_path / "db") as db:
        db.delete_range(s, T0, T0 + 1)
        got = []
        db.feed(until(got, last_event(db)), cursors=[te.FeedCursor.from_bytes(at)])
        assert [(e.kind, e.start, e.end) for e in got] == [("delete", T0, T0 + 1)]
        with pytest.raises(KeyError):
            db.feed(lambda ev: {}["no"], from_oldest=True, select=["name:a"])
        for empty in ({"series": []}, {"select": []}, {"volumes": []}, {"series": [s], "select": []}):
            with pytest.raises(ValueError, match="must not be empty"):
                db.feed(lambda ev: None, **empty)
        db.feed_disable()
        assert db.feed_info()[0]["on"] is False


def test_series_flags(tmp_path):
    """An event says what its series is, which decides how a copy applies it: replace, add, or add up."""
    with te.Db(tmp_path / "db", fsync=False) as db:
        db.feed_enable()
        u = db.series_create("f.unique", "float64", unique_ts=True)
        d = db.series_create("f.default", "float64")
        n = db.counter_create("f.counter")
        for s in (u, d):
            db.insert_series_values(s, [T0], [1.0])
            db.delete_range(s, T0, T0 + 1)
        db.counter_add(n, T0, 5)
        got = []
        db.feed(until(got, last_event(db)), from_oldest=True)
        fl = te.SERIES_UNIQUE_TS
        assert [(e.kind, e.series, e.series_flags) for e in got] == [
            ("rows", u, fl), ("delete", u, fl), ("rows", d, 0), ("delete", d, 0), ("rows", n, 0)]


def test_a_position_inside_a_large_insert(tmp_path):
    """The position that comes once a second does not complete the insert that it comes in the middle of."""
    with te.Db(tmp_path / "db", fsync=False) as db:
        db.feed_enable()
        ts = list(range(T0, T0 + 100_000))
        db.insert_series(db.series("big"), ts, [0.0] * len(ts))
        got = []

        def f(ev):
            got.append((ev.kind, ev.complete))
            if ev.kind == "rows":
                time.sleep(0.15)  # more than a second for its 13 events
            return ev.kind != "rows" or not ev.complete

        db.feed(f, from_oldest=True)
        assert got[0] == ("position", True) and got[-1] == ("rows", True)
        assert set(got[1:-1]) == {("rows", False), ("position", False)}


def test_a_quiet_volume_beside_a_busy_one(tmp_path):
    """Every volume's position comes first of all, and again when it moved, also while another volume never pauses for a
    second; a reader that goes on from them gets what was written to the quiet one meanwhile."""
    with te.Db(tmp_path / "db", fsync=False) as db:
        busy = db.series("busy")
        quiet = db.series_at("quiet", str(tmp_path / "second"))
        left_out = db.series_at("left out", str(tmp_path / "second"))
        db.feed_enable()
        db.insert_series(quiet, [T0], [0.0])  # before the feed: never delivered
        stop, start = threading.Event(), time.monotonic()

        def write():
            i = 0
            while not stop.is_set():
                db.insert_series(busy, [T0 + i], [0.0])
                i += 1
                time.sleep(0.002)

        w = threading.Thread(target=write)
        w.start()
        try:
            at, first, moved, seen = {}, [], [], []

            def f(ev):
                if len(first) < 2:
                    first.append((ev.kind, ev.cursor.volume))
                    if len(first) == 2:
                        db.insert_series(left_out, [T0], [0.0])  # moves the volume, without an event
                elif ev.kind == "position" and ev.cursor.volume == 1 and ev.cursor != at[1]:
                    moved.append(ev)
                elif ev.kind == "rows":
                    seen.extend(ev.ts)
                at[ev.cursor.volume] = ev.cursor
                return not moved and time.monotonic() - start < 30

            db.feed(f, series=[busy, quiet], numpy=False)
            assert first == [("position", 0), ("position", 1)] and moved

            db.insert_series(quiet, [T0 + 1], [1.0])
            got = []

            def g(ev):
                if ev.kind != "position" and ev.series != busy:
                    got.append((ev.kind, ev.name, ev.ts))
                elif ev.kind == "rows":
                    seen.extend(ev.ts)
                return not got and time.monotonic() - start < 60

            db.feed(g, series=[busy, quiet], cursors=list(at.values()), numpy=False)
            assert got == [("rows", "quiet", [T0 + 1])]
            assert seen == list(range(seen[0], seen[0] + len(seen)))
        finally:
            stop.set()
            w.join()


def test_repr_and_a_panic(tmp_path):
    db = te.Db(tmp_path / "db", fsync=False)
    db.feed_enable()
    seen = []
    db.feed(lambda ev: seen.append(repr(db)) or False)
    assert seen[0].endswith(" open>")
    with pytest.raises(ZeroDivisionError):
        db.feed(lambda ev: 1 / 0)
    # a Rust panic is raised as this class, one per extension module; raised by a callback, it goes on as a panic
    panics = [k for k in BaseException.__subclasses__() if k.__name__ == "PanicException"]
    assert panics
    for k in panics:

        def f(ev):
            raise k("on purpose")

        with pytest.raises(k, match="on purpose"):
            db.feed(f)
    db.close()  # refused while a feed is counted
    assert repr(db).endswith(" closed>")


@pytest.mark.skipif(sys.platform != "linux", reason="locks a file as the engine does on Linux")
def test_repr_does_not_wait_for_a_close(tmp_path):
    """close() waits for a call that runs; repr(), which holds the GIL, must not wait behind it."""
    db = te.Db(tmp_path / "db", fsync=False)
    db.series_create("a", "float64", str(tmp_path / "v1"))
    volumes = open(tmp_path / "db" / "VOLUMES", "rb+")
    inode = f":{(tmp_path / 'db' / 'VOLUMES').stat().st_ino} "

    def lock(kind):  # of the file as an operator's `volume add` takes it: struct flock of 64-bit Linux
        fcntl.fcntl(volumes, fcntl.F_OFD_SETLK, struct.pack("hhqqi4x", kind, 0, 0, 0, 0))

    lock(fcntl.F_WRLCK)
    # waits in the engine, with the Db borrowed, until the lock is free
    adds = threading.Thread(target=db.series_create, args=("b", "float64", str(tmp_path / "v2")))
    adds.start()
    while not any("->" in x and inode in x for x in open("/proc/locks")):
        time.sleep(0.01)
    closes = threading.Thread(target=db.close)
    closes.start()
    while not repr(db).endswith(" closing>"):  # never, if repr() waits: it has the GIL that this thread needs
        time.sleep(0.01)
    lock(fcntl.F_UNLCK)
    adds.join()
    closes.join()
    assert repr(db).endswith(" closed>")
