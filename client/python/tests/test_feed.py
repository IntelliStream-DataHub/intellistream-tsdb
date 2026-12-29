# SPDX-License-Identifier: Apache-2.0
"""The change feed (protocol version 18): every kind of write in order and with its values, a stored position that
goes on, a selection, the rights, stopping by False and by an exception, live events and the errors."""

import os
import pathlib
import pickle
import re
import signal
import subprocess
import threading
import time

import pytest
from conftest import TSDBD, ROOT_PASSWORD, Server

import tsdb_client as tc
from nohang import no_hang  # noqa: F401 (a fixture of every test here)

T0 = 1_699_999_980_000


def enable(dir):
    """`tsdb DIR feed enable`, as an operator does before the server starts."""
    subprocess.run([TSDBD[: -len("tsdbd")] + "tsdb", str(dir), "feed", "enable"], check=True, capture_output=True)


@pytest.fixture
def feed_server(tmp_path):
    enable(tmp_path / "db")
    srv = Server(tmp_path, dir=tmp_path / "db")
    yield srv
    assert srv.stop() == 0


def take(c, n, **kw):
    """The next n events that are no positions."""
    out = []

    def f(ev):
        if ev.kind != "position":
            out.append(ev)
        return len(out) < n

    c.feed(f, numpy=False, **kw)
    return out


def test_every_kind_and_going_on(feed_server):
    w = tc.Client("127.0.0.1", feed_server.port)
    a = w.series_create("feed.a", "float64")
    b = w.series_create("feed.b", "int64")
    w.insert_series_values(a, [T0, T0 + 1, T0 + 2], [1.5, None, -2.5])
    w.insert_series_values(b, [T0], [(1 << 60) + 1])
    big = [T0 + 10_000 + i for i in range(100_000)]
    w.insert_series_values(b, big, big)
    w.delete_range(a, T0, T0 + 1)
    w.replace_range(a, T0 + 1, T0 + 3, [T0 + 1], [7.0])
    w.set_retention(b, 400 * 86_400_000)

    c = tc.Client("127.0.0.1", feed_server.port)
    e1, e2 = take(c, 2, from_oldest=True)
    assert (e1.kind, e1.origin, e1.name, e1.series, e1.value_type) == ("rows", "wal", "feed.a", a, "float64")
    assert (e1.ts, e1.values, e1.complete, e1.status) == ([T0, T0 + 1, T0 + 2], [1.5, None, -2.5], True, 0)
    assert (e2.name, e2.values) == ("feed.b", [(1 << 60) + 1])
    assert e1.start is None and e1.limit_ms is None and e1.commit_ms > T0
    assert c.series("feed.b", create=False) == b  # the client works again after the stop

    # the position as it would be stored
    raw = bytes(e2.cursor)
    at = tc.FeedCursor.from_bytes(raw)
    assert len(raw) == 24 and at == e2.cursor and hash(at) == hash(e2.cursor) and pickle.loads(pickle.dumps(at)) == at
    assert at != e1.cursor and at.event > e1.cursor.event and at.volume == 0
    got = []

    def f(ev):
        if ev.kind != "position":
            got.append(ev)
        return ev.kind != "retention"

    c.feed(f, cursors=[at])  # numpy where it is installed
    bulk = [e for e in got if e.origin == "bulk"]
    assert [int(t) for e in bulk for t in e.ts] == big
    assert [e.complete for e in bulk] == [False] * (len(bulk) - 1) + [True]
    rest = [e for e in got if e.origin != "bulk"]
    assert [(e.kind, e.origin, e.name) for e in rest] == [
        ("delete", "delete", "feed.a"), ("delete", "replace", "feed.a"), ("rows", "replace", "feed.a"),
        ("retention", None, "feed.b"),
    ]
    assert (rest[0].start, rest[0].end, rest[1].start, rest[1].end) == (T0, T0 + 1, T0 + 1, T0 + 3)
    assert rest[3].limit_ms == 400 * 86_400_000

    assert {e.name for e in take(c, 4, from_oldest=True, select=["prefix:feed.a"])} == {"feed.a"}
    assert take(c, 1, from_oldest=True, series=[b], volumes=[0])[0].name == "feed.b"
    (i,) = c.feed_info()
    assert i["on"] and i["volume"] == 0 and i["feed_id"] == at.feed_id and i["last_event"] > at.event
    assert (i["retention_s"], i["min_free_pct"], i["max_bytes"]) == (86_400, 10, 64 << 30)


def test_callback_raises_and_reenters(feed_server):
    c = tc.Client("127.0.0.1", feed_server.port)
    s = c.series("x")
    c.insert_series(s, [T0], [1.0])
    with pytest.raises(ZeroDivisionError):
        c.feed(lambda ev: 1 / 0, from_oldest=True)
    assert c.series("x", create=False) == s
    # the callback uses the client that is busy with the feed: an error, not a deadlock
    with pytest.raises(tc.TsdbError, match="busy with feed") as e:
        c.feed(lambda ev: c.series("x", create=False), from_oldest=True)
    assert e.value.code == tc.ERR_INVALID
    assert c.series("x", create=False) == s
    # an empty list asks for nothing, not for everything
    for bad in ({"series": []}, {"volumes": []}, {"select": []}, {"series": [s], "select": []}, {"select": ["nonsense"]}):
        with pytest.raises(ValueError):
            c.feed(lambda ev: None, **bad)
    with pytest.raises(ValueError):
        c.feed(None)
    with pytest.raises(ValueError):
        tc.FeedCursor.from_bytes(b"short")


def test_series_flags(feed_server):
    """An event says what its series is, which decides how a copy applies it: replace, add, or add up."""
    c = tc.Client("127.0.0.1", feed_server.port)
    u = c.series_create("f.unique", "float64", unique_ts=True)
    d = c.series_create("f.default", "float64")
    n = c.counter_create("f.counter")
    for s in (u, d):
        c.insert_series_values(s, [T0], [1.0])
        c.delete_range(s, T0, T0 + 1)
    c.counter_add(n, T0, 5)
    got = []

    def f(ev):
        got.append((ev.kind, ev.series, ev.series_flags))
        return ev.series != n

    c.feed(f, from_oldest=True)
    assert got.pop(0) == ("position", 0, 0)  # before anything else
    fl = tc.SERIES_UNIQUE_TS
    assert [g for g in got if g[0] != "position"] == [
        ("rows", u, fl), ("delete", u, fl), ("rows", d, 0), ("delete", d, 0), ("rows", n, 0)]
    assert (c.series_flags(u), c.series_flags(d), c.series_flags(n)) == (fl, 0, 0)


def test_the_readme_example_goes_on(tmp_path, capsys):
    """What it saved is good to go on from, also what it saved while the feed was still off (an "end" event only)."""
    text = (pathlib.Path(__file__).resolve().parents[1] / "README.md").read_text()
    code = re.search(r"```python\n(from tsdb_client import FeedCursor\n.*?)\n```", text, re.S).group(1)
    stored = {}

    def run(port, last):
        """Runs the example up to an event of kind `last`."""
        class Db:
            def feed(self, f, **kw):
                with tc.Client("127.0.0.1", port) as c:
                    c.feed(lambda ev: f(ev) and ev.kind != last, numpy=False, **kw)

        exec(code, {"db": Db(), "save": stored.__setitem__, "load_all": stored.values})

    srv = Server(tmp_path, dir=tmp_path / "db")
    with pytest.raises(tc.TsdbError) as e:
        run(srv.port, None)
    assert e.value.code == tc.ERR_INVALID
    assert srv.stop() == 0
    enable(tmp_path / "db")
    srv = Server(tmp_path, dir=tmp_path / "db")
    run(srv.port, "position")
    assert list(stored) == [0]
    with tc.Client("127.0.0.1", srv.port) as c:
        c.insert_series(c.series("tank1.level"), [T0], [1.5])
    run(srv.port, "rows")
    assert capsys.readouterr().out == f"tank1.level [{T0}] [1.5]\n"
    assert srv.stop() == 0


class Follower(threading.Thread):
    """feed() of client c on a thread of its own, until stop()."""

    def __init__(self, c, **kw):
        super().__init__(daemon=True)
        self.c, self.kw, self.running, self.ending = c, kw, threading.Event(), threading.Event()
        self.start()

    def run(self):
        def f(ev):
            self.running.set()
            return not self.ending.is_set()

        self.c.feed(f, **self.kw)

    def stop(self):
        self.ending.set()
        self.join(60)
        assert not self.is_alive()


def test_repr_never_waits_for_a_feed(feed_server):
    c = tc.Client("127.0.0.1", feed_server.port)
    assert repr(c).endswith(" open>")
    seen = []
    c.feed(lambda ev: seen.append(repr(c)) or False)  # it holds what repr() asks for, and repr() holds the GIL
    f = Follower(c)
    assert f.running.wait(60)
    seen.append(repr(c))
    f.stop()
    assert len(seen) == 2 and all(s.endswith(" busy>") for s in seen)
    assert repr(c).endswith(" open>")
    c.close()
    assert repr(c).endswith(" closed>")


def test_a_call_that_waits_behind_a_feed_is_told(feed_server):
    """The calls and the feed all wait for a call that the stopped server does not answer. Whoever comes after the feed
    must get its error then, not wait for the feed's end."""
    c = tc.Client("127.0.0.1", feed_server.port)
    s = c.series("x")
    got = []

    def call():
        try:
            got.append(c.series("x", create=False))
        except tc.TsdbError as e:
            assert "busy with feed" in str(e)
            got.append(e.code)

    calls = [threading.Thread(target=call, daemon=True) for _ in range(9)]
    os.kill(feed_server.proc.pid, signal.SIGSTOP)
    try:
        calls[0].start()
        time.sleep(0.2)  # only for the order in which they queue: any order must do
        f = Follower(c)
        time.sleep(0.2)
        for t in calls[1:]:
            t.start()
        time.sleep(0.2)
    finally:
        os.kill(feed_server.proc.pid, signal.SIGCONT)
    assert f.running.wait(60)
    for t in calls:
        t.join(60)
    assert not any(t.is_alive() for t in calls), "a call waits for the feed to end"
    assert set(got) <= {s, tc.ERR_INVALID} and len(got) == len(calls)
    f.stop()
    assert c.series("x", create=False) == s


def test_feed_reconnects_like_every_call(feed_server):
    """A connection lost before the call is made again with auto_reconnect; one lost during the feed ends it."""
    c = tc.Client("127.0.0.1", feed_server.port, timeout=2, auto_reconnect=True)
    for _ in range(2):
        seen = []
        with pytest.raises(tc.TsdbError) as e:
            c.feed(lambda ev: seen.append(ev.kind))  # quiet for 5 s after the first positions: the timeout is first
        assert e.value.code == tc.ERR_IO and seen == ["position"]
    c.feed(lambda ev: False)
    with tc.Client("127.0.0.1", feed_server.port, timeout=2) as c:
        with pytest.raises(tc.TsdbError):
            c.feed(lambda ev: None)
        with pytest.raises(tc.TsdbError) as e:
            c.feed(lambda ev: False)
        assert e.value.code == tc.ERR_IO


def test_a_panic_ends_the_feed(feed_server):
    c = tc.Client("127.0.0.1", feed_server.port)
    with pytest.raises(ZeroDivisionError):
        c.feed(lambda ev: 1 / 0)
    # the class a Rust panic is raised as: raised by a callback, it goes on as a panic. Every extension module has one
    # of its own, and they look alike; another module's is an exception like any other
    panics = [k for k in BaseException.__subclasses__() if k.__name__ == "PanicException"]
    closed = 0
    for k in panics:
        c = tc.Client("127.0.0.1", feed_server.port)

        def f(ev):
            raise k("on purpose")

        with pytest.raises(k, match="on purpose"):
            c.feed(f)
        # nothing says "busy with feed" any more, whichever it was
        if repr(c).endswith(" open>"):
            c.series("x")
            continue
        # what the stream holds after a panic is not known: the connection is gone
        with pytest.raises(tc.TsdbError) as e:
            c.series("x")
        assert e.value.code == tc.ERR_IO and repr(c).endswith(" closed>")
        closed += 1
    assert closed == 1


def test_live_and_the_server_stops(feed_server):
    ready, seen, result = threading.Event(), [], []

    def follow():
        c = tc.Client("127.0.0.1", feed_server.port)

        def f(ev):
            if ev.kind == "rows":
                seen.extend(ev.ts)
                if len(seen) == 50:
                    done.set()
            ready.set()

        try:
            c.feed(f, numpy=False)
        except tc.TsdbError as e:
            result.append(e.code)

    done = threading.Event()
    t = threading.Thread(target=follow, daemon=True)
    t.start()
    assert ready.wait(60)  # the first position: the stream has begun
    with tc.Client("127.0.0.1", feed_server.port) as w:
        s = w.series("live")
        for i in range(50):
            w.insert_series(s, [T0 + i], [float(i)])
    assert done.wait(60)
    assert seen == [T0 + i for i in range(50)]
    assert feed_server.stop() == 0
    t.join(60)
    assert not t.is_alive() and result and result[0] in (tc.ERR_UNAVAILABLE, tc.ERR_IO)


def test_rights_and_positions_that_cannot_be_served(tmp_path):
    enable(tmp_path / "db")
    srv = Server(tmp_path, dir=tmp_path / "db", root_password=ROOT_PASSWORD)
    try:
        root = tc.Client("127.0.0.1", srv.port, user="root", password=ROOT_PASSWORD)
        for name in ("other.x", "mine.x"):
            root.insert_series(root.series(name), [T0], [1.0])
        root.user_create("eve", "eve-secret")
        root.grant("eve", "prefix:mine.", "read")
        eve = tc.Client("127.0.0.1", srv.port, user="eve", password="eve-secret")
        (ev,) = take(eve, 1, from_oldest=True)
        assert ev.name == "mine.x"
        k = ev.cursor
        ends = []
        with pytest.raises(tc.TsdbError) as e:
            root.feed(lambda ev: ends.append((ev.kind, ev.status)),
                      cursors=[tc.FeedCursor(k.feed_id ^ 1, k.event, k.check, k.volume)])
        assert e.value.code == tc.ERR_FEED_RESET and ("end", tc.ERR_FEED_RESET) in ends
    finally:
        assert srv.stop() == 0


def test_without_a_feed(server):
    c = tc.Client("127.0.0.1", server.port)
    with pytest.raises(tc.TsdbError) as e:
        c.feed(lambda ev: None)
    assert e.value.code == tc.ERR_INVALID
    assert c.feed_info()[0]["on"] is False


def test_durable_slots(feed_server):
    w = tc.Client("127.0.0.1", feed_server.port)
    s = w.series_create("slot.py", "float64")
    w.insert_series_values(s, [T0], [1.0])

    c = tc.Client("127.0.0.1", feed_server.port)
    start = c.feed_slot_create("py-slot", max_age_s=3600, max_bytes=16 << 20)
    assert len(start) == 1
    slots = c.feed_slot_list()
    assert len(slots) == 1 and slots[0]["name"] == "py-slot"

    w.insert_series_values(s, [T0 + 1000], [2.0])
    (ev1,) = take(c, 1, slot="py-slot")
    assert ev1.kind == "rows" and ev1.ts == [T0 + 1000] and ev1.slot_flags == 0
    c.feed_advance("py-slot", [ev1.cursor])

    w.insert_series_values(s, [T0 + 2000], [3.0])
    (ev2,) = take(c, 1, slot="py-slot")
    assert ev2.kind == "rows" and ev2.ts == [T0 + 2000]

    c.feed_slot_drop("py-slot")
    assert c.feed_slot_list() == []
