# SPDX-License-Identifier: Apache-2.0
"""Protocol 16 (v0.12.0) wire-format tests against a fake server."""

import socket
import struct
import threading

import tsdb_client
from tsdb_client import Client, TsdbError


def _spawn_fake(handler):
    lst = socket.socket()
    lst.bind(("127.0.0.1", 0))
    lst.listen(1)
    seen = []

    def serve():
        s, _ = lst.accept()
        f = s.makefile("rb")
        n = 0
        while hdr := f.read(9):
            length, rid, op = struct.unpack("<IIB", hdr)
            payload = f.read(length - 5)
            seen.append((op, payload))
            if op == 1:
                st, body = 0, struct.pack("<IHH", tsdb_client.PROTOCOL_VERSION, 0, 0)
            else:
                n += 1
                st, body = handler(op, payload, n)
            s.sendall(struct.pack("<IIBi", 9 + len(body), rid, 0, st) + body)
        s.close()
        lst.close()

    th = threading.Thread(target=serve, daemon=True)
    th.start()
    return lst.getsockname()[1], seen, th


def test_constants():
    assert tsdb_client.PROTOCOL_VERSION == 18
    assert tsdb_client.SERIES_UNIQUE_TS == 1
    assert tsdb_client.VALUE_TYPES == ["float32", "float64", "int64", "bool", "state", "counter"]


def test_series_create_flags_and_list_wire():
    sid = 0x1_0000_0007

    def handler(op, _p, _n):
        if op == 12:
            return 0, struct.pack("<Q", sid)
        if op == 53:
            return 0, struct.pack("<I", tsdb_client.SERIES_UNIQUE_TS)
        if op == 54:
            e1 = struct.pack("<QBBH", 0x1_0000_0001, 5, 0, 4) + b"hits"
            e2 = struct.pack("<QBBH", 0x1_0000_0002, 1, 1, 4) + b"temp"
            return 0, struct.pack("<QI", 0x2_0000_0001, 2) + e1 + e2
        return 0, b""

    port, seen, th = _spawn_fake(handler)
    with Client(port=port) as c:
        assert c.series_create("dup.metric", "float64") == sid
        assert c.series_create("uniq.metric", "int64", "/vol1", unique_ts=True) == sid
        assert c.counter_create("req.count") == sid
        assert c.series_flags(sid) == tsdb_client.SERIES_UNIQUE_TS
        page = c.series_list("app.", 50, 0)
        assert page["next_cursor"] == 0x2_0000_0001
        assert page["series"] == [
            {"id": 0x1_0000_0001, "value_type": "counter", "flags": 0, "unique_ts": False, "name": "hits"},
            {"id": 0x1_0000_0002, "value_type": "float64", "flags": 1, "unique_ts": True, "name": "temp"},
        ]
    th.join(5)

    assert seen[0][0] == 1 and len(seen[0][1]) == 20
    assert seen[0][1][:4] == struct.pack("<I", tsdb_client.PROTOCOL_VERSION) and seen[0][1][4:] != bytes(16)
    assert seen[1][0] == 12 and seen[1][1][:2] == bytes([1, 0])
    assert seen[2][0] == 12 and seen[2][1][:2] == bytes([2, 1])
    assert seen[3][0] == 12 and seen[3][1][:2] == bytes([5, 0])
    assert seen[4][0] == 53 and seen[4][1] == struct.pack("<Q", sid)
    assert seen[5][0] == 54 and seen[5][1] == struct.pack("<IHHQ", 50, 4, 0, 0) + b"app."


def test_counter_helpers_and_retry_attempt():
    def handler(op, _p, n):
        if op == 14 and n == 1:
            body = struct.pack("<HHBBIqIQ", 1, 1, 1, 0, 1, 0, 1, 1)
            return -11, body
        if op == 18:
            body = struct.pack("<IqQdddqqq", 1, 0, 3, 42.0, 1.0, 30.0, 42, 1, 30)
            return 0, body
        return 0, b""

    port, seen, th = _spawn_fake(handler)
    with Client(port=port) as c:
        c.set_compression(0)
        try:
            c.counter_add(10, 1000, -(1 << 63))
            raise AssertionError("expected error for INT64_MIN")
        except TsdbError:
            pass
        c.counter_add(10, 1000, 5)
        c.counter_increment(10, 1000)
        c.counter_add_batch(10, [2000, 2000], [10, 26])
        assert c.counter_total(10) == 42
    th.join(5)

    inserts = [p for op, p in seen if op == 14]
    assert len(inserts) == 4
    assert inserts[0][4] == 5 and inserts[0][5] == 4  # COUNTER, TSDB_IDEMP
    assert struct.unpack("<QII", inserts[0][16:32]) == (1, 0, 0)
    assert struct.unpack("<QII", inserts[1][16:32]) == (1, 1, 0)
    assert struct.unpack("<QII", inserts[2][16:32]) == (2, 0, 0)
    assert struct.unpack("<QII", inserts[3][16:32]) == (3, 0, 0)


def test_query_values_multi_counter_concat():
    lst = socket.socket()
    lst.bind(("127.0.0.1", 0))
    lst.listen(1)

    def serve():
        s, _ = lst.accept()
        f = s.makefile("rb")
        while hdr := f.read(9):
            length, rid, op = struct.unpack("<IIB", hdr)
            _payload = f.read(length - 5)
            if op == 1:
                body = struct.pack("<IHH", tsdb_client.PROTOCOL_VERSION, 0, 0)
                s.sendall(struct.pack("<IIBi", 9 + len(body), rid, 0, 0) + body)
            elif op == 23:
                # QUERY_MULTI: two counter series (type=5) + MULTI_END
                c0 = struct.pack("<IBBBBIqqqq", 0, 1, 5, 0, 0, 2, 1000, 2000, 5, -2)
                c1 = struct.pack("<IBBBBIqq", 1, 1, 5, 0, 0, 1, 3000, 10)
                end = struct.pack("<II", 0xFFFF_FFFF, 2)
                for b in (c0, c1, end):
                    s.sendall(struct.pack("<IIBi", 9 + len(b), rid, 0, 0) + b)
            else:
                s.sendall(struct.pack("<IIBi", 9, rid, 0, 0))
        s.close()
        lst.close()

    th = threading.Thread(target=serve, daemon=True)
    th.start()
    port = lst.getsockname()[1]

    with Client(port=port) as c:
        res = c.query_values_multi([1, 2], numpy=False)
        assert len(res) == 2
        ts0, v0 = res[0]
        ts1, v1 = res[1]
        assert list(ts0) == [1000, 2000]
        assert list(v0) == [5, -2]
        assert list(ts1) == [3000]
        assert list(v1) == [10]
    th.join(5)
