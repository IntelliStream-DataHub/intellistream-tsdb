# SPDX-License-Identifier: Apache-2.0
"""Integration tests for Python Client, Pool, and ClusterClient: TLS, mTLS, SNI,
SCRAM-SHA-256-PLUS, automatic reconnect, smart routing, and background topology refresh."""

import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

import tsdb_client as tc


ROOT = Path(__file__).resolve().parents[3]
TSDBD = os.environ.get("TSDBD", str(ROOT / "build" / "tsdbd"))
TSDB_CLI = os.environ.get("TSDB_CLI", str(ROOT / "build" / "tsdb"))


def _openssl(*args):
    subprocess.run(["openssl", *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def _make_pki(base: Path) -> dict:
    pki = base / "pki"
    pki.mkdir(parents=True, exist_ok=True)
    ca_key, ca_crt = pki / "ca.key", pki / "ca.crt"
    _openssl(
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", str(ca_key), "-out", str(ca_crt), "-days", "2", "-subj", "/CN=tsdb-py-ca",
    )

    def sign(name, cn, san, eku):
        key, csr, crt, ext = pki / f"{name}.key", pki / f"{name}.csr", pki / f"{name}.crt", pki / f"{name}.ext"
        ext.write_text(f"basicConstraints=CA:FALSE\nsubjectAltName={san}\nextendedKeyUsage={eku}\n")
        _openssl(
            "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(key), "-out", str(csr), "-subj", f"/CN={cn}",
        )
        _openssl(
            "x509", "-req", "-in", str(csr), "-CA", str(ca_crt), "-CAkey", str(ca_key),
            "-CAcreateserial", "-out", str(crt), "-days", "2", "-sha256", "-extfile", str(ext),
        )
        return str(crt), str(key)

    srv_crt, srv_key = sign("server", "localhost", "DNS:localhost,IP:127.0.0.1", "serverAuth")
    sni1_crt, sni1_key = sign("sni1", "db1.tsdb.local", "DNS:db1.tsdb.local", "serverAuth")
    cli_crt, cli_key = sign("client", "py-client", "DNS:py-client", "clientAuth")
    return {
        "ca": str(ca_crt),
        "srv_crt": srv_crt,
        "srv_key": srv_key,
        "sni1_crt": sni1_crt,
        "sni1_key": sni1_key,
        "cli_crt": cli_crt,
        "cli_key": cli_key,
    }


def _start_tsdbd(db_dir: Path, port: int = 0, extra=()):
    db_dir.mkdir(parents=True, exist_ok=True)
    pf = db_dir.parent / f"port-{os.getpid()}-{time.monotonic_ns()}"
    proc = subprocess.Popen(
        [
            TSDBD, "--no-config", "--dir", str(db_dir),
            "--listen", "127.0.0.1", "--port", str(port), "--port-file", str(pf),
            "--no-fsync", "--exit-with-parent", *extra,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if pf.exists() and pf.stat().st_size > 0:
            parts = pf.read_text().split()
            if len(parts) >= 2 and int(parts[0]) > 0 and int(parts[1]) == proc.pid:
                return proc, int(parts[0])
        if proc.poll() is not None:
            raise RuntimeError(f"tsdbd exited early: {proc.stderr.read().decode(errors='replace')}")
        time.sleep(0.02)
    proc.kill()
    raise RuntimeError("tsdbd did not write port file")


def _stop_proc(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


class TestTlsAndClusterRouting(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="tsdb-py-tls-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_tls_mtls_sni_pool_and_cluster_client(self):
        pki = _make_pki(self.tmp)
        db_dir = self.tmp / "db"
        db_dir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ, TSDB_PASSWORD="py-s3cret")
        subprocess.run([TSDB_CLI, str(db_dir), "user", "add", "admin", "--superuser"], env=env, check=True)

        proc, port = _start_tsdbd(
            db_dir,
            extra=[
                "--tls-cert", pki["srv_crt"],
                "--tls-key", pki["srv_key"],
                "--tls-ca", pki["ca"],
                "--tls-client-auth", "require",
                "--tls-sni", f"db1.tsdb.local={pki['sni1_crt']}:{pki['sni1_key']}",
            ],
        )
        try:
            # Missing client cert must fail
            with self.assertRaises(tc.TsdbError):
                tc.Client("127.0.0.1", port, user="admin", password="py-s3cret",
                          ca_file=pki["ca"], sni_host="localhost")

            # Valid mTLS + default cert + SCRAM-SHA-256-PLUS
            with tc.Client(
                "127.0.0.1", port, user="admin", password="py-s3cret",
                ca_file=pki["ca"], cert_file=pki["cli_crt"], key_file=pki["cli_key"], sni_host="localhost",
            ) as c:
                self.assertTrue(c.is_tls)
                sid = c.series("py.tls.metric")
                c.insert_series(sid, [1000, 2000, 3000], [1.5, 2.5, 3.5])
                ts, vals = c.query_raw(sid, numpy=False)
                self.assertEqual(ts, [1000, 2000, 3000])
                self.assertEqual(vals, [1.5, 2.5, 3.5])

            # SNI exact match + SCRAM-SHA-256-PLUS bound to SNI cert
            with tc.Client(
                "127.0.0.1", port, user="admin", password="py-s3cret",
                ca_file=pki["ca"], cert_file=pki["cli_crt"], key_file=pki["cli_key"], sni_host="db1.tsdb.local",
            ) as c:
                self.assertEqual(c.series("py.tls.metric", create=False), sid)

            # Pool over mTLS
            with tc.Pool(
                "127.0.0.1", port, connections=2, user="admin", password="py-s3cret",
                ca_file=pki["ca"], cert_file=pki["cli_crt"], key_file=pki["cli_key"], sni_host="localhost",
            ) as pool:
                b = pool.query_agg_many([sid], 0, 10_000, 0)
                self.assertEqual(len(b), 1)

            # ClusterClient over mTLS + background topology refresh
            with tc.ClusterClient(
                f"127.0.0.1:{port}",
                connections_per_node=2,
                topology_refresh_s=0.1,
                user="admin",
                password="py-s3cret",
                ca_file=pki["ca"],
                cert_file=pki["cli_crt"],
                key_file=pki["cli_key"],
                sni_host="localhost",
            ) as cc:
                before = cc.refresh_count
                time.sleep(0.35)
                self.assertGreater(cc.refresh_count, before)
                self.assertEqual(cc.route_for_series(sid), f"127.0.0.1:{port}")
                sid2 = cc.series_create("py.cluster.i64", "int64")
                cc.insert_series(sid2, [10, 20], [100, 200])
                ts, vals = cc.query_values(sid2, numpy=False)
                self.assertEqual(ts, [10, 20])
                self.assertEqual(vals, [100, 200])
        finally:
            _stop_proc(proc)

    def _make_proxy(self, initial_port: int):
        """Stable ephemeral TCP forwarder so reconnect tests never reuse a tsdbd port."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        proxy_port = srv.getsockname()[1]
        srv.listen(16)
        srv.settimeout(0.05)
        target = [initial_port]
        drop_replies = [False]
        stop = threading.Event()

        def pipe(src, dst, is_reply):
            try:
                while True:
                    data = src.recv(65536)
                    if not data:
                        break
                    if is_reply and drop_replies[0]:
                        break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        def accept_loop():
            while not stop.is_set():
                try:
                    c2p, _ = srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                dst_port = target[0]
                if dst_port is None:
                    c2p.close()
                    continue
                try:
                    p2s = socket.create_connection(("127.0.0.1", dst_port), timeout=2.0)
                except OSError:
                    c2p.close()
                    continue
                threading.Thread(target=pipe, args=(c2p, p2s, False), daemon=True).start()
                threading.Thread(target=pipe, args=(p2s, c2p, True), daemon=True).start()

        th = threading.Thread(target=accept_loop, daemon=True)
        th.start()
        return proxy_port, target, drop_replies, stop, srv, th

    def test_auto_reconnect_after_restart(self):
        db_dir = self.tmp / "db_recon"
        proc, p1 = _start_tsdbd(db_dir, extra=["--no-auth"])
        proxy_port, target, _drop, stop, srv, th = self._make_proxy(p1)
        proc2 = None
        try:
            c = tc.Client(
                "127.0.0.1", proxy_port, auto_reconnect=True,
                reconnect_initial_ms=20, reconnect_max_ms=100, reconnect_max_attempts=10,
            )
            sid = c.series("py.recon")
            c.insert_series(sid, [100, 200], [4.0, 5.0])
            c.flush()

            target[0] = None
            _stop_proc(proc)
            proc2, p2 = _start_tsdbd(db_dir, extra=["--no-auth"])
            target[0] = p2

            ts, vals = c.query_raw(sid, numpy=False)
            self.assertEqual(ts, [100, 200])
            self.assertEqual(vals, [4.0, 5.0])
            c.insert_series(sid, [300], [6.0])
            ts2, _ = c.query_raw(sid, numpy=False)
            self.assertEqual(ts2, [100, 200, 300])
            c.close()
        finally:
            stop.set()
            srv.close()
            th.join(timeout=2)
            _stop_proc(proc)
            if proc2 is not None:
                _stop_proc(proc2)

    def test_auto_reconnect_never_acks_lost_pipelined_inserts(self):
        db_dir = self.tmp / "db_recon_pending"
        proc, p1 = _start_tsdbd(db_dir, extra=["--no-auth"])
        proxy_port, target, drop_replies, stop, srv, th = self._make_proxy(p1)
        proc2 = None
        try:
            c = tc.Client(
                "127.0.0.1", proxy_port, auto_reconnect=True,
                reconnect_initial_ms=20, reconnect_max_ms=100, reconnect_max_attempts=10,
            )
            sid = c.series("py.pending")
            c.insert_series(sid, [100], [1.0])
            c.flush()

            drop_replies[0] = True
            c.insert_series_async(sid, [200], [2.0])
            self.assertEqual(c.pending, 1)
            target[0] = None
            _stop_proc(proc)
            proc2, p2 = _start_tsdbd(db_dir, extra=["--no-auth"])
            drop_replies[0] = False
            target[0] = p2

            with self.assertRaises(tc.TsdbError):
                c.wait()
            with self.assertRaises(tc.TsdbError):
                c.wait()
            # Even after a read auto-reconnects, wait() still reports the lost pending insert until reconnect().
            c.query_raw(sid, numpy=False)
            with self.assertRaises(tc.TsdbError):
                c.wait()
            c.reconnect()
            c.wait()
            c.close()
        finally:
            stop.set()
            srv.close()
            th.join(timeout=2)
            _stop_proc(proc)
            if proc2 is not None:
                _stop_proc(proc2)

    def test_cluster_smart_routing_moved_redirect(self):
        db_dir = self.tmp / "db_route"
        proc, real_port = _start_tsdbd(db_dir, extra=["--no-auth"])
        real_addr = f"127.0.0.1:{real_port}"
        try:
            with tc.Client("127.0.0.1", real_port) as c:
                sid = c.series("py.routed")
                c.insert_series(sid, [1, 2], [9.0, 10.0])
            vol = ((sid >> 32) - 1) & 0xffff

            # Fake seed node that advertises itself as owner of `vol`, then sends MOVED -> real_addr
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            fake_port = srv.getsockname()[1]
            fake_addr = f"127.0.0.1:{fake_port}"
            srv.listen(8)
            srv.settimeout(0.05)

            stop = threading.Event()
            moved_count = [0]

            def send_reply(conn, rid, status, payload):
                conn.sendall(struct.pack("<IIBi", 9 + len(payload), rid, 0, status) + payload)

            def serve_conn(conn):
                conn.settimeout(2.0)
                try:
                    while True:
                        hdr = b""
                        while len(hdr) < 9:
                            chunk = conn.recv(9 - len(hdr))
                            if not chunk:
                                return
                            hdr += chunk
                        flen, rid, op = struct.unpack("<IIB", hdr)
                        need = max(0, flen - 5)
                        body = b""
                        while len(body) < need:
                            chunk = conn.recv(need - len(body))
                            if not chunk:
                                return
                            body += chunk
                        if op == 1:  # HELLO
                            send_reply(conn, rid, 0, struct.pack("<IHHB", tc.PROTOCOL_VERSION, 0, 1, 13) + b"SCRAM-SHA-256")
                        elif op == 48:  # TOPOLOGY
                            owner = real_addr if moved_count[0] > 0 else fake_addr
                            gen = 2 if moved_count[0] > 0 else 1
                            p = bytearray(struct.pack("<QI", gen, 2))
                            for nid, a in [(1, fake_addr), (2, real_addr)]:
                                ab = a.encode()
                                p += struct.pack("<IBH", nid, 1, len(ab)) + ab
                            ob = owner.encode()
                            p += struct.pack("<IHBBIBBHqIHH", 1, vol, 1, 0, gen, 0, 0, 0xffff, 0, 2, 0, len(ob)) + ob
                            p += struct.pack("<HhhBB", 0, 0, 0, 0, 1)
                            send_reply(conn, rid, 0, bytes(p))
                        elif op == 5:  # QUERY_RAW -> MOVED
                            moved_count[0] += 1
                            rb = real_addr.encode()
                            p = struct.pack("<BIHHIBIH", 1, 0, 1, vol, 2, 0, 2, len(rb)) + rb
                            send_reply(conn, rid, -10, p)
                        else:
                            send_reply(conn, rid, -1, b"")
                            return
                except OSError:
                    return
                finally:
                    conn.close()

            def accept_loop():
                while not stop.is_set():
                    try:
                        conn, _ = srv.accept()
                        threading.Thread(target=serve_conn, args=(conn,), daemon=True).start()
                    except socket.timeout:
                        continue
                    except OSError:
                        break

            t = threading.Thread(target=accept_loop, daemon=True)
            t.start()
            try:
                with tc.ClusterClient(fake_addr, topology_refresh_s=60.0) as cc:
                    self.assertEqual(cc.route_for_volume(vol), fake_addr)
                    ts, vals = cc.query_raw(sid, numpy=False)
                    self.assertEqual(ts, [1, 2])
                    self.assertEqual(vals, [9.0, 10.0])
                    self.assertEqual(moved_count[0], 1)
                    self.assertEqual(cc.route_for_volume(vol), real_addr)
                    # Second query goes directly to real_addr without hitting fake_addr
                    ts2, _ = cc.query_raw(sid, numpy=False)
                    self.assertEqual(ts2, [1, 2])
                    self.assertEqual(moved_count[0], 1)
            finally:
                stop.set()
                srv.close()
                t.join(timeout=2)
        finally:
            _stop_proc(proc)

    def test_cluster_topology_hash_generation_updates_route(self):
        """Topology generation is an FNV-1a hash: a smaller generation with higher epoch must update the route."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv_addr = f"127.0.0.1:{srv.getsockname()[1]}"
        srv.listen(8)
        srv.settimeout(0.05)

        alt_addr = "127.0.0.1:19999"
        phase = [0]
        stop = threading.Event()

        def send_reply(conn, rid, status, payload):
            conn.sendall(struct.pack("<IIBi", 9 + len(payload), rid, 0, status) + payload)

        def serve_conn(conn):
            try:
                conn.settimeout(2.0)
                while True:
                    hdr = b""
                    while len(hdr) < 9:
                        c = conn.recv(9 - len(hdr))
                        if not c:
                            return
                        hdr += c
                    flen, rid, op = struct.unpack("<IIB", hdr)
                    need = max(0, flen - 5)
                    body = b""
                    while len(body) < need:
                        c = conn.recv(need - len(body))
                        if not c:
                            return
                        body += c
                    if op == 1:
                        send_reply(conn, rid, 0, struct.pack("<IHHB", tc.PROTOCOL_VERSION, 0, 1, 13) + b"SCRAM-SHA-256")
                    elif op == 48:
                        ph = phase[0]
                        if ph == 0:
                            gen, ep, owner = 0xffff000000000001, 1, srv_addr
                        elif ph == 1:
                            gen, ep, owner = 7, 2, alt_addr
                        else:
                            gen, ep, owner = 0xffffffff00000009, 1, srv_addr
                        p = bytearray(struct.pack("<QI", gen, 1))
                        sb = srv_addr.encode()
                        p += struct.pack("<IBH", 1, 1, len(sb)) + sb
                        ob = owner.encode()
                        p += struct.pack("<IHBBIBBHqIHH", 1, 0, 1, 0, ep, 0, 0, 0xffff, 0, 1, 0, len(ob)) + ob
                        p += struct.pack("<HhhBB", 0, 0, 0, 0, 1)
                        send_reply(conn, rid, 0, bytes(p))
                    else:
                        return
            except OSError:
                return
            finally:
                conn.close()

        def accept_loop():
            while not stop.is_set():
                try:
                    c, _ = srv.accept()
                    threading.Thread(target=serve_conn, args=(c,), daemon=True).start()
                except socket.timeout:
                    continue
                except OSError:
                    break

        t = threading.Thread(target=accept_loop, daemon=True)
        t.start()
        try:
            with tc.ClusterClient(srv_addr, topology_refresh_s=60.0) as cc:
                self.assertEqual(cc.route_for_volume(0), srv_addr)
                phase[0] = 1
                cc.refresh_topology()
                self.assertEqual(cc.route_for_volume(0), alt_addr)
                phase[0] = 2
                cc.refresh_topology()
                self.assertEqual(cc.route_for_volume(0), alt_addr)
        finally:
            stop.set()
            srv.close()
            t.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
