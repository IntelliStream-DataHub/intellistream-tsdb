// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.*;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Integration tests for Java TLS, mTLS, SNI, SCRAM-SHA-256-PLUS, automatic reconnect,
 * cluster-aware smart routing, and background topology refresh.
 */
class TlsRoutingTest {
    private static Path tsdbdBin() {
        String env = System.getenv("TSDBD");
        if (env != null && !env.isEmpty())
            return Path.of(env);
        return Path.of("../../build/tsdbd").toAbsolutePath().normalize();
    }

    private static Path tsdbCliBin() {
        String env = System.getenv("TSDB_CLI");
        if (env != null && !env.isEmpty())
            return Path.of(env);
        return Path.of("../../build/tsdb").toAbsolutePath().normalize();
    }

    private static void runCmd(List<String> args, String passEnv) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(args);
        if (passEnv != null)
            pb.environment().put("TSDB_PASSWORD", passEnv);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, p.waitFor(), "command failed: " + args + "\n" + out);
    }

    private record Pki(Path caCrt, Path srvCrt, Path srvKey, Path sni1Crt, Path sni1Key, Path sniwcCrt, Path sniwcKey,
            Path cliCrt, Path cliKey, Path rogueCa) {
    }

    private static Pki generatePki(Path base) throws Exception {
        Path pki = Files.createDirectories(base.resolve("pki"));
        Path caKey = pki.resolve("ca.key"), caCrt = pki.resolve("ca.crt");
        runCmd(List.of("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-keyout", caKey.toString(), "-out", caCrt.toString(), "-days", "2", "-subj",
                "/CN=tsdb-java-ca"), null);

        Path[] srv = signCert(pki, "server", "localhost", "DNS:localhost,IP:127.0.0.1", "serverAuth", caCrt, caKey);
        Path[] sni1 = signCert(pki, "sni1", "db1.tsdb.local", "DNS:db1.tsdb.local", "serverAuth", caCrt, caKey);
        Path[] sniwc = signCert(pki, "sniwc", "wc.tsdb.local", "DNS:*.wc.tsdb.local", "serverAuth", caCrt, caKey);
        Path[] cli = signCert(pki, "client", "java-client", "DNS:java-client", "clientAuth", caCrt, caKey);

        Path rogueKey = pki.resolve("rogue.key"), rogueCa = pki.resolve("rogue.crt");
        runCmd(List.of("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-keyout", rogueKey.toString(), "-out", rogueCa.toString(), "-days", "2", "-subj",
                "/CN=rogue-ca"), null);
        return new Pki(caCrt, srv[0], srv[1], sni1[0], sni1[1], sniwc[0], sniwc[1], cli[0], cli[1], rogueCa);
    }

    private static Path[] signCert(Path pki, String name, String cn, String san, String eku, Path caCrt, Path caKey)
            throws Exception {
        Path key = pki.resolve(name + ".key"), csr = pki.resolve(name + ".csr"), crt = pki.resolve(name + ".crt"),
                ext = pki.resolve(name + ".ext");
        Files.writeString(ext, "basicConstraints=CA:FALSE\nsubjectAltName=" + san + "\nextendedKeyUsage=" + eku + "\n");
        runCmd(List.of("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                "-keyout", key.toString(), "-out", csr.toString(), "-subj", "/CN=" + cn), null);
        runCmd(List.of("openssl", "x509", "-req", "-in", csr.toString(), "-CA", caCrt.toString(), "-CAkey",
                caKey.toString(), "-CAcreateserial", "-out", crt.toString(), "-days", "2", "-sha256", "-extfile",
                ext.toString()), null);
        return new Path[] { crt, key };
    }

    private record ProcHandle(Process proc, int port) implements AutoCloseable {
        @Override
        public void close() {
            if (proc.isAlive()) {
                proc.destroy();
                try {
                    if (!proc.waitFor(5, java.util.concurrent.TimeUnit.SECONDS))
                        proc.destroyForcibly().waitFor();
                } catch (InterruptedException e) {
                    proc.destroyForcibly();
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static ProcHandle startServer(Path dbDir, int port, List<String> extra) throws Exception {
        Files.createDirectories(dbDir);
        Path pf = dbDir.getParent().resolve("port-" + System.nanoTime());
        List<String> cmd = new ArrayList<>(List.of(
                tsdbdBin().toString(), "--no-config", "--dir", dbDir.toString(),
                "--listen", "127.0.0.1", "--port", Integer.toString(port), "--port-file", pf.toString(),
                "--no-fsync", "--exit-with-parent"));
        cmd.addAll(extra);
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        long pid = p.pid();
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(pf) && Files.size(pf) > 0) {
                String[] parts = Files.readString(pf).trim().split("\\s+");
                if (parts.length >= 2) {
                    int actual = Integer.parseInt(parts[0]);
                    long gotPid = Long.parseLong(parts[1]);
                    if (actual > 0 && gotPid == pid)
                        return new ProcHandle(p, actual);
                }
            }
            if (!p.isAlive()) {
                String log = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                fail("tsdbd exited early: " + log);
            }
            Thread.sleep(25);
        }
        p.destroyForcibly();
        fail("tsdbd did not write port file");
        return null;
    }

    @Test
    void tlsMtlsSniScramPlusAndClusterClient(@TempDir Path tmp) throws Exception {
        Pki pki = generatePki(tmp);
        Path db = Files.createDirectories(tmp.resolve("db"));
        runCmd(List.of(tsdbCliBin().toString(), db.toString(), "user", "add", "admin", "--superuser"), "java-s3cret");

        try (ProcHandle srv = startServer(db, 0, List.of(
                "--tls-cert", pki.srvCrt.toString(),
                "--tls-key", pki.srvKey.toString(),
                "--tls-ca", pki.caCrt.toString(),
                "--tls-client-auth", "require",
                "--tls-sni", "db1.tsdb.local=" + pki.sni1Crt + ":" + pki.sni1Key,
                "--tls-sni", "*.wc.tsdb.local=" + pki.sniwcCrt + ":" + pki.sniwcKey))) {

            // 1. Missing client cert rejected under mTLS
            ConnectOptions noCert = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.caCrt).sniHost("localhost"));
            assertThrows(TsdbException.class, () -> {
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, noCert)) {
                    c.series("fail");
                }
            });

            // 2. Wrong CA rejected
            ConnectOptions wrongCa = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.rogueCa).clientCertFile(pki.cliCrt, pki.cliKey)
                            .sniHost("localhost"));
            assertThrows(TsdbException.class, () -> {
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, wrongCa)) {
                    c.series("fail");
                }
            });

            // 3. Valid mTLS + default cert + SCRAM-SHA-256-PLUS + 5000 rows (multi-record TLS)
            ConnectOptions okOpts = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.caCrt).clientCertFile(pki.cliCrt, pki.cliKey)
                            .sniHost("localhost"));
            long sid;
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, okOpts)) {
                assertTrue(c.isTls());
                sid = c.series("java.tls.sensor");
                int n = 5000;
                long[] ts = new long[n];
                float[] vals = new float[n];
                for (int i = 0; i < n; i++) {
                    ts[i] = 1_700_000_000_000L + i * 1000L;
                    vals[i] = i * 0.5f;
                }
                c.insert(sid, ts, vals);
                Points pts = c.queryPoints(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(n, pts.size());
                assertEquals(4999 * 0.5f, pts.value(4999));
            }

            // 4. SNI exact match + SCRAM-SHA-256-PLUS bound to SNI cert
            ConnectOptions sni1Opts = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.caCrt).clientCertFile(pki.cliCrt, pki.cliKey)
                            .sniHost("db1.tsdb.local"));
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, sni1Opts)) {
                assertEquals(sid, c.series("java.tls.sensor", false));
            }

            // 5. SNI wildcard match + SCRAM-SHA-256-PLUS bound to wildcard cert
            ConnectOptions sniwcOpts = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.caCrt).clientCertFile(pki.cliCrt, pki.cliKey)
                            .sniHost("alpha.wc.tsdb.local"));
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, sniwcOpts)) {
                assertEquals(sid, c.series("java.tls.sensor", false));
            }

            // 6. Wrong SNI hostname rejected
            ConnectOptions wrongSni = ConnectOptions.defaults().user("admin").password("java-s3cret")
                    .tls(TlsOptions.defaults().caFile(pki.caCrt).clientCertFile(pki.cliCrt, pki.cliKey)
                            .sniHost("wrong.tsdb.local"));
            assertThrows(TsdbException.class, () -> {
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port, wrongSni)) {
                    c.series("java.tls.sensor", false);
                }
            });

            // 7. TsdbClusterClient over mTLS + background topology refresh
            ClusterOptions copts = ClusterOptions.defaults()
                    .connectOptions(okOpts)
                    .topologyRefresh(Duration.ofMillis(100))
                    .connectionsPerNode(2);
            try (TsdbClusterClient cluster = TsdbClusterClient.connect("127.0.0.1:" + srv.port, copts)) {
                long before = cluster.refreshCount();
                Thread.sleep(350);
                assertTrue(cluster.refreshCount() > before, "background topology refresh should have run");
                assertEquals("127.0.0.1:" + srv.port, cluster.routeForSeries(sid));
                long sid2 = cluster.seriesCreate("java.cluster.i64", ValueType.INT64, null);
                cluster.insertSeriesValues(sid2, new long[] { 10, 20 }, Column.ofLongs(100, 200));
                ValuePoints vp = cluster.queryValues(sid2, Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(2, vp.size());
                assertEquals(200L, vp.values().longs()[1]);
            }
        }
    }

    private static final class TcpProxy implements AutoCloseable {
        final ServerSocket server;
        final AtomicInteger targetPort;
        final AtomicBoolean dropReplies = new AtomicBoolean(false);
        final AtomicBoolean stop = new AtomicBoolean(false);
        final Thread acceptThread;

        TcpProxy(int initialPort) throws IOException {
            this.server = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
            this.server.setSoTimeout(50);
            this.targetPort = new AtomicInteger(initialPort);
            this.acceptThread = new Thread(this::acceptLoop, "test-tcp-proxy");
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        }

        int port() {
            return server.getLocalPort();
        }

        void setTarget(int p) {
            targetPort.set(p);
        }

        void setDropReplies(boolean drop) {
            dropReplies.set(drop);
        }

        private void acceptLoop() {
            while (!stop.get()) {
                Socket c2p;
                try {
                    c2p = server.accept();
                } catch (java.net.SocketTimeoutException e) {
                    continue;
                } catch (IOException e) {
                    break;
                }
                int dst = targetPort.get();
                if (dst <= 0) {
                    try {
                        c2p.close();
                    } catch (IOException ignored) {
                    }
                    continue;
                }
                Socket p2s;
                try {
                    p2s = new Socket("127.0.0.1", dst);
                } catch (IOException e) {
                    try {
                        c2p.close();
                    } catch (IOException ignored) {
                    }
                    continue;
                }
                Thread t1 = new Thread(() -> pipe(c2p, p2s, false));
                Thread t2 = new Thread(() -> pipe(p2s, c2p, true));
                t1.setDaemon(true);
                t2.setDaemon(true);
                t1.start();
                t2.start();
            }
        }

        private void pipe(Socket src, Socket dst, boolean isReply) {
            try {
                byte[] buf = new byte[65536];
                InputStream in = src.getInputStream();
                OutputStream out = dst.getOutputStream();
                int r;
                while ((r = in.read(buf)) > 0) {
                    if (isReply && dropReplies.get())
                        break;
                    out.write(buf, 0, r);
                    out.flush();
                }
            } catch (IOException ignored) {
            } finally {
                try {
                    dst.close();
                } catch (IOException ignored) {
                }
                try {
                    src.close();
                } catch (IOException ignored) {
                }
            }
        }

        @Override
        public void close() throws IOException {
            stop.set(true);
            server.close();
            try {
                acceptThread.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void autoReconnectAfterRestart(@TempDir Path tmp) throws Exception {
        Path db = Files.createDirectories(tmp.resolve("db_recon"));
        ProcHandle srv1 = startServer(db, 0, List.of("--no-auth"));
        ProcHandle srv2 = null;
        try (TcpProxy proxy = new TcpProxy(srv1.port)) {
            ConnectOptions opts = ConnectOptions.defaults().reconnect(
                    ReconnectOptions.enabled()
                            .initialBackoff(Duration.ofMillis(20))
                            .maxBackoff(Duration.ofMillis(100))
                            .maxAttempts(10));
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", proxy.port(), opts)) {
                long sid = c.series("java.recon");
                c.insert(sid, new long[] { 100, 200 }, new float[] { 1.5f, 2.5f });
                c.flush();

                proxy.setTarget(0);
                srv1.close();
                srv2 = startServer(db, 0, List.of("--no-auth"));
                proxy.setTarget(srv2.port);

                Points pts = c.queryPoints(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(2, pts.size());
                assertEquals(2.5f, pts.value(1));
                assertTrue(c.isOpen());

                c.insert(sid, new long[] { 300 }, new float[] { 3.5f });
                Points pts2 = c.queryPoints(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(3, pts2.size());
            }
        } finally {
            srv1.close();
            if (srv2 != null)
                srv2.close();
        }
    }

    @Test
    void autoReconnectNeverAcksLostPipelinedInserts(@TempDir Path tmp) throws Exception {
        Path db = Files.createDirectories(tmp.resolve("db_recon_pending"));
        ProcHandle srv1 = startServer(db, 0, List.of("--no-auth"));
        ProcHandle srv2 = null;
        try (TcpProxy proxy = new TcpProxy(srv1.port)) {
            ConnectOptions opts = ConnectOptions.defaults().reconnect(
                    ReconnectOptions.enabled()
                            .initialBackoff(Duration.ofMillis(20))
                            .maxBackoff(Duration.ofMillis(100))
                            .maxAttempts(10));
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", proxy.port(), opts)) {
                long sid = c.series("java.pending");
                c.insert(sid, new long[] { 100 }, new float[] { 1.0f });
                c.flush();

                // Drop the reply channel before pipelining insertAsync so the ACK is deterministically lost.
                proxy.setDropReplies(true);
                c.insertAsync(sid, new long[] { 200 }, new float[] { 2.0f });
                assertEquals(1, c.pending());

                proxy.setTarget(0);
                srv1.close();
                srv2 = startServer(db, 0, List.of("--no-auth"));
                proxy.setDropReplies(false);
                proxy.setTarget(srv2.port);

                // First await() and retried await() must both fail.
                assertThrows(TsdbException.class, c::await);
                assertThrows(TsdbException.class, c::await);

                // Even if another async insert triggers auto-reconnect in ready(), await() must STILL fail
                // because the earlier unacknowledged insert was lost.
                c.insertAsync(sid, new long[] { 300 }, new float[] { 3.0f });
                assertThrows(TsdbException.class, c::await);

                // Explicit reconnect() clears the sticky error and restores normal operation.
                c.reconnect();
                c.await();
            }
        } finally {
            srv1.close();
            if (srv2 != null)
                srv2.close();
        }
    }

    @Test
    void clusterMultiVolumeInsertPartitioning() throws Exception {
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicInteger rowsA = new AtomicInteger(0);
        AtomicInteger rowsB = new AtomicInteger(0);
        try (ServerSocket srvA = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
                ServerSocket srvB = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            srvA.setSoTimeout(50);
            srvB.setSoTimeout(50);
            String addrA = "127.0.0.1:" + srvA.getLocalPort();
            String addrB = "127.0.0.1:" + srvB.getLocalPort();
            Thread thA = new Thread(() -> acceptVolMock(srvA, stop, 0, addrA, addrB, rowsA));
            Thread thB = new Thread(() -> acceptVolMock(srvB, stop, 1, addrA, addrB, rowsB));
            thA.setDaemon(true);
            thB.setDaemon(true);
            thA.start();
            thB.start();
            try (TsdbClusterClient cluster = TsdbClusterClient.connect(addrA + "," + addrB,
                    ClusterOptions.defaults().topologyRefresh(Duration.ofSeconds(60)).compression(0))) {
                long sidV0 = (1L << 32) | 1L;
                long sidV1 = (2L << 32) | 1L;
                assertEquals(0, TsdbClusterClient.volumeOf(sidV0));
                assertEquals(1, TsdbClusterClient.volumeOf(sidV1));

                cluster.insert(new long[] { sidV0, sidV1, sidV0 }, new long[] { 10, 20, 30 },
                        new float[] { 1.0f, 2.0f, 3.0f });
                assertEquals(2, rowsA.get());
                assertEquals(1, rowsB.get());

                cluster.insertValues(new long[] { sidV1, sidV0, sidV1 }, new long[] { 40, 50, 60 },
                        Column.ofLongs(10L, 20L, 30L));
                assertEquals(3, rowsA.get());
                assertEquals(3, rowsB.get());

                // Unchecked exception inside exec must not leak pooled connections.
                for (int i = 0; i < 4; i++) {
                    assertThrows(IllegalArgumentException.class,
                            () -> cluster.insert(sidV0, new long[] { 1, 2 }, new float[] { 1.0f }));
                }
                cluster.insert(sidV0, new long[] { 70 }, new float[] { 7.0f });
                assertEquals(4, rowsA.get());
            } finally {
                stop.set(true);
                thA.join(2000);
                thB.join(2000);
            }
        }
    }

    private static void acceptVolMock(ServerSocket srv, AtomicBoolean stop, int ownVol, String addrA, String addrB,
            AtomicInteger rows) {
        while (!stop.get()) {
            try {
                Socket s = srv.accept();
                Thread t = new Thread(() -> serveVolMock(s, ownVol, addrA, addrB, rows));
                t.setDaemon(true);
                t.start();
            } catch (java.net.SocketTimeoutException ignored) {
            } catch (IOException e) {
                break;
            }
        }
    }

    private static boolean readExact(InputStream in, byte[] buf) throws IOException {
        int off = 0;
        while (off < buf.length) {
            int r = in.read(buf, off, buf.length - off);
            if (r < 0)
                return false;
            off += r;
        }
        return true;
    }

    private static void serveVolMock(Socket s, int ownVol, String addrA, String addrB, AtomicInteger rows) {
        try (s) {
            s.setSoTimeout(2000);
            InputStream in = s.getInputStream();
            OutputStream out = s.getOutputStream();
            byte[] hdr = new byte[9];
            while (readExact(in, hdr)) {
                ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                int flen = hb.getInt();
                int id = hb.getInt();
                int op = hb.get() & 0xff;
                byte[] body = new byte[Math.max(0, flen - 5)];
                if (body.length > 0 && !readExact(in, body))
                    return;
                if (op == 1) {
                    ByteBuffer p = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
                    p.putInt(Protocol.VERSION).putShort((short) 0).putShort((short) 1).put((byte) 13)
                            .put("SCRAM-SHA-256".getBytes(StandardCharsets.US_ASCII));
                    sendReply(out, id, 0, Arrays.copyOf(p.array(), p.position()));
                } else if (op == 48) {
                    ByteBuffer p = ByteBuffer.allocate(256).order(ByteOrder.LITTLE_ENDIAN);
                    p.putLong(1L).putInt(2);
                    byte[] ba = addrA.getBytes(StandardCharsets.UTF_8);
                    byte[] bb = addrB.getBytes(StandardCharsets.UTF_8);
                    p.putInt(1).put((byte) 1).putShort((short) ba.length).put(ba);
                    p.putInt(2).put((byte) 1).putShort((short) bb.length).put(bb);
                    p.putInt(2);
                    p.putShort((short) 0).put((byte) 1).put((byte) 0).putInt(1)
                            .put((byte) 0).put((byte) 0).putShort((short) 0xffff).putLong(0L).putInt(1).putShort((short) 0)
                            .putShort((short) ba.length).put(ba).putShort((short) 0)
                            .putShort((short) 0).putShort((short) 0).put((byte) 0).put((byte) 1);
                    p.putShort((short) 1).put((byte) 1).put((byte) 0).putInt(1)
                            .put((byte) 0).put((byte) 0).putShort((short) 0xffff).putLong(0L).putInt(2).putShort((short) 0)
                            .putShort((short) bb.length).put(bb).putShort((short) 0)
                            .putShort((short) 0).putShort((short) 0).put((byte) 0).put((byte) 1);
                    sendReply(out, id, 0, Arrays.copyOf(p.array(), p.position()));
                } else if (op == 4 || op == 14) {
                    ByteBuffer bb = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
                    int n = bb.getInt();
                    long expectedHi = ((long) ownVol + 1L) << 32;
                    if (op == 4 && bb.getLong(8) == -1L) {
                        int sOff = (16 + n * 12 + 7) & ~7;
                        for (int i = 0; i < n; i++) {
                            long sid = bb.getLong(sOff + i * 8);
                            if ((sid & 0xffff_ffff_0000_0000L) != expectedHi)
                                throw new AssertionError("routed to wrong volume owner");
                        }
                    }
                    rows.addAndGet(n);
                    sendReply(out, id, 0, new byte[0]);
                } else {
                    sendReply(out, id, -1, new byte[0]);
                }
            }
        } catch (IOException ignored) {
        }
    }

    @Test
    void clusterSmartRoutingMovedRedirect(@TempDir Path tmp) throws Exception {
        Path db = Files.createDirectories(tmp.resolve("db_route"));
        try (ProcHandle realSrv = startServer(db, 0, List.of("--no-auth"))) {
            String realAddr = "127.0.0.1:" + realSrv.port;
            long sid;
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", realSrv.port)) {
                sid = c.series("java.routed");
                c.insert(sid, new long[] { 10, 20 }, new float[] { 7.0f, 8.0f });
            }
            int vol = TsdbClusterClient.volumeOf(sid);

            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger movedSent = new AtomicInteger(0);
            try (ServerSocket fakeSrv = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                fakeSrv.setSoTimeout(50);
                String fakeAddr = "127.0.0.1:" + fakeSrv.getLocalPort();
                Thread acceptThread = new Thread(() -> {
                    while (!stop.get()) {
                        try {
                            Socket s = fakeSrv.accept();
                            Thread t = new Thread(() -> serveFake(s, vol, fakeAddr, realAddr, movedSent));
                            t.setDaemon(true);
                            t.start();
                        } catch (IOException ignored) {
                        }
                    }
                });
                acceptThread.setDaemon(true);
                acceptThread.start();
                try (TsdbClusterClient cluster = TsdbClusterClient.connect(fakeAddr,
                        ClusterOptions.defaults().topologyRefresh(Duration.ofSeconds(60)))) {
                    assertEquals(fakeAddr, cluster.routeForVolume(vol));
                    Points pts = cluster.queryPoints(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(2, pts.size());
                    assertEquals(8.0f, pts.value(1));
                    assertEquals(1, movedSent.get());
                    assertEquals(realAddr, cluster.routeForVolume(vol));

                    // Second query routes directly to realAddr with zero additional MOVEDs
                    Points pts2 = cluster.queryPoints(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(2, pts2.size());
                    assertEquals(1, movedSent.get(), "second query must route directly without MOVED");
                } finally {
                    stop.set(true);
                }
            }
        }
    }

    private static void sendReply(OutputStream out, int id, int status, byte[] payload) throws IOException {
        ByteBuffer b = ByteBuffer.allocate(13 + payload.length).order(ByteOrder.LITTLE_ENDIAN);
        b.putInt(9 + payload.length).putInt(id).put((byte) 0).putInt(status).put(payload);
        out.write(b.array());
        out.flush();
    }

    private static void serveFake(Socket s, int vol, String fakeAddr, String realAddr, AtomicInteger movedSent) {
        try (s) {
            s.setSoTimeout(2000);
            DataInputStream in = new DataInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            byte[] hdr = new byte[9];
            while (true) {
                in.readFully(hdr);
                ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                int flen = hb.getInt();
                int id = hb.getInt();
                byte op = hb.get();
                byte[] body = new byte[Math.max(0, flen - 5)];
                if (body.length > 0)
                    in.readFully(body);
                if (op == Protocol.OP_HELLO) {
                    byte[] mech = Protocol.SCRAM_SHA256.getBytes(StandardCharsets.US_ASCII);
                    ByteBuffer p = ByteBuffer.allocate(9 + mech.length).order(ByteOrder.LITTLE_ENDIAN);
                    p.putInt(Protocol.VERSION).putShort((short) 0).putShort((short) 1).put((byte) mech.length).put(mech);
                    sendReply(out, id, 0, p.array());
                } else if (op == Protocol.OP_TOPOLOGY) {
                    String owner = movedSent.get() > 0 ? realAddr : fakeAddr;
                    long gen = movedSent.get() > 0 ? 2L : 1L;
                    byte[] fa = fakeAddr.getBytes(StandardCharsets.US_ASCII);
                    byte[] ra = realAddr.getBytes(StandardCharsets.US_ASCII);
                    byte[] oa = owner.getBytes(StandardCharsets.US_ASCII);
                    ByteBuffer p = ByteBuffer.allocate(128 + fa.length + ra.length + oa.length)
                            .order(ByteOrder.LITTLE_ENDIAN);
                    p.putLong(gen).putInt(2);
                    p.putInt(1).put((byte) 1).putShort((short) fa.length).put(fa);
                    p.putInt(2).put((byte) 1).putShort((short) ra.length).put(ra);
                    p.putInt(1).putShort((short) vol).put((byte) 1).put((byte) 0).putInt((int) gen)
                            .put((byte) 0).put((byte) 0).putShort((short) 0xffff).putLong(0L)
                            .putInt(2).putShort((short) 0).putShort((short) oa.length).put(oa).putShort((short) 0)
                            .putShort((short) 0).putShort((short) 0).put((byte) 0).put((byte) 1);
                    byte[] arr = new byte[p.position()];
                    p.flip().get(arr);
                    sendReply(out, id, 0, arr);
                } else if (op == Protocol.OP_QUERY_RAW) {
                    movedSent.incrementAndGet();
                    byte[] ra = realAddr.getBytes(StandardCharsets.US_ASCII);
                    ByteBuffer p = ByteBuffer.allocate(5 + 2 + 13 + ra.length).order(ByteOrder.LITTLE_ENDIAN);
                    p.put((byte) 1).putInt(0);
                    p.putShort((short) 1).putShort((short) vol).putInt(2).put((byte) 0).putInt(2)
                            .putShort((short) ra.length).put(ra);
                    sendReply(out, id, Status.ERR_MOVED, p.array());
                } else {
                    sendReply(out, id, Status.ERR_INVALID, new byte[0]);
                    return;
                }
            }
        } catch (IOException ignored) {
        }
    }

    @Test
    void clusterTopologyHashGenerationUpdatesRoute() throws Exception {
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicInteger phase = new AtomicInteger(0);
        try (ServerSocket srv = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            srv.setSoTimeout(50);
            String srvAddr = "127.0.0.1:" + srv.getLocalPort();
            String altAddr = "127.0.0.1:19999";
            Thread th = new Thread(() -> {
                while (!stop.get()) {
                    try {
                        Socket s = srv.accept();
                        Thread t = new Thread(() -> {
                            try (s) {
                                s.setSoTimeout(2000);
                                InputStream in = s.getInputStream();
                                OutputStream out = s.getOutputStream();
                                byte[] hdr = new byte[9];
                                while (readExact(in, hdr)) {
                                    ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                                    int flen = hb.getInt();
                                    int id = hb.getInt();
                                    int op = hb.get() & 0xff;
                                    byte[] body = new byte[Math.max(0, flen - 5)];
                                    if (body.length > 0 && !readExact(in, body))
                                        return;
                                    if (op == Protocol.OP_HELLO) {
                                        byte[] mech = Protocol.SCRAM_SHA256.getBytes(StandardCharsets.US_ASCII);
                                        ByteBuffer p = ByteBuffer.allocate(9 + mech.length).order(ByteOrder.LITTLE_ENDIAN);
                                        p.putInt(Protocol.VERSION).putShort((short) 0).putShort((short) 1)
                                                .put((byte) mech.length).put(mech);
                                        sendReply(out, id, 0, p.array());
                                    } else if (op == Protocol.OP_TOPOLOGY) {
                                        int ph = phase.get();
                                        long gen;
                                        int ep;
                                        String owner;
                                        if (ph == 0) {
                                            gen = 0xffff_0000_0000_0001L;
                                            ep = 1;
                                            owner = srvAddr;
                                        } else if (ph == 1) {
                                            gen = 7L; // numerically smaller FNV-1a hash, higher epoch!
                                            ep = 2;
                                            owner = altAddr;
                                        } else {
                                            gen = 0xffff_ffff_0000_0009L; // larger hash, stale lower epoch!
                                            ep = 1;
                                            owner = srvAddr;
                                        }
                                        byte[] sb = srvAddr.getBytes(StandardCharsets.US_ASCII);
                                        byte[] ob = owner.getBytes(StandardCharsets.US_ASCII);
                                        ByteBuffer p = ByteBuffer.allocate(128 + sb.length + ob.length)
                                                .order(ByteOrder.LITTLE_ENDIAN);
                                        p.putLong(gen).putInt(1);
                                        p.putInt(1).put((byte) 1).putShort((short) sb.length).put(sb);
                                        p.putInt(1).putShort((short) 0).put((byte) 1).put((byte) 0).putInt(ep)
                                                .put((byte) 0).put((byte) 0).putShort((short) 0xffff).putLong(0L)
                                                .putInt(1).putShort((short) 0).putShort((short) ob.length).put(ob)
                                                .putShort((short) 0)
                                                .putShort((short) 0).putShort((short) 0).put((byte) 0).put((byte) 1);
                                        sendReply(out, id, 0, Arrays.copyOf(p.array(), p.position()));
                                    } else {
                                        return;
                                    }
                                }
                            } catch (IOException ignored) {
                            }
                        });
                        t.setDaemon(true);
                        t.start();
                    } catch (java.net.SocketTimeoutException ignored) {
                    } catch (IOException e) {
                        break;
                    }
                }
            });
            th.setDaemon(true);
            th.start();
            try (TsdbClusterClient cluster = TsdbClusterClient.connect(srvAddr,
                    ClusterOptions.defaults().topologyRefresh(Duration.ofSeconds(60)))) {
                assertEquals(srvAddr, cluster.routeForVolume(0));
                phase.set(1);
                cluster.refreshTopology();
                assertEquals(altAddr, cluster.routeForVolume(0),
                        "smaller FNV-1a generation hash with higher epoch must update route");
                phase.set(2);
                cluster.refreshTopology();
                assertEquals(altAddr, cluster.routeForVolume(0),
                        "stale lower volume epoch must not overwrite fresher leader");
            } finally {
                stop.set(true);
                th.join(2000);
            }
        }
    }
}
