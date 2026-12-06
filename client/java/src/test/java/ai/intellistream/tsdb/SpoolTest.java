// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.BitSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

class SpoolTest {
    @Test
    void crc32cStandardVector() {
        byte[] b = "123456789".getBytes(StandardCharsets.US_ASCII);
        assertEquals(0xe3069283, TsdbSpool.crc32c(b, 0, b.length));
        assertEquals(0, TsdbSpool.crc32c(new byte[0], 0, 0));
    }

    @Test
    void onlineAllTypesAndNulls() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-types");
        Path sdir = root.resolve("spool");
        try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
            String addr = "127.0.0.1:" + s.port;
            SpoolOptions opts = SpoolOptions.of(sdir)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(100));

            try (TsdbSpool sp = TsdbSpool.open(addr, opts)) {
                sp.write("s.f32", new long[] { 1000, 2000, 3000 }, new float[] { 1.5f, 2.5f, 3.5f });
                sp.write("s.f32", new long[] { 2000 }, new float[] { 20.5f });

                BitSet nulls = new BitSet(3);
                nulls.set(1);
                sp.write("s.f64", new long[] { 1000, 2000, 3000 },
                        Column.ofDoubles(1.25, 0.0, 3.75).withNulls(nulls));
                sp.write("s.i64", new long[] { 1000, 2000, 3000 },
                        Column.ofLongs(-42L, 0L, 9_000_000_000_000L).withNulls(nulls));
                sp.write("s.bool", new long[] { 1000, 2000, 3000 },
                        Column.ofBools(true, false, false).withNulls(nulls));
                sp.write("s.state", new long[] { 1000, 2000, 3000 }, Column.ofStates(1, 2, 1));
                sp.write("s.f32", new long[0], new float[0]);

                sp.flush(Duration.ofSeconds(10));
                SpoolStats st = sp.stats();
                assertEquals(0, st.queuedRecords());
                assertEquals(0, st.queuedBytes());
                assertEquals(6, st.drainedRecords());
                assertEquals(0, st.droppedRecords());
                assertEquals(0, st.rejectedRecords());
                assertTrue(st.connected());
            }

            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                Points pts = c.queryPoints(c.series("s.f32", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(3, pts.size());
                assertEquals(1.5f, pts.value(0));
                assertEquals(20.5f, pts.value(1));
                assertEquals(3.5f, pts.value(2));

                ValuePoints f64 = c.queryValues(c.series("s.f64", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(3, f64.size());
                assertFalse(f64.values().isNull(0));
                assertEquals(1.25, f64.values().doubles()[0]);
                assertTrue(f64.values().isNull(1));
                assertFalse(f64.values().isNull(2));
                assertEquals(3.75, f64.values().doubles()[2]);

                ValuePoints i64 = c.queryValues(c.series("s.i64", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(-42L, i64.values().longs()[0]);
                assertTrue(i64.values().isNull(1));
                assertEquals(9_000_000_000_000L, i64.values().longs()[2]);

                ValuePoints bools = c.queryValues(c.series("s.bool", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertTrue(bools.values().bools()[0]);
                assertTrue(bools.values().isNull(1));
                assertFalse(bools.values().bools()[2]);

                ValuePoints states = c.queryValues(c.series("s.state", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(1, states.values().states()[0]);
                assertEquals(2, states.values().states()[1]);
                assertEquals(1, states.values().states()[2]);
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void offlineSpillReopenAndFreshServer() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-offline");
        Path sdir = root.resolve("spool");
        SpoolOptions opts = SpoolOptions.of(sdir)
                .maxBytes(256 * 1024)
                .memBytes(2048)
                .segmentBytes(8192)
                .initialBackoff(Duration.ofMillis(20))
                .maxBackoff(Duration.ofMillis(80));
        try {
            TsdbSpool sp;
            try (TsdbServer s1 = TsdbServer.start(root.resolve("db1"))) {
                sp = TsdbSpool.open("127.0.0.1:" + s1.port, opts);
                sp.write("pump.flow", new long[] { 10_000L }, new float[] { 1.0f });
                sp.flush(Duration.ofSeconds(5));
            }
            // Server 1 is stopped -> offline outage
            try (sp) {
                for (int i = 0; i < 200; i++) {
                    long[] ts = new long[10];
                    float[] vals = new float[10];
                    for (int j = 0; j < 10; j++) {
                        ts[j] = 20_000L + (long) i * 10 + j;
                        vals[j] = i * 10 + j;
                    }
                    sp.write("pump.flow", ts, vals);
                }
                SpoolStats st = sp.stats();
                assertEquals(200, st.queuedRecords());
                assertTrue(st.diskBytes() > 0);
                assertTrue(st.diskSegments() >= 2);
                assertEquals(0, st.memBytes());

                TsdbException te = assertThrows(TsdbException.class, () -> sp.flush(Duration.ofMillis(100)));
                assertEquals(Status.ERR_IO, te.status());
            }

            // Reopen against fresh server 2 with different SeriesIds
            try (TsdbServer s2 = TsdbServer.start(root.resolve("db2"))) {
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s2.port)) {
                    c.series("other.series.first");
                }
                try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s2.port, opts)) {
                    sp2.flush(Duration.ofSeconds(10));
                    SpoolStats st2 = sp2.stats();
                    assertEquals(0, st2.queuedRecords());
                    assertEquals(0, st2.diskSegments());
                    assertEquals(200, st2.drainedRecords());
                    assertEquals(0, st2.corruptFrames());
                }
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s2.port)) {
                    Points pts = c.queryPoints(c.series("pump.flow", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(2000, pts.size());
                    assertEquals(20_000L, pts.timestamp(0));
                    assertEquals(0.0f, pts.value(0));
                    assertEquals(21_999L, pts.timestamp(1999));
                    assertEquals(1999.0f, pts.value(1999));
                }
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void corruptTailAndDropOldestNoResurrect() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-drop");
        Path sdir = root.resolve("spool");
        SpoolOptions opts = SpoolOptions.of(sdir)
                .maxBytes(2048)
                .memBytes(512)
                .segmentBytes(4096)
                .fullPolicy(SpoolPolicy.DROP_OLDEST)
                .initialBackoff(Duration.ofSeconds(5))
                .maxBackoff(Duration.ofSeconds(5));
        try {
            long kept;
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts)) {
                for (int i = 0; i < 50; i++) {
                    long[] ts = new long[10];
                    float[] vals = new float[10];
                    for (int j = 0; j < 10; j++) {
                        ts[j] = 1000L + (long) i * 10 + j;
                        vals[j] = i * 10 + j;
                    }
                    sp.write("drop.test", ts, vals);
                }
                SpoolStats st = sp.stats();
                assertTrue(st.queuedBytes() <= 2048);
                assertTrue(st.droppedRecords() > 0);
                assertEquals(50, st.queuedRecords() + st.droppedRecords());
                kept = st.queuedRecords();
            }

            // Corrupt last byte of newest segment
            Path newestSeg;
            try (var stream = Files.list(sdir)) {
                newestSeg = stream.filter(p -> p.getFileName().toString().startsWith("seg-"))
                        .sorted().reduce((a, b) -> b).orElseThrow();
            }
            byte[] raw = Files.readAllBytes(newestSeg);
            raw[raw.length - 1] ^= (byte) 0xff;
            Files.write(newestSeg, raw);

            try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
                SpoolOptions opts2 = opts.initialBackoff(Duration.ofMillis(20)).maxBackoff(Duration.ofMillis(80));
                try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, opts2)) {
                    sp2.flush(Duration.ofSeconds(10));
                    SpoolStats st2 = sp2.stats();
                    assertEquals(1, st2.corruptFrames());
                    assertEquals(kept - 1, st2.drainedRecords());
                    assertEquals(0, st2.queuedRecords());
                }
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void blockPolicyAndLockAndAuthAndPermanentRejection() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-block");
        Path blockDir = root.resolve("block_spool");
        Path authDir = root.resolve("auth_spool");
        try {
            SpoolOptions blockOpts = SpoolOptions.of(blockDir)
                    .maxBytes(300)
                    .memBytes(300)
                    .fullPolicy(SpoolPolicy.BLOCK)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));

            TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", blockOpts);
            TsdbException locked = assertThrows(TsdbException.class, () -> TsdbSpool.open("127.0.0.1:1", blockOpts));
            assertEquals(Status.ERR_LOCKED, locked.status());

            long[] ts = new long[10];
            float[] vals = new float[10];
            for (int i = 0; i < 10; i++) {
                ts[i] = 1000L + i;
                vals[i] = i;
            }
            sp.write("block.test", ts, vals);

            CountDownLatch started = new CountDownLatch(1);
            AtomicReference<Throwable> err = new AtomicReference<>();
            Thread writer = new Thread(() -> {
                started.countDown();
                try {
                    long[] ts2 = new long[10];
                    for (int i = 0; i < 10; i++)
                        ts2[i] = 50_000L + i;
                    sp.write("block.test", ts2, vals);
                } catch (Throwable t) {
                    err.set(t);
                }
            });
            writer.start();
            assertTrue(started.await(2, TimeUnit.SECONDS));
            Thread.sleep(50);
            assertTrue(writer.isAlive());

            sp.close();
            writer.join(5000);
            assertFalse(writer.isAlive());
            assertTrue(err.get() instanceof TsdbException);
            assertEquals(Status.ERR_STOPPED, ((TsdbException) err.get()).status());

            // Auth + permanent rejection
            try (TsdbServer s = TsdbServer.startAuth(root.resolve("db_auth"), "rootpass")) {
                ConnectOptions auth = ConnectOptions.defaults().user("root").password("rootpass").requireAuth(true);
                long id;
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port, auth)) {
                    id = c.seriesCreate("typed.s", ValueType.INT64);
                }
                SpoolOptions authOpts = SpoolOptions.of(authDir)
                        .connect(auth)
                        .initialBackoff(Duration.ofMillis(20))
                        .maxBackoff(Duration.ofMillis(80));
                try (TsdbSpool asp = TsdbSpool.open("127.0.0.1:" + s.port, authOpts)) {
                    asp.write("typed.s", new long[] { 1000L }, new float[] { 1.0f }); // wrong type -> rejected
                    asp.write("typed.s", new long[] { 2000L }, Column.ofLongs(77L));
                    asp.flush(Duration.ofSeconds(10));
                    SpoolStats st = asp.stats();
                    assertEquals(1, st.rejectedRecords());
                    assertEquals(1, st.drainedRecords());
                    assertEquals(0, st.queuedRecords());
                }
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port, auth)) {
                    ValuePoints vp = c.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(1, vp.size());
                    assertEquals(2000L, vp.timestamps()[0]);
                    assertEquals(77L, vp.values().longs()[0]);
                }
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void failedRotationDoesNotThrowNpeAndRecovers() throws Exception {
        if ("root".equals(System.getProperty("user.name")))
            return;
        Path root = TsdbServer.scratch("tsdb-java-spool-rotfail");
        Path sdir = root.resolve("spool");
        SpoolOptions opts = SpoolOptions.of(sdir)
                .memBytes(0)
                .maxBytes(256 * 1024)
                .segmentBytes(4096)
                .initialBackoff(Duration.ofSeconds(5))
                .maxBackoff(Duration.ofSeconds(5));
        try {
            long expected;
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts)) {
                for (int i = 0; i < 20; i++) {
                    long[] ts = new long[10];
                    float[] vals = new float[10];
                    for (int j = 0; j < 10; j++) {
                        ts[j] = 1000L + (long) i * 10 + j;
                        vals[j] = i * 10 + j;
                    }
                    sp.write("rot.test", ts, vals);
                }

                var ro = java.nio.file.attribute.PosixFilePermissions.fromString("r-xr-xr-x");
                var rw = java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-xr-x");
                Files.setPosixFilePermissions(sdir, ro);
                boolean sawIo = false;
                try {
                    for (int i = 20; i < 40; i++) {
                        long[] ts = new long[10];
                        float[] vals = new float[10];
                        for (int j = 0; j < 10; j++) {
                            ts[j] = 1000L + (long) i * 10 + j;
                            vals[j] = i * 10 + j;
                        }
                        try {
                            sp.write("rot.test", ts, vals);
                        } catch (TsdbException e) {
                            assertEquals(Status.ERR_IO, e.status());
                            sawIo = true;
                            break;
                        }
                    }
                } finally {
                    Files.setPosixFilePermissions(sdir, rw);
                }
                assertTrue(sawIo, "expected ERR_IO on segment rotation in read-only spool_dir");

                // Subsequent write must succeed without NPE
                sp.write("rot.test", new long[] { 99_999L }, new float[] { 42.0f });
                expected = sp.stats().queuedRecords();
            }

            try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
                SpoolOptions opts2 = opts.initialBackoff(Duration.ofMillis(20)).maxBackoff(Duration.ofMillis(80));
                try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, opts2)) {
                    sp2.flush(Duration.ofSeconds(10));
                    assertEquals(expected, sp2.stats().drainedRecords());
                }
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                    Points pts = c.queryPoints(c.series("rot.test", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(99_999L, pts.timestamp(pts.size() - 1));
                    assertEquals(42.0f, pts.value(pts.size() - 1));
                }
            }
        } finally {
            TsdbServer.delete(root);
        }
    }
}
