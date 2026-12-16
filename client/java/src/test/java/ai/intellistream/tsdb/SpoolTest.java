// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.IOException;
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
import java.util.BitSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

class SpoolTest {
    @Test
    void crc32cStandardVector() {
        byte[] b = "123456789".getBytes(StandardCharsets.US_ASCII);
        assertEquals(0xe3069283, TsdbSpool.crc32c(b, 0, b.length));
        assertEquals(0, TsdbSpool.crc32c(new byte[0], 0, 0));
    }

    /**
     * Fail-stop after a failed fsync (TsdbSpool.failLocked; the C client's crashfs sweeps in tests/test_spool.c plant
     * the failure itself): writes and flush throw ERR_IO, stats say so, and a reopen recovers every record that was
     * spooled before the failure.
     */
    @Test
    void failedFsyncStopsTheSpoolUntilReopened() throws Exception {
        Path sdir = TsdbServer.scratch("tsdb-java-spool-failstop").resolve("a/b");
        SpoolOptions opts = SpoolOptions.of(sdir).memBytes(0);
        TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts);
        sp.write("s", new long[] { 1, 2 }, new float[] { 1f, 2f });
        assertFalse(sp.stats().failed());
        java.lang.reflect.Field lf = TsdbSpool.class.getDeclaredField("lock");
        lf.setAccessible(true);
        java.util.concurrent.locks.ReentrantLock lock = (java.util.concurrent.locks.ReentrantLock) lf.get(sp);
        java.lang.reflect.Method fail = TsdbSpool.class.getDeclaredMethod("failLocked", String.class, IOException.class);
        fail.setAccessible(true);
        lock.lock();
        try {
            fail.invoke(sp, "fsync of a segment", new IOException("Input/output error"));
        } finally {
            lock.unlock();
        }
        assertTrue(sp.stats().failed());
        assertTrue(sp.stats().lastError().contains("fsync of a segment"));
        TsdbException we = assertThrows(TsdbException.class,
                () -> sp.write("s", new long[] { 3 }, new float[] { 3f }));
        assertEquals(Status.ERR_IO, we.status());
        TsdbException fe = assertThrows(TsdbException.class, () -> sp.flush(Duration.ofMillis(50)));
        assertEquals(Status.ERR_IO, fe.status());
        assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, sp::close).status());
        sp.close(); // a second close does not throw again
        try (TsdbSpool again = TsdbSpool.open("127.0.0.1:1", opts)) {
            assertFalse(again.stats().failed());
            assertEquals(1, again.stats().queuedRecords(), "the record spooled before the failure is recovered");
        }
    }

    /** A failed spool writes nothing more, close() included: the records still in the memory ring are counted
     *  dropped, never spilled to the failing disk, and the fail-stop's error stays in stats. */
    @Test
    void failedSpoolCloseSpillsNothing() throws Exception {
        Path sdir = TsdbServer.scratch("tsdb-java-spool-failclose").resolve("s");
        SpoolOptions opts = SpoolOptions.of(sdir);
        TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts);
        sp.write("s", new long[] { 1, 2 }, new float[] { 1f, 2f });
        sp.write("s", new long[] { 3 }, new float[] { 3f });
        assertEquals(2, sp.stats().queuedRecords());
        java.lang.reflect.Field lf = TsdbSpool.class.getDeclaredField("lock");
        lf.setAccessible(true);
        java.util.concurrent.locks.ReentrantLock lock = (java.util.concurrent.locks.ReentrantLock) lf.get(sp);
        java.lang.reflect.Method fail = TsdbSpool.class.getDeclaredMethod("failLocked", String.class, IOException.class);
        fail.setAccessible(true);
        lock.lock();
        try {
            fail.invoke(sp, "fsync of the cursor", new IOException("Input/output error"));
        } finally {
            lock.unlock();
        }
        assertEquals(Status.ERR_IO, sp.stats().lastErrorCode());
        assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, sp::close).status());
        SpoolStats st = sp.stats();
        assertTrue(st.failed());
        assertEquals(Status.ERR_IO, st.lastErrorCode(), "the fail-stop's error stays");
        assertEquals(2, st.droppedRecords(), "the ring's records are dropped, not spilled");
        try (TsdbSpool again = TsdbSpool.open("127.0.0.1:1", opts)) {
            assertEquals(0, again.stats().queuedRecords(), "close wrote no segment after the failure");
        }
    }

    /** Sets a boolean field of the spool under its lock, as the spool's own code does (the drainer reads it there). */
    private static void setUnderLock(TsdbSpool sp, java.lang.reflect.Field f, boolean v) throws Exception {
        java.lang.reflect.Field lf = TsdbSpool.class.getDeclaredField("lock");
        lf.setAccessible(true);
        java.util.concurrent.locks.ReentrantLock lock = (java.util.concurrent.locks.ReentrantLock) lf.get(sp);
        lock.lock();
        try {
            f.setBoolean(sp, v);
        } finally {
            lock.unlock();
        }
    }

    /** The server acknowledged every record written so far (as the drainer's ack path leaves the state). */
    private static void ackAll(TsdbSpool sp) throws Exception {
        java.lang.reflect.Field lf = TsdbSpool.class.getDeclaredField("lock");
        lf.setAccessible(true);
        java.util.concurrent.locks.ReentrantLock lock = (java.util.concurrent.locks.ReentrantLock) lf.get(sp);
        java.lang.reflect.Field next = TsdbSpool.class.getDeclaredField("nextSeq");
        java.lang.reflect.Field acked = TsdbSpool.class.getDeclaredField("ackedSeq");
        java.lang.reflect.Field dirty = TsdbSpool.class.getDeclaredField("cursorDirty");
        next.setAccessible(true);
        acked.setAccessible(true);
        dirty.setAccessible(true);
        lock.lock();
        try {
            acked.setLong(sp, next.getLong(sp) - 1);
            dirty.setBoolean(sp, true);
        } finally {
            lock.unlock();
        }
    }

    private static long cursorOnDisk(Path sdir) throws IOException {
        Path cur = sdir.resolve("cursor.spool");
        if (!Files.exists(cur))
            return 0;
        return ByteBuffer.wrap(Files.readAllBytes(cur)).order(ByteOrder.LITTLE_ENDIAN).getLong(8);
    }

    /**
     * Every fsync of a segment, of the cursor or of the directory that fails stops the spool, whichever call made it
     * (write, rotation, flush's cursor, close): the call throws, every later write and flush does too, stats say
     * failed and close() throws. The sweep fails each fsync of the workload in turn (TsdbSpool.testFailSyncAt), with
     * fsync per write on and off; the last round fails none and must pass clean.
     */
    @Test
    void everyFailedFsyncStopsTheSpool() throws Exception {
        long[] ts = new long[300];
        float[] vals = new float[300];
        for (int i = 0; i < ts.length; i++) {
            ts[i] = i;
            vals[i] = i * 1.5f;
        }
        for (boolean fsync : new boolean[] { true, false }) {
            Path sdir = TsdbServer.scratch("tsdb-java-spool-eiosweep-" + fsync).resolve("s");
            for (long n = 1;; n++) {
                deleteTree(sdir);
                SpoolOptions opts = SpoolOptions.of(sdir).memBytes(0).segmentBytes(4096).compression(0).fsync(fsync);
                TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts);
                sp.testFailSyncAt.set(n);
                final long fail = n;
                java.util.function.BooleanSupplier fired = () -> sp.testSyncs.get() >= fail;
                java.util.List<String> ops = new java.util.ArrayList<>();
                java.util.List<boolean[]> res = new java.util.ArrayList<>(); // {ok, the failure had come before}
                for (int i = 0; i < 6; i++) {
                    long[] t = new long[ts.length];
                    for (int j = 0; j < ts.length; j++)
                        t[j] = ts[j] + i * 1000L;
                    boolean before = fired.getAsBoolean();
                    boolean ok = true;
                    try {
                        sp.write("s", t, vals);
                    } catch (TsdbException e) {
                        ok = false;
                    }
                    ops.add("write " + i);
                    res.add(new boolean[] { ok, before });
                    if (i == 2 || i == 4) {
                        ackAll(sp);
                        before = fired.getAsBoolean();
                        ok = true;
                        try {
                            sp.flush(Duration.ofSeconds(5));
                        } catch (TsdbException e) {
                            ok = false;
                        }
                        ops.add("flush after write " + i);
                        res.add(new boolean[] { ok, before });
                    }
                }
                boolean before = fired.getAsBoolean();
                boolean ok = true;
                try {
                    sp.close();
                } catch (TsdbException e) {
                    ok = false;
                }
                ops.add("close");
                res.add(new boolean[] { ok, before });
                boolean hit = fired.getAsBoolean();
                boolean failed = sp.stats().failed();
                StringBuilder desc = new StringBuilder();
                for (int i = 0; i < ops.size(); i++)
                    desc.append(ops.get(i)).append(res.get(i)[0] ? " ok, " : " failed, ");
                if (!hit) {
                    for (boolean[] r : res)
                        assertTrue(r[0], "fsync=" + fsync + ": a clean run failed: " + desc);
                    assertFalse(failed);
                    assertTrue(n > 5, "fsync=" + fsync + ": the workload made only " + (n - 1) + " fsyncs");
                    break;
                }
                assertTrue(failed, "fsync=" + fsync + " sync #" + n + ": the failed fsync did not stop the spool: " + desc);
                for (int i = 0; i < res.size(); i++) {
                    boolean during = !res.get(i)[1] && (i + 1 == res.size() || res.get(i + 1)[1]);
                    if (res.get(i)[1] || during)
                        assertFalse(res.get(i)[0], "fsync=" + fsync + " sync #" + n + ": " + ops.get(i)
                                + " answered ok after the failed fsync: " + desc);
                }
                try (TsdbSpool again = TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir))) {
                    assertFalse(again.stats().failed(), "a reopen recovers from what is on disk");
                }
            }
            deleteTree(sdir);
        }
    }

    /** flush() returns only with the cursor durable: records the server acknowledged are not sent again after a
     *  power loss, even when no segment was unlinked and fewer than CURSOR_EVERY acks came. */
    @Test
    void flushWritesTheCursor() throws Exception {
        Path sdir = TsdbServer.scratch("tsdb-java-spool-flushcursor").resolve("s");
        try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir).memBytes(0))) {
            sp.write("s", new long[] { 1, 2 }, new float[] { 1f, 2f });
            sp.write("s", new long[] { 3 }, new float[] { 3f });
            ackAll(sp);
            sp.flush(Duration.ofSeconds(5));
            assertEquals(2, cursorOnDisk(sdir), "flush returned without the cursor on disk");
        }
    }

    /** A flush that finds a close begun (which writes the cursor only after its join) does not return as if the
     *  acknowledged records were behind a durable cursor. */
    @Test
    void flushDuringClosePromisesNoCursorItDidNotWrite() throws Exception {
        Path sdir = TsdbServer.scratch("tsdb-java-spool-flushclose").resolve("s");
        try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir).memBytes(0))) {
            sp.write("s", new long[] { 1, 2 }, new float[] { 1f, 2f });
            sp.write("s", new long[] { 3 }, new float[] { 3f });
            ackAll(sp);
            java.lang.reflect.Field closed = TsdbSpool.class.getDeclaredField("closed");
            closed.setAccessible(true);
            setUnderLock(sp, closed, true); // a close began
            TsdbException e = null;
            try {
                sp.flush(Duration.ofSeconds(5));
            } catch (TsdbException x) {
                e = x;
            }
            long cur = cursorOnDisk(sdir);
            setUnderLock(sp, closed, false); // let the real close run
            assertTrue((e != null && e.status() == Status.ERR_STOPPED) || (e == null && cur == 2),
                    "flush during a close: " + e + ", cursor " + cur + " (want 2 or ERR_STOPPED)");
        }
    }

    /** A failed segment write stops the spool whatever language the JVM's error text is in (EIO cannot be told from
     *  the message, which the JDK takes from strerror in the locale's language). */
    @Test
    void failedWriteStopsTheSpoolInAnyLocale() throws Exception {
        Path sdir = TsdbServer.scratch("tsdb-java-spool-writefail").resolve("s");
        TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir).memBytes(0));
        sp.write("s", new long[] { 1 }, new float[] { 1f });
        sp.testFailWrites.set(true);
        assertEquals(Status.ERR_IO,
                assertThrows(TsdbException.class, () -> sp.write("s", new long[] { 2 }, new float[] { 2f })).status());
        assertTrue(sp.stats().failed(), "a failed segment write must stop the spool");
        sp.testFailWrites.set(false);
        assertThrows(TsdbException.class, () -> sp.write("s", new long[] { 3 }, new float[] { 3f }));
        assertThrows(TsdbException.class, sp::close);
        try (TsdbSpool again = TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir))) {
            assertEquals(1, again.stats().queuedRecords(), "only the record written before the failure is there");
        }
    }

    private static void deleteTree(Path p) throws IOException {
        if (!Files.exists(p))
            return;
        try (java.util.stream.Stream<Path> w = Files.walk(p)) {
            for (Path x : (Iterable<Path>) w.sorted(java.util.Comparator.reverseOrder())::iterator)
                Files.delete(x);
        }
    }

    @Test
    void spillFailureOnCloseFailsTheSpool() throws Exception {
        // a spill of the ring that fails on close (a full disk, a read-only or unwritable directory) stops the spool
        // and close() throws it, or the records it dropped are lost without a word (C and Rust close return it)
        Path sdir = TsdbServer.scratch("tsdb-java-spool-closespill").resolve("s");
        SpoolOptions opts = SpoolOptions.of(sdir);
        TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", opts);
        sp.write("s", new long[] { 1, 2 }, new float[] { 1f, 2f });
        sp.write("s", new long[] { 3 }, new float[] { 3f });
        assertEquals(2, sp.stats().queuedRecords());
        java.util.Set<java.nio.file.attribute.PosixFilePermission> rx =
                java.nio.file.attribute.PosixFilePermissions.fromString("r-xr-xr-x");
        java.util.Set<java.nio.file.attribute.PosixFilePermission> rwx =
                java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-xr-x");
        Files.setPosixFilePermissions(sdir, rx);
        try {
            org.junit.jupiter.api.Assumptions.assumeFalse(Files.isWritable(sdir), "root writes anyway");
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, sp::close).status());
        } finally {
            Files.setPosixFilePermissions(sdir, rwx);
        }
        SpoolStats st = sp.stats();
        assertEquals(2, st.droppedRecords(), "the spill could not make a segment");
        assertTrue(st.failed(), "records dropped by close must show as failed");
        assertEquals(Status.ERR_IO, st.lastErrorCode());
    }

    @Test
    void openUnderUnreadableParentKeepsNoDirectory() throws Exception {
        // a spool directory made under a parent that cannot be opened for its fsync (search permission, no read)
        // fails the open and is deleted again: a retry must fail as well, never find the directory and trust an
        // entry that was never made durable (C: test_open_under_unreadable_parent, mutant mkdirkeep)
        Path parent = TsdbServer.scratch("tsdb-java-spool-unreadable").resolve("p");
        Files.createDirectories(parent);
        Path sdir = parent.resolve("spool");
        Files.setPosixFilePermissions(parent, java.nio.file.attribute.PosixFilePermissions.fromString("-wx--x--x"));
        boolean left;
        TsdbException second;
        try {
            org.junit.jupiter.api.Assumptions.assumeFalse(Files.isReadable(parent), "root reads every directory");
            TsdbException first = assertThrows(TsdbException.class, () -> TsdbSpool.open("127.0.0.1:1",
                    SpoolOptions.of(sdir)));
            assertEquals(Status.ERR_IO, first.status());
            left = Files.exists(sdir, java.nio.file.LinkOption.NOFOLLOW_LINKS);
            second = assertThrows(TsdbException.class, () -> TsdbSpool.open("127.0.0.1:1", SpoolOptions.of(sdir)),
                    "a retry must make the directory anew and fail the same way");
        } finally {
            Files.setPosixFilePermissions(parent, java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-xr-x"));
        }
        assertFalse(left, "a directory whose parent fsync failed must be deleted again");
        assertEquals(Status.ERR_IO, second.status());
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

            try (TsdbClient pre = TsdbClient.connect("127.0.0.1", s.port)) {
                pre.seriesCreate("s.f32", ValueType.FLOAT32, null, true);
            }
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
                assertTrue(st.diskSegments() >= 1);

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
                .compression(0)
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
                    .compression(0)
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
                .compression(0)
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

    @Test
    void compressionRatiosAndBatchSpill() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-cmp");
        Path sdirRaw = root.resolve("raw");
        Path sdirCmp = root.resolve("cmp");
        try {
            SpoolOptions oraw = SpoolOptions.of(sdirRaw).memBytes(16_384).compression(0)
                    .initialBackoff(Duration.ofSeconds(5)).maxBackoff(Duration.ofSeconds(5));
            SpoolOptions ocmp = SpoolOptions.of(sdirCmp).memBytes(16_384).compression(1)
                    .initialBackoff(Duration.ofSeconds(5)).maxBackoff(Duration.ofSeconds(5));

            int n = 2000;
            long[] ts = new long[n];
            float[] f32 = new float[n];
            long[] i64 = new long[n];
            BitSet nulls = new BitSet(n);
            for (int i = 0; i < n; i++) {
                ts[i] = 1_700_000_000_000L + (long) i * 1000L + ((i * 7) % 5) - 2;
                f32[i] = 4.20f + 0.01f * (i % 10);
                i64[i] = 1_000_000L + (long) i * 5L;
                if (i % 17 == 0)
                    nulls.set(i);
            }
            Column i64Col = Column.ofLongs(i64).withNulls(nulls);

            try (TsdbSpool spRaw = TsdbSpool.open("127.0.0.1:1", oraw);
                 TsdbSpool spCmp = TsdbSpool.open("127.0.0.1:1", ocmp)) {
                spRaw.write("bulk.f32", ts, f32);
                spRaw.write("bulk.i64", ts, i64Col);
                spCmp.write("bulk.f32", ts, f32);
                spCmp.write("bulk.i64", ts, i64Col);

                for (int i = 0; i < 1000; i++) {
                    String name = "edge.sensor_" + (i % 10);
                    long t1 = 1_700_000_000_000L + (long) (i / 10) * 1000L;
                    float v1 = 20.0f + 0.25f * (i % 10) + 0.01f * ((i / 10) % 4);
                    spRaw.write(name, new long[] { t1 }, new float[] { v1 });
                    spCmp.write(name, new long[] { t1 }, new float[] { v1 });
                }
            }

            long rawBytes;
            try (TsdbSpool spRaw2 = TsdbSpool.open("127.0.0.1:1", oraw)) {
                rawBytes = spRaw2.stats().diskBytes();
            }

            try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
                long cmpBytes;
                try (TsdbSpool spCmpCheck = TsdbSpool.open("127.0.0.1:1", ocmp)) {
                    SpoolStats before = spCmpCheck.stats();
                    assertEquals(1002, before.queuedRecords());
                    cmpBytes = before.diskBytes();
                }
                assertTrue(cmpBytes * 5 < rawBytes,
                        "expected >=5x compression: raw=" + rawBytes + " cmp=" + cmpBytes);

                SpoolOptions ocmp2 = ocmp.initialBackoff(Duration.ofMillis(20)).maxBackoff(Duration.ofMillis(80));
                try (TsdbSpool spCmp2 = TsdbSpool.open("127.0.0.1:" + s.port, ocmp2)) {
                    spCmp2.flush(Duration.ofSeconds(10));
                    SpoolStats after = spCmp2.stats();
                    assertEquals(1002, after.drainedRecords());
                    assertEquals(0, after.queuedRecords());
                }

                try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                    ValuePoints vp = c.queryValues(c.series("bulk.i64", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(n, vp.size());
                    assertTrue(vp.values().isNull(0));
                    assertFalse(vp.values().isNull(1));
                    assertEquals(1_000_005L, vp.values().longs()[1]);

                    Points ep = c.queryPoints(c.series("edge.sensor_7", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    assertEquals(100, ep.size());
                }
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void serverCorruptErrorDoesNotDropSegment() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-srv-corrupt");
        try {
            Path sdir = root.resolve("spool");
            SpoolOptions offline = SpoolOptions.of(sdir)
                    .memBytes(4096)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offline)) {
                long[] ts20 = new long[20];
                float[] fv20 = new float[20];
                for (int i = 0; i < 20; i++) {
                    ts20[i] = 1000L + i;
                    fv20[i] = i;
                }
                sp.write("stub.packed", ts20, fv20);
                for (int i = 0; i < 10; i++)
                    sp.write((i & 1) == 0 ? "stub.b1" : "stub.b2", new long[] { 2000L + i }, new float[] { i });
            }

            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger failed = new AtomicInteger(0);
            AtomicInteger ok = new AtomicInteger(0);
            try (ServerSocket srv = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
                int port = srv.getLocalPort();
                Thread th = new Thread(() -> {
                    while (!stop.get()) {
                        try (Socket sock = srv.accept()) {
                            sock.setSoTimeout(1000);
                            DataInputStream in = new DataInputStream(sock.getInputStream());
                            OutputStream out = sock.getOutputStream();
                            byte[] hdr = new byte[9];
                            while (!stop.get()) {
                                in.readFully(hdr);
                                ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                                int flen = hb.getInt();
                                int rid = hb.getInt();
                                int op = hb.get() & 0xff;
                                if (flen < 5)
                                    break;
                                byte[] body = new byte[flen - 5];
                                in.readFully(body);
                                ByteBuffer rep = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
                                if (op == 1) { // HELLO
                                    rep.putInt(17).putInt(rid).put((byte) 0).putInt(0).putInt(Protocol.VERSION).putInt(0);
                                } else if (op == 2 || op == 12) { // SERIES / SERIES_CREATE
                                    rep.putInt(17).putInt(rid).put((byte) 0).putInt(0).putLong(42L);
                                } else if (op == 4 || op == 14) { // INSERT / INSERT_VALUES
                                    int status = failed.getAndIncrement() < 2 ? Status.ERR_CORRUPT : 0;
                                    if (status == 0)
                                        ok.incrementAndGet();
                                    rep.putInt(9).putInt(rid).put((byte) 0).putInt(status);
                                } else {
                                    rep.putInt(9).putInt(rid).put((byte) 0).putInt(Status.ERR_INVALID);
                                }
                                out.write(rep.array(), 0, rep.position());
                                out.flush();
                            }
                        } catch (IOException ignored) {
                            // reconnect or shutdown
                        }
                    }
                });
                th.setDaemon(true);
                th.start();

                SpoolOptions live = SpoolOptions.of(sdir)
                        .initialBackoff(Duration.ofMillis(20))
                        .maxBackoff(Duration.ofMillis(60));
                try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + port, live)) {
                    sp2.flush(Duration.ofSeconds(10));
                    SpoolStats st = sp2.stats();
                    assertEquals(0, st.corruptFrames());
                    assertEquals(0, st.droppedRecords());
                    assertEquals(0, st.rejectedRecords());
                    assertEquals(11, st.drainedRecords());
                    assertEquals(0, st.queuedRecords());
                    assertTrue(st.reconnects() >= 3);
                }
                stop.set(true);
                srv.close();
                th.join(5000);
                assertTrue(ok.get() >= 3);
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void batchMixedValidAndRejectedAndDropOldestCompressed() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-batch-mix");
        try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                c.seriesCreate("bad.typed", ValueType.INT64);
            }
            Path sdir = root.resolve("spool_mix");
            SpoolOptions offline = SpoolOptions.of(sdir)
                    .memBytes(16_384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offline)) {
                for (int i = 0; i < 5; i++)
                    sp.write("good.a", new long[] { 1000L + i }, new float[] { i });
                for (int i = 0; i < 3; i++)
                    sp.write("bad.typed", new long[] { 2000L + i }, new float[] { i });
                for (int i = 0; i < 4; i++)
                    sp.write("good.b", null, new long[] { 3000L + i }, Column.ofLongs(100L + i));
            }
            SpoolOptions live = SpoolOptions.of(sdir)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, live)) {
                sp2.flush(Duration.ofSeconds(10));
                SpoolStats st = sp2.stats();
                assertEquals(9, st.drainedRecords());
                assertEquals(3, st.rejectedRecords());
                assertEquals(0, st.queuedRecords());
            }

            // DropOldest with default compression = -1
            Path sdir2 = root.resolve("spool_drop");
            SpoolOptions dropOpts = SpoolOptions.of(sdir2)
                    .maxBytes(2048)
                    .memBytes(512)
                    .fullPolicy(SpoolPolicy.DROP_OLDEST)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            long kept;
            try (TsdbSpool sp3 = TsdbSpool.open("127.0.0.1:1", dropOpts)) {
                long rng = 0x123456789abcdef1L;
                for (int i = 0; i < 60; i++) {
                    long[] ts = new long[16];
                    long[] iv = new long[16];
                    for (int j = 0; j < 16; j++) {
                        rng ^= rng << 13;
                        rng ^= rng >>> 7;
                        rng ^= rng << 17;
                        ts[j] = 10_000L + i * 100L + j * 3L;
                        iv[j] = rng;
                    }
                    sp3.write("drop.cmp", null, ts, Column.ofLongs(iv));
                }
                SpoolStats st3 = sp3.stats();
                assertTrue(st3.queuedBytes() <= 2048);
                assertTrue(st3.droppedRecords() > 0);
                assertEquals(60, st3.queuedRecords() + st3.droppedRecords());
                kept = st3.queuedRecords();
            }
            SpoolOptions dropLive = dropOpts.initialBackoff(Duration.ofMillis(20)).maxBackoff(Duration.ofMillis(80));
            try (TsdbSpool sp4 = TsdbSpool.open("127.0.0.1:" + s.port, dropLive)) {
                sp4.flush(Duration.ofSeconds(10));
                assertEquals(kept, sp4.stats().drainedRecords());
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    private static void corruptNthFrameWithValidCrc(Path seg, int targetIdx) throws IOException {
        byte[] raw = Files.readAllBytes(seg);
        int off = 16;
        for (int idx = 0; idx <= targetIdx; idx++) {
            int plen = ByteBuffer.wrap(raw, off, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            if (idx == targetIdx) {
                raw[off + 8 + plen - 1] ^= (byte) 0xff;
                raw[off + 8 + plen - 2] ^= (byte) 0x55;
                byte[] crcIn = new byte[4 + plen];
                System.arraycopy(raw, off, crcIn, 0, 4);
                System.arraycopy(raw, off + 8, crcIn, 4, plen);
                int crc = TsdbSpool.crc32c(crcIn, 0, crcIn.length);
                ByteBuffer.wrap(raw, off + 4, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(crc);
                break;
            }
            off += 8 + plen;
        }
        Files.write(seg, raw);
    }

    @Test
    void corruptCompressedPayloadValidCrcSkipsOnlyBadFrame() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-bad-zstd");
        try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
            // Case A: 3 coalesced FLAG_PACKED frames in ONE segment; corrupt ONLY middle frame 1
            Path sdirA = root.resolve("spool_a");
            SpoolOptions offlineA = SpoolOptions.of(sdirA)
                    .memBytes(0)
                    .segmentBytes(16_384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offlineA)) {
                for (int r = 0; r < 3; r++) {
                    long[] ts = new long[20];
                    float[] fv = new float[20];
                    for (int j = 0; j < 20; j++) {
                        ts[j] = 1000L + r * 20 + j;
                        fv[j] = r * 100 + j;
                    }
                    sp.write("same.s", ts, fv);
                }
            }
            corruptNthFrameWithValidCrc(sdirA.resolve("seg-0000000000000001.spool"), 1);

            SpoolOptions liveA = SpoolOptions.of(sdirA)
                    .memBytes(0)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, liveA)) {
                sp2.flush(Duration.ofSeconds(10));
                SpoolStats st = sp2.stats();
                assertEquals(1, st.corruptFrames());
                assertEquals(1, st.droppedRecords());
                assertEquals(2, st.drainedRecords());
                assertEquals(0, st.queuedRecords());
            }
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                Points pts = c.queryPoints(c.series("same.s", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(40, pts.size());
                assertEquals(1000L, pts.timestamps()[0]);
                assertEquals(1059L, pts.timestamps()[39]);
            }

            // Case B: 2 FLAG_BATCH frames in ONE segment; corrupt ONLY batch 0 -> batch 1 still drains
            Path sdirB = root.resolve("spool_b");
            SpoolOptions offlineB = SpoolOptions.of(sdirB)
                    .memBytes(4096)
                    .segmentBytes(16_384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offlineB)) {
                for (int i = 0; i < 10; i++)
                    sp.write((i & 1) == 0 ? "b.a" : "b.b", new long[] { 1000L + i }, new float[] { i });
            }
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offlineB)) {
                for (int i = 10; i < 20; i++)
                    sp.write("b.ok", new long[] { 1000L + i }, new float[] { i });
            }
            corruptNthFrameWithValidCrc(sdirB.resolve("seg-0000000000000001.spool"), 0);

            SpoolOptions liveB = SpoolOptions.of(sdirB)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, liveB)) {
                sp2.flush(Duration.ofSeconds(10));
                SpoolStats st = sp2.stats();
                assertEquals(1, st.corruptFrames());
                assertEquals(10, st.droppedRecords());
                assertEquals(10, st.drainedRecords());
                assertEquals(0, st.queuedRecords());
            }

            // Case C: Same series name with interleaved path=null and path="/other/vol" in one ring spill
            // must preserve last-write-wins order (final value 3.0f, never reordered to 2.0f).
            Path sdirC = root.resolve("spool_lww");
            SpoolOptions offlineC = SpoolOptions.of(sdirC)
                    .memBytes(16_384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", offlineC)) {
                sp.write("lww.path", null, new long[] { 100L }, Column.ofFloats(1.0f));
                sp.write("lww.path", "/other/vol", new long[] { 100L }, Column.ofFloats(2.0f));
                sp.write("lww.path", null, new long[] { 100L }, Column.ofFloats(3.0f));
                for (int i = 0; i < 10; i++)
                    sp.write("lww.filler", new long[] { 1000L + i }, new float[] { i });
            }
            SpoolOptions liveC = SpoolOptions.of(sdirC)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            try (TsdbClient pre = TsdbClient.connect("127.0.0.1", s.port)) {
                pre.seriesCreate("lww.path", ValueType.FLOAT32, null, true);
            }
            try (TsdbSpool sp2 = TsdbSpool.open("127.0.0.1:" + s.port, liveC)) {
                sp2.flush(Duration.ofSeconds(10));
                assertEquals(13, sp2.stats().drainedRecords());
            }
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                Points pts = c.queryPoints(c.series("lww.path", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(1, pts.size());
                assertEquals(100L, pts.timestamps()[0]);
                assertEquals(3.0f, pts.values()[0]);
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void inFlightRingSpillNeverDuplicatesRows() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-inflight");
        Path sdir = root.resolve("spool");
        try (TsdbServer s = TsdbServer.start(root.resolve("db"));
                ServerSocket proxySrv = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            int pport = proxySrv.getLocalPort();
            CountDownLatch inFlight = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicBoolean delayed = new AtomicBoolean(false);

            Thread proxy = new Thread(() -> {
                while (!stop.get()) {
                    try (Socket c = proxySrv.accept();
                            Socket b = new Socket("127.0.0.1", s.port)) {
                        DataInputStream cin = new DataInputStream(c.getInputStream());
                        OutputStream cout = c.getOutputStream();
                        DataInputStream bin = new DataInputStream(b.getInputStream());
                        OutputStream bout = b.getOutputStream();
                        byte[] hdr = new byte[9];
                        byte[] rhdr = new byte[9];
                        while (!stop.get()) {
                            cin.readFully(hdr);
                            ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                            int flen = hb.getInt();
                            hb.getInt();
                            int op = hb.get() & 0xff;
                            byte[] body = new byte[Math.max(0, flen - 5)];
                            if (body.length > 0)
                                cin.readFully(body);
                            bout.write(hdr);
                            if (body.length > 0)
                                bout.write(body);
                            bout.flush();

                            bin.readFully(rhdr);
                            int rlen = ByteBuffer.wrap(rhdr).order(ByteOrder.LITTLE_ENDIAN).getInt();
                            byte[] rbody = new byte[Math.max(0, rlen - 5)];
                            if (rbody.length > 0)
                                bin.readFully(rbody);
                            if ((op == 4 || op == 14) && delayed.compareAndSet(false, true)) {
                                inFlight.countDown();
                                release.await(5, TimeUnit.SECONDS);
                            }
                            cout.write(rhdr);
                            if (rbody.length > 0)
                                cout.write(rbody);
                            cout.flush();
                        }
                    } catch (Exception ignored) {
                    }
                }
            });
            proxy.setDaemon(true);
            proxy.start();

            SpoolOptions opts = SpoolOptions.of(sdir)
                    .memBytes(512)
                    .maxBytes(256 * 1024)
                    .compression(3)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            long t0 = 1_700_000_000_000L;
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:" + pport, opts)) {
                sp.write("inflight.dup", new long[] { t0 }, new float[] { 1.0f });
                assertTrue(inFlight.await(5, TimeUnit.SECONDS), "first insert never reached proxy");
                for (int i = 1; i <= 40; i++)
                    sp.write("inflight.dup", new long[] { t0 + i * 1000L }, new float[] { i + 1 });
                release.countDown();
                sp.flush(Duration.ofSeconds(10));
                SpoolStats st = sp.stats();
                assertEquals(41, st.drainedRecords());
                assertEquals(0, st.queuedRecords());
            } finally {
                stop.set(true);
                release.countDown();
                proxySrv.close();
                proxy.join(5000);
            }

            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                Points pts = c.queryPoints(c.series("inflight.dup", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(41, pts.size());
                for (int i = 0; i < 41; i++)
                    assertEquals(t0 + i * 1000L, pts.timestamps()[i]);
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void invalidPathPermanentlyRejectedAndUniqueTsFallback() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-fallback");
        Path sdir = root.resolve("spool");
        try (TsdbServer s = TsdbServer.start(root.resolve("db"))) {
            try (TsdbClient pre = TsdbClient.connect("127.0.0.1", s.port)) {
                pre.seriesCreate("fb.uniq", ValueType.FLOAT32, null, true);
                pre.seriesCreate("fb.i64", ValueType.INT64);
            }
            SpoolOptions opts = SpoolOptions.of(sdir)
                    .initialBackoff(Duration.ofMillis(20))
                    .maxBackoff(Duration.ofMillis(80));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:" + s.port, opts)) {
                sp.write("fb.nonexistent", "relative/bad/path", new long[] { 1000L }, Column.ofFloats(1.0f));
                sp.write("fb.i64", new long[] { 1000L }, new float[] { 1.0f });
                sp.write("fb.uniq", new long[] { 1000L }, new float[] { 42.0f });
                sp.flush(Duration.ofSeconds(5));
                SpoolStats st = sp.stats();
                assertEquals(2, st.rejectedRecords());
                assertEquals(1, st.drainedRecords());
                assertEquals(0, st.queuedRecords());
            }
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", s.port)) {
                Points pts = c.queryPoints(c.series("fb.uniq", false), Long.MIN_VALUE, Long.MAX_VALUE);
                assertEquals(1, pts.size());
                assertEquals(42.0f, pts.values()[0]);
            }
        } finally {
            TsdbServer.delete(root);
        }
    }

    @Test
    void connectFailureSpillsAsFlagBatch() throws Exception {
        Path root = TsdbServer.scratch("tsdb-java-spool-connfail-batch");
        try {
            // Part A: connect failure + close() -> single 10-record FLAG_BATCH frame
            Path sdirA = root.resolve("sp_a");
            SpoolOptions optsA = SpoolOptions.of(sdirA)
                    .memBytes(4096)
                    .segmentBytes(16384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", optsA)) {
                sp.write("offline.batch", new long[] { 1000L }, new float[] { 0.0f });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (sp.stats().lastErrorCode() == 0 && System.nanoTime() < deadline)
                    Thread.sleep(10);
                assertTrue(sp.stats().lastErrorCode() != 0, "drainer never observed connect failure");
                for (int i = 1; i < 10; i++)
                    sp.write("offline.batch", new long[] { 1000L + i }, new float[] { i });
            }
            byte[] dataA = Files.readAllBytes(sdirA.resolve("seg-0000000000000001.spool"));
            assertTrue(dataA.length > 16);
            int off = 16;
            int nframes = 0;
            while (off < dataA.length) {
                ByteBuffer bb = ByteBuffer.wrap(dataA, off, 28).slice().order(ByteOrder.LITTLE_ENDIAN);
                int plen = bb.getInt(0);
                long seq = bb.getLong(8);
                int flags = dataA[off + 8 + 9] & 0xff;
                int rc = bb.getInt(8 + 16);
                assertEquals(0x04, flags, "expected FLAG_BATCH frame");
                assertEquals(10L, seq);
                assertEquals(10, rc);
                nframes++;
                off += 8 + plen;
            }
            assertEquals(1, nframes);
            assertEquals(dataA.length, off);

            // Part B: connect failure + mid-run memBytes overflow -> every frame is FLAG_BATCH
            Path sdirB = root.resolve("sp_b");
            SpoolOptions optsB = SpoolOptions.of(sdirB)
                    .memBytes(512)
                    .segmentBytes(16384)
                    .initialBackoff(Duration.ofSeconds(5))
                    .maxBackoff(Duration.ofSeconds(5));
            try (TsdbSpool sp = TsdbSpool.open("127.0.0.1:1", optsB)) {
                sp.write("offline.overflow", new long[] { 1000L }, new float[] { 0.0f });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (sp.stats().lastErrorCode() == 0 && System.nanoTime() < deadline)
                    Thread.sleep(10);
                assertTrue(sp.stats().lastErrorCode() != 0, "drainer never observed connect failure");
                for (int i = 1; i < 21; i++)
                    sp.write("offline.overflow", new long[] { 1000L + i }, new float[] { i });
                assertTrue(sp.stats().diskBytes() > 0, "expected mid-run ring overflow spill before close");
            }
            byte[] dataB = Files.readAllBytes(sdirB.resolve("seg-0000000000000001.spool"));
            assertTrue(dataB.length > 16);
            off = 16;
            nframes = 0;
            long totalOrig = 0;
            while (off < dataB.length) {
                ByteBuffer bb = ByteBuffer.wrap(dataB, off, 28).slice().order(ByteOrder.LITTLE_ENDIAN);
                int plen = bb.getInt(0);
                int flags = dataB[off + 8 + 9] & 0xff;
                int rc = bb.getInt(8 + 16);
                // Frame 0 (covering seq 1) must be a multi-record FLAG_BATCH, never a split-off raw seq 1.
                if (nframes == 0) {
                    assertEquals(0x04, flags, "expected FLAG_BATCH head frame");
                    assertTrue(rc > 1, "expected multi-record FLAG_BATCH head frame");
                }
                totalOrig += (flags & 0x04) != 0 ? rc : 1L;
                nframes++;
                off += 8 + plen;
            }
            assertTrue(nframes >= 1);
            assertEquals(21L, totalOrig);
            assertEquals(dataB.length, off);
        } finally {
            TsdbServer.delete(root);
        }
    }
}
