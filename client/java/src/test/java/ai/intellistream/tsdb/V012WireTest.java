// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import ai.intellistream.tsdb.CompressionTest.FakeServer;

/**
 * Protocol 16 (v0.12.0) wire-format tests against a fake server: HELLO 20-byte session,
 * SERIES_CREATE flags, SERIES_FLAGS, SERIES_LIST, COUNTER helpers, and TSDB_IDEMP retry attempt bump.
 */
class V012WireTest {
    @Test
    void seriesCreateFlagsAndListWireFormat() throws Exception {
        long sid = 0x1_0000_0007L;
        try (FakeServer f = new FakeServer(Protocol.VERSION, fr -> {
            if (fr.op() == Protocol.OP_SERIES_CREATE) {
                return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(sid).array();
            }
            if (fr.op() == Protocol.OP_SERIES_FLAGS) {
                return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(TsdbClient.SERIES_UNIQUE_TS).array();
            }
            if (fr.op() == Protocol.OP_SERIES_LIST) {
                byte[] n1 = "hits".getBytes(StandardCharsets.UTF_8);
                byte[] n2 = "temp".getBytes(StandardCharsets.UTF_8);
                ByteBuffer b = ByteBuffer.allocate(12 + (12 + n1.length) + (12 + n2.length))
                        .order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(0x2_0000_0001L).putInt(2);
                b.putLong(0x1_0000_0001L).put((byte) ValueType.COUNTER.code()).put((byte) 0)
                        .putShort((short) n1.length).put(n1);
                b.putLong(0x1_0000_0002L).put((byte) ValueType.FLOAT64.code())
                        .put((byte) TsdbClient.SERIES_UNIQUE_TS).putShort((short) n2.length).put(n2);
                return b.array();
            }
            return new byte[0];
        })) {
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", f.port())) {
                assertEquals(sid, c.seriesCreate("dup.metric", ValueType.FLOAT64));
                assertEquals(sid, c.seriesCreate("uniq.metric", ValueType.INT64, "/vol1", true));
                assertEquals(sid, c.counterCreate("req.count"));
                assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class,
                        () -> c.seriesCreateEx("bad", ValueType.FLOAT32, null, 0x100)).status());
                assertEquals(TsdbClient.SERIES_UNIQUE_TS, c.seriesFlags(sid));

                SeriesListPage page = c.seriesList("app.", 50, 0L);
                assertEquals(0x2_0000_0001L, page.nextCursor());
                assertEquals(2, page.series().size());
                assertEquals("hits", page.series().get(0).name());
                assertEquals(ValueType.COUNTER, page.series().get(0).type());
                assertFalse(page.series().get(0).uniqueTimestamps());
                assertEquals("temp", page.series().get(1).name());
                assertEquals(ValueType.FLOAT64, page.series().get(1).type());
                assertTrue(page.series().get(1).uniqueTimestamps());
            }

            // 0: HELLO (20 bytes: version + non-zero 16-byte session)
            ByteBuffer hello = f.frames.get(0).payload();
            assertEquals(20, hello.limit());
            assertEquals(Protocol.VERSION, hello.getInt(0));
            byte[] sess = new byte[16];
            hello.get(4, sess);
            assertFalse(Arrays.equals(sess, new byte[16]));

            // 1: SERIES_CREATE dup.metric (flags=0)
            ByteBuffer sc1 = f.frames.get(1).payload();
            assertEquals(ValueType.FLOAT64.code, sc1.get(0));
            assertEquals(0, sc1.get(1));
            assertEquals(10, sc1.getShort(2));

            // 2: SERIES_CREATE uniq.metric (flags=1, path="/vol1")
            ByteBuffer sc2 = f.frames.get(2).payload();
            assertEquals(ValueType.INT64.code, sc2.get(0));
            assertEquals(TsdbClient.SERIES_UNIQUE_TS, sc2.get(1));
            assertEquals(11, sc2.getShort(2));
            assertEquals(5, sc2.getShort(15));

            // 3: SERIES_CREATE req.count (COUNTER, flags=0)
            ByteBuffer sc3 = f.frames.get(3).payload();
            assertEquals(ValueType.COUNTER.code, sc3.get(0));
            assertEquals(0, sc3.get(1));

            // 4: SERIES_FLAGS (53)
            assertEquals(Protocol.OP_SERIES_FLAGS, f.frames.get(4).op());
            assertEquals(sid, f.frames.get(4).payload().getLong(0));

            // 5: SERIES_LIST (54)
            assertEquals(Protocol.OP_SERIES_LIST, f.frames.get(5).op());
            ByteBuffer sl = f.frames.get(5).payload();
            assertEquals(50, sl.getInt(0));
            assertEquals(4, sl.getShort(4));
            assertEquals(0, sl.getShort(6));
            assertEquals(0L, sl.getLong(8));
            byte[] pfx = new byte[4];
            sl.get(16, pfx);
            assertArrayEquals("app.".getBytes(StandardCharsets.UTF_8), pfx);
        }
    }

    @Test
    void counterHelpersAndRetryAttemptIncrement() throws Exception {
        AtomicInteger insertCalls = new AtomicInteger();
        try (FakeServer f = new FakeServer(Protocol.VERSION, fr -> {
            if (fr.op() == Protocol.OP_QUERY_BUCKETS) {
                ByteBuffer b = ByteBuffer.allocate(4 + 64).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(1).putLong(0L).putLong(3L).putDouble(42.0).putDouble(1.0).putDouble(30.0)
                        .putLong(42L).putLong(1L).putLong(30L);
                return b.array();
            }
            return new byte[0];
        }, fr -> {
            if (fr.op() == Protocol.OP_INSERT_VALUES && insertCalls.incrementAndGet() == 1)
                return Status.ERR_UNAVAILABLE;
            return 0;
        })) {
            // Note: FakeServer returns empty UNAVAILABLE body which waits 1 s; verify retry bumps attempt=1
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", f.port())) {
                c.setCompression(0);
                assertThrows(IllegalArgumentException.class, () -> c.counterAdd(10L, 1000L, Long.MIN_VALUE));
                assertThrows(IllegalArgumentException.class,
                        () -> c.counterAddBatch(10L, new long[] {1000L}, new long[] {Long.MIN_VALUE}));

                c.counterAdd(10L, 1000L, 5L);
                c.counterIncrement(10L, 1000L);
                c.counterAddBatch(10L, new long[] {2000L, 2000L}, new long[] {10L, 26L});
                assertEquals(42L, c.counterTotal(10L, Long.MIN_VALUE, Long.MAX_VALUE));
                c.deleteRange(10L, 0L, 5000L);
                c.replaceRange(10L, 0L, 5000L, new long[] {1000L}, Column.ofCounters(7L));
            }

            List<CompressionTest.Frame> inserts = f.frames.stream()
                    .filter(fr -> fr.op() == Protocol.OP_INSERT_VALUES).toList();
            assertEquals(4, inserts.size());

            // First try: COUNTER, IDEMP, seq=1, attempt=0
            ByteBuffer p0 = inserts.get(0).payload();
            assertEquals(ValueType.COUNTER.code, p0.get(4));
            assertEquals(Protocol.IDEMP, p0.get(5));
            assertEquals(1L, p0.getLong(16));
            assertEquals(0, p0.getInt(24));

            // Retry: same seq=1, attempt=1
            ByteBuffer p1 = inserts.get(1).payload();
            assertEquals(1L, p1.getLong(16));
            assertEquals(1, p1.getInt(24));

            // Subsequent inserts: seq=2, seq=3, attempt=0
            assertEquals(2L, inserts.get(2).payload().getLong(16));
            assertEquals(0, inserts.get(2).payload().getInt(24));
            assertEquals(3L, inserts.get(3).payload().getLong(16));
            assertEquals(0, inserts.get(3).payload().getInt(24));

            // DELETE_RANGE (40 bytes): seq=4, attempt=0
            CompressionTest.Frame del = f.frames.stream()
                    .filter(fr -> fr.op() == Protocol.OP_DELETE_RANGE).findFirst().orElseThrow();
            assertEquals(40, del.payload().limit());
            assertEquals(4L, del.payload().getLong(24));
            assertEquals(0, del.payload().getInt(32));

            // REPLACE_RANGE (32 + 16 + 16 = 64 bytes): IDEMP, seq=5, attempt=0
            CompressionTest.Frame rep = f.frames.stream()
                    .filter(fr -> fr.op() == Protocol.OP_REPLACE_RANGE).findFirst().orElseThrow();
            assertEquals(Protocol.IDEMP, rep.payload().get(5));
            assertEquals(5L, rep.payload().getLong(32));
            assertEquals(0, rep.payload().getInt(40));
        }
    }

    private static boolean readFully(SocketChannel s, ByteBuffer b) throws IOException {
        while (b.hasRemaining()) {
            if (s.read(b) < 0)
                return false;
        }
        return true;
    }

    @Test
    void pipelineRefusalKeepsResendsWithinIdempWindow() throws Exception {
        AtomicLong maxLag = new AtomicLong();
        AtomicInteger resends = new AtomicInteger();
        try (ServerSocketChannel lst = ServerSocketChannel.open()
                .bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))) {
            int port = ((InetSocketAddress) lst.getLocalAddress()).getPort();
            Thread th = new Thread(() -> {
                try (SocketChannel s = lst.accept()) {
                    ByteBuffer hdr = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN);
                    long maxSeq = 0;
                    boolean refusedSeq1 = false;
                    while (readFully(s, hdr)) {
                        int len = hdr.getInt(0), id = hdr.getInt(4), op = hdr.get(8);
                        hdr.clear();
                        ByteBuffer p = ByteBuffer.allocate(len - 5).order(ByteOrder.LITTLE_ENDIAN);
                        if (!readFully(s, p))
                            return;
                        p.flip();
                        int st = 0;
                        byte[] body;
                        if (op == Protocol.OP_HELLO) {
                            body = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                                    .putInt(Protocol.VERSION).array();
                        } else if (op == Protocol.OP_INSERT_VALUES) {
                            long seq = p.getLong(16);
                            int attempt = p.getInt(24);
                            if (seq > maxSeq)
                                maxSeq = seq;
                            if (attempt > 0) {
                                resends.incrementAndGet();
                                long lag = maxSeq - seq;
                                maxLag.accumulateAndGet(lag, Math::max);
                            }
                            if (seq == 1L && !refusedSeq1) {
                                refusedSeq1 = true;
                                st = Status.ERR_UNAVAILABLE;
                                body = ByteBuffer.allocate(30).order(ByteOrder.LITTLE_ENDIAN)
                                        .putShort((short) 1).putShort((short) 1).put((byte) 1).put((byte) 0)
                                        .putInt(1).putLong(0L).putInt(1).putLong(1L).array();
                            } else {
                                body = new byte[0];
                            }
                        } else {
                            body = new byte[0];
                        }
                        ByteBuffer r = ByteBuffer.allocate(13 + body.length).order(ByteOrder.LITTLE_ENDIAN);
                        r.putInt(9 + body.length).putInt(id).put(Protocol.OP_REPLY).putInt(st).put(body).flip();
                        while (r.hasRemaining())
                            s.write(r);
                    }
                } catch (IOException ignored) {
                }
            });
            th.setDaemon(true);
            th.start();

            try (TsdbClient c = TsdbClient.connect("127.0.0.1", port)) {
                c.setCompression(0);
                for (int i = 0; i < 80; i++) {
                    c.insertSeriesValuesAsync(10L, new long[] {1000L + i}, Column.ofCounters(1L));
                }
                c.await();
            }
            th.join(5000);
        }
        assertTrue(resends.get() >= 1, "seq 1 must have been resent");
        assertTrue(maxLag.get() < 64, "resent frame lag " + maxLag.get() + " exceeded 64-seq dedup window");
    }

    @Test
    void seriesListRejectsCorruptReplies() throws Exception {
        byte[][] badBodies = new byte[][] {
                // unknown value type (99)
                ByteBuffer.allocate(25).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(0L).putInt(1).putLong(1L).put((byte) 99).put((byte) 0).putShort((short) 1)
                        .put((byte) 'a').array(),
                // truncated name (declares 10 bytes, gives 3)
                ByteBuffer.allocate(27).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(0L).putInt(1).putLong(1L).put((byte) 0).put((byte) 0).putShort((short) 10)
                        .put(new byte[] {'a', 'b', 'c'}).array(),
                // trailing bytes
                ByteBuffer.allocate(30).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(0L).putInt(1).putLong(1L).put((byte) 0).put((byte) 0).putShort((short) 1)
                        .put((byte) 'a').put(new byte[] {'E', 'X', 'T', 'R', 'A'}).array(),
                // invalid UTF-8 name
                ByteBuffer.allocate(26).order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(0L).putInt(1).putLong(1L).put((byte) 0).put((byte) 0).putShort((short) 2)
                        .put(new byte[] {(byte) 0xff, (byte) 0xfe}).array(),
        };
        for (byte[] body : badBodies) {
            try (FakeServer f = new FakeServer(Protocol.VERSION,
                    fr -> fr.op() == Protocol.OP_SERIES_LIST ? body : new byte[0])) {
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", f.port())) {
                    TsdbException e = assertThrows(TsdbException.class, () -> c.seriesList("", 10, 0L));
                    assertEquals(Status.ERR_CORRUPT, e.status());
                }
            }
        }
    }
}
