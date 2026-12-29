// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.tsdb.FeedEvent.Kind;
import ai.intellistream.tsdb.FeedEvent.Origin;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The change feed (protocol version 18) against a real tsdbd: every kind of write arrives in order and with its values,
 * a stored position goes on where it was, a selection and the rights hold, each event says how its series takes rows, a
 * consumer that stops or throws leaves the connection usable, a refusal in the middle of a stream is never answered with
 * a second subscription, and a server of version 17 gets no request.
 */
class FeedTest {
    private static final long T0 = 1_704_067_200_000L;
    private static final FeedOptions OLDEST = FeedOptions.defaults().fromOldest(true);

    @TempDir
    Path tmp;

    /** The first {@code n} changes (positions do not count). */
    private static List<FeedEvent> take(TsdbClient c, FeedOptions o, int n) throws TsdbException {
        List<FeedEvent> l = new ArrayList<>();
        c.feed(o, ev -> {
            if (ev.kind() != Kind.POSITION)
                l.add(ev);
            return l.size() < n;
        });
        return l;
    }

    private static int status(org.junit.jupiter.api.function.Executable e) {
        return assertThrows(TsdbException.class, e).status();
    }

    @Test
    void everyKindOfWriteAndGoingOn() throws Exception {
        Path dir = tmp.resolve("db");
        TsdbServer.enableFeed(dir);
        try (TsdbServer srv = TsdbServer.start(dir); TsdbClient w = srv.client(); TsdbClient c = srv.client()) {
            long a = w.seriesCreate("feed.a", ValueType.FLOAT64), b = w.seriesCreate("feed.b", ValueType.INT64);
            BitSet nulls = new BitSet();
            nulls.set(1);
            w.insertSeriesValues(a, new long[] {T0, T0 + 1, T0 + 2}, Column.ofDoubles(1.5, 0, -2.5).withNulls(nulls));
            w.insertSeriesValues(b, new long[] {T0}, Column.ofLongs((1L << 60) + 1));
            long[] ts = new long[200_000];
            for (int i = 0; i < ts.length; i++)
                ts[i] = T0 + 10_000 + i;
            w.insertSeriesValues(b, ts, Column.ofLongs(ts.clone()));
            w.deleteRange(a, T0, T0 + 1);
            w.replaceRange(a, T0 + 1, T0 + 3, new long[] {T0 + 1}, Column.ofDoubles(7.0));
            w.setRetention(b, 400L * 86_400_000);

            List<FeedEvent> first = take(c, OLDEST, 2);
            FeedEvent ev = first.get(0);
            assertEquals(Kind.ROWS, ev.kind());
            assertEquals(Origin.WAL, ev.origin());
            assertEquals("feed.a", ev.name());
            assertEquals(a, ev.series());
            assertTrue(ev.completesGroup());
            assertTrue(Math.abs(System.currentTimeMillis() - ev.commitMs()) < 600_000);
            assertArrayEquals(new long[] {T0, T0 + 1, T0 + 2}, ev.timestamps());
            assertEquals(1.5, ev.values().getDouble(0));
            assertTrue(ev.values().isNull(1));
            assertEquals(-2.5, ev.values().getDouble(2));
            assertEquals((1L << 60) + 1, first.get(1).values().longs()[0]);

            /* the connection is usable after the stop, and a stored position goes on right behind it */
            assertEquals(b, c.series("feed.b", false));
            FeedCursor at = FeedCursor.fromBytes(first.get(1).cursor().toBytes());
            assertEquals(first.get(1).cursor(), at);
            List<FeedEvent> rest = new ArrayList<>();
            long[] seen = {0};
            boolean[] complete = {false};
            c.feed(FeedOptions.defaults().cursors(List.of(at)), e -> {
                if (e.origin() == Origin.BULK) {
                    assertFalse(complete[0]);
                    assertArrayEquals(e.timestamps(), e.values().longs());
                    assertEquals(ts[(int) seen[0]], e.timestamps()[0]);
                    seen[0] += e.timestamps().length;
                    complete[0] = e.completesGroup();
                } else if (e.kind() != Kind.POSITION) {
                    rest.add(e);
                }
                return e.kind() != Kind.RETENTION;
            });
            assertTrue(complete[0]);
            assertEquals(ts.length, seen[0]);
            assertEquals(4, rest.size(), rest.toString());
            assertEquals(Kind.DELETE, rest.get(0).kind());
            assertEquals(Origin.DELETE, rest.get(0).origin());
            assertEquals(T0, rest.get(0).start());
            assertEquals(T0 + 1, rest.get(0).end());
            assertEquals(Origin.REPLACE, rest.get(1).origin());
            assertEquals(T0 + 3, rest.get(1).end());
            assertEquals(Kind.ROWS, rest.get(2).kind());
            assertEquals(7.0, rest.get(2).values().getDouble(0));
            assertEquals(400L * 86_400_000, rest.get(3).limitMs());
            assertNull(rest.get(3).timestamps());

            /* a selection by name, by id and by volume */
            for (FeedEvent e : take(c, OLDEST.select(Selector.prefix("feed.a")), 4))
                assertEquals("feed.a", e.name());
            assertEquals("feed.b", take(c, OLDEST.series(b).volumes(0), 1).get(0).name());

            FeedInfo i = c.feedInfo().get(0);
            assertEquals(1, c.feedInfo().size());
            assertTrue(i.on());
            assertEquals(86_400, i.retentionS());
            assertEquals(64L << 30, i.maxBytes());
            assertEquals(10, i.minFreePct());
            assertEquals(at.feedId(), i.feedId());
            assertTrue(i.lastEvent() >= at.event());

            /* an exception of the consumer comes back, and the connection lives on */
            assertThrows(IllegalStateException.class, () -> c.feed(OLDEST, e -> {
                throw new IllegalStateException("mine");
            }));
            assertEquals(a, c.series("feed.a", false));
        }
    }

    /** Every event with a series says whether its times are unique; one without a series has no flags. */
    @Test
    void theFlagsOfTheSeries() throws Exception {
        Path dir = tmp.resolve("db");
        TsdbServer.enableFeed(dir);
        try (TsdbServer srv = TsdbServer.start(dir); TsdbClient c = srv.client()) {
            long u = c.seriesCreate("flags.unique", ValueType.FLOAT64, null, true);
            long d = c.seriesCreate("flags.default", ValueType.FLOAT64), n = c.counterCreate("flags.counter");
            for (long id : new long[] {u, d, n}) {
                Column v = id == n ? Column.ofCounters(1, 2) : Column.ofDoubles(1, 2);
                c.insertSeriesValues(id, new long[] {T0, T0}, v);
                c.replaceRange(id, T0 + 5, T0 + 6, new long[] {T0 + 5}, id == n ? Column.ofCounters(3)
                        : Column.ofDoubles(3));
                c.deleteRange(id, T0 + 5, T0 + 6);
                c.setRetention(id, 400L * 86_400_000);
            }
            c.setRetentionAll(500L * 86_400_000);
            List<FeedEvent> got = new ArrayList<>();
            c.feed(OLDEST, ev -> {
                got.add(ev);
                return ev.kind() != Kind.RETENTION || ev.series() != 0;
            });
            assertEquals(Kind.POSITION, got.remove(0).kind()); /* of the one volume, first of all */
            FeedEvent all = got.remove(got.size() - 1);
            assertEquals(0, all.seriesFlags());
            assertFalse(all.uniqueTimestamps());
            got.removeIf(ev -> ev.kind() == Kind.POSITION);
            assertEquals(3 * 5, got.size(), got.toString());
            for (FeedEvent ev : got) {
                assertEquals(ev.series() == u ? TsdbClient.SERIES_UNIQUE_TS : 0, ev.seriesFlags(), ev.toString());
                assertEquals(c.seriesFlags(ev.series()), ev.seriesFlags(), ev.toString());
                assertEquals(ev.series() == u, ev.uniqueTimestamps());
                if (ev.kind() == Kind.ROWS)
                    assertEquals(ev.series() == n ? ValueType.COUNTER : ValueType.FLOAT64, ev.values().type());
            }
        }
    }

    /** An empty list would go out as "every one of them", the opposite of what it says. */
    @Test
    void anEmptySelectionIsRefused() {
        FeedOptions o = FeedOptions.defaults();
        assertThrows(IllegalArgumentException.class, () -> o.series(new long[0]));
        assertThrows(IllegalArgumentException.class, () -> o.select());
        assertThrows(IllegalArgumentException.class, () -> o.volumes(new int[0]));
        /* not given at all is everything, and no stored position yet is no selection */
        FeedOptions none = o.cursors(List.of());
        assertEquals(0, none.series().length + none.selectors().size() + none.volumes().length + none.cursors().size());
    }

    @Test
    void liveAndTheServerStops() throws Exception {
        Path dir = tmp.resolve("db");
        TsdbServer.enableFeed(dir);
        try (TsdbServer srv = TsdbServer.start(dir)) {
            BlockingQueue<FeedEvent> q = new LinkedBlockingQueue<>();
            TsdbClient c = srv.client();
            CompletableFuture<Integer> end = CompletableFuture.supplyAsync(
                    () -> status(() -> c.feed(FeedOptions.defaults(), q::add)));
            /* the first position says that the stream has begun: what is written from here on arrives */
            assertEquals(Kind.POSITION, q.poll(60, TimeUnit.SECONDS).kind());
            try (TsdbClient w = srv.client()) {
                long id = w.series("feed.live");
                for (int i = 0; i < 5; i++) {
                    w.insert(id, new long[] {T0 + i}, new float[] {1});
                    FeedEvent ev;
                    do {
                        ev = q.poll(60, TimeUnit.SECONDS);
                    } while (ev.kind() == Kind.POSITION);
                    assertEquals(T0 + i, ev.timestamps()[0]);
                }
            }
            assertEquals(0, srv.stop());
            /* a stopping server says so, or its socket closed first */
            int st = end.get(60, TimeUnit.SECONDS);
            assertTrue(st == Status.ERR_UNAVAILABLE || st == Status.ERR_IO, "status " + st);
            c.close();
        }
    }

    @Test
    void rightsAndRefusals() throws Exception {
        Path dir = tmp.resolve("db"), plain = tmp.resolve("plain");
        TsdbServer.enableFeed(dir);
        try (TsdbServer srv = TsdbServer.startAuth(dir, "root-password");
             TsdbClient root = TsdbClient.connect("127.0.0.1", srv.port,
                     ConnectOptions.defaults().user("root").password("root-password"))) {
            long mine = root.series("mine.x"), other = root.series("other.x");
            root.userCreate("eve", "eve-password".toCharArray(), false);
            root.grant("eve", Selector.prefix("mine."), Rights.READ);
            root.insert(other, new long[] {T0}, new float[] {1});
            root.insert(mine, new long[] {T0}, new float[] {2});
            root.commit();
            FeedEvent got;
            try (TsdbClient eve = TsdbClient.connect("127.0.0.1", srv.port,
                    ConnectOptions.defaults().user("eve").password("eve-password"))) {
                got = take(eve, OLDEST, 1).get(0);
                assertEquals("mine.x", got.name());
            }
            FeedCursor g = got.cursor(), bad = new FeedCursor(g.feedId() ^ 1, g.event(), g.check(), g.volume());
            List<FeedEvent> ends = new ArrayList<>();
            assertEquals(Status.ERR_FEED_RESET,
                    status(() -> root.feed(FeedOptions.defaults().cursors(List.of(bad)), ends::add)));
            /* the position it was given comes back first, as for any other feed */
            assertEquals(List.of(Kind.POSITION, Kind.END), ends.stream().map(FeedEvent::kind).toList());
            assertEquals(bad, ends.get(0).cursor());
            assertEquals(Status.ERR_FEED_RESET, ends.get(1).status());
            /* what the END of a volume that was never reached holds is no position */
            assertEquals(Status.ERR_INVALID, status(() -> root.feed(FeedOptions.defaults()
                    .cursors(List.of(new FeedCursor(0, 0, 0, 0))), ends::add)));
            assertEquals(2, ends.size());
            assertThrows(IllegalArgumentException.class,
                    () -> root.feed(FeedOptions.defaults().select(Selector.name("x".repeat(1025))), ends::add));
            assertEquals(mine, root.series("mine.x", false));
        }
        try (TsdbServer srv = TsdbServer.start(plain); TsdbClient c = srv.client()) {
            assertEquals(Status.ERR_INVALID, status(() -> c.feed(FeedOptions.defaults(), e -> true)));
            assertFalse(c.feedInfo().get(0).on());
        }
    }

    /** A server that speaks {@code version}, answers the first request with {@code status} and counts what follows. */
    private static CompletableFuture<Integer> fake(ServerSocket l, int version, int status) {
        return CompletableFuture.supplyAsync(() -> {
            int requests = 0;
            try (Socket s = l.accept()) {
                s.setSoTimeout(20_000);
                DataInputStream in = new DataInputStream(s.getInputStream());
                DataOutputStream out = new DataOutputStream(s.getOutputStream());
                for (boolean hello = true;; hello = false) {
                    int len = Integer.reverseBytes(in.readInt());
                    byte[] b = in.readNBytes(len);
                    if (b.length < len)
                        return requests;
                    ByteBuffer r = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
                    r.putInt(0).put(b, 0, 4).put((byte) 0).putInt(hello ? 0 : status);
                    if (hello)
                        r.putInt(version).putInt(0);
                    r.putInt(0, r.position() - 4);
                    out.write(r.array(), 0, r.position());
                    requests += hello ? 0 : 1;
                }
            } catch (java.io.EOFException e) {
                return requests;
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
    }

    @Test
    void anOlderServerIsNotAsked() throws Exception {
        try (ServerSocket l = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Integer> n = fake(l, 17, 0);
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", l.getLocalPort())) {
                assertEquals(Status.ERR_INVALID, status(() -> c.feed(FeedOptions.defaults(), e -> true)));
                assertEquals(Status.ERR_INVALID, status(c::feedInfo));
            }
            assertEquals(0, n.get(30, TimeUnit.SECONDS));
        }
    }

    /** ROWS header/chunk value-type mismatches and DELETE events without a series id are rejected as corrupt. */
    @Test
    void corruptFeedFramesRejected() throws Exception {
        for (int mode = 0; mode < 2; mode++) {
            final int m = mode;
            try (ServerSocket l = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                CompletableFuture<Void> srv = CompletableFuture.runAsync(() -> {
                    try (Socket s = l.accept()) {
                        s.setSoTimeout(20_000);
                        DataInputStream in = new DataInputStream(s.getInputStream());
                        DataOutputStream out = new DataOutputStream(s.getOutputStream());
                        /* 1. HELLO */
                        int len = Integer.reverseBytes(in.readInt());
                        byte[] b = in.readNBytes(len);
                        ByteBuffer h = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
                        h.putInt(0).put(b, 0, 4).put((byte) 0).putInt(0).putInt(Protocol.VERSION).putInt(0);
                        h.putInt(0, h.position() - 4);
                        out.write(h.array(), 0, h.position());
                        /* 2. FEED_SUBSCRIBE */
                        len = Integer.reverseBytes(in.readInt());
                        b = in.readNBytes(len);
                        if (m == 0) {
                            /* Name series 1, then send ROWS with header=FLOAT64 (1) and chunk=BOOL (3) */
                            ByteBuffer nf = ByteBuffer.allocate(13 + Protocol.FEED_EVENT + 2).order(ByteOrder.LITTLE_ENDIAN);
                            nf.putInt(9 + Protocol.FEED_EVENT + 2).put(b, 0, 4).put((byte) 0).putInt(0);
                            nf.put((byte) 6).put((byte) 0).put((byte) 0).put((byte) 0);
                            nf.putInt(0).putInt(0).putInt(0);
                            nf.putLong(7).putLong(0).putLong(0).putLong(0).putLong(1);
                            nf.put((byte) 's').put((byte) '1');
                            out.write(nf.array(), 0, nf.position());

                            ByteBuffer rf = ByteBuffer.allocate(13 + Protocol.FEED_EVENT + 17).order(ByteOrder.LITTLE_ENDIAN);
                            rf.putInt(9 + Protocol.FEED_EVENT + 17).put(b, 0, 4).put((byte) 0).putInt(0);
                            rf.put((byte) 1).put((byte) 0).put((byte) 1).put((byte) 0);
                            rf.putInt(0).putInt(0).putInt(0);
                            rf.putLong(7).putLong(1).putLong(1).putLong(0).putLong(1);
                            rf.put((byte) 0).put((byte) 3).put((byte) 0).put((byte) 0).putInt(1);
                            rf.putLong(1000).put((byte) 1);
                            out.write(rf.array(), 0, rf.position());
                        } else {
                            /* DELETE with series == 0 */
                            ByteBuffer df = ByteBuffer.allocate(13 + Protocol.FEED_EVENT + 16).order(ByteOrder.LITTLE_ENDIAN);
                            df.putInt(9 + Protocol.FEED_EVENT + 16).put(b, 0, 4).put((byte) 0).putInt(0);
                            df.put((byte) 2).put((byte) 2).put((byte) 0).put((byte) 0);
                            df.putInt(0).putInt(0).putInt(0);
                            df.putLong(7).putLong(1).putLong(1).putLong(0).putLong(0);
                            df.putLong(0).putLong(1000);
                            out.write(df.array(), 0, df.position());
                        }
                        out.flush();
                    } catch (java.io.IOException ignored) {
                    }
                });
                try (TsdbClient c = TsdbClient.connect("127.0.0.1", l.getLocalPort())) {
                    assertEquals(Status.ERR_CORRUPT, status(() -> c.feed(FeedOptions.defaults(), e -> true)));
                }
                srv.get(30, TimeUnit.SECONDS);
            }
        }
    }

    /** UNAVAILABLE ends a feed: other requests are sent again after it, a subscription is not. */
    @Test
    void aSubscriptionIsNeverSentAgain() throws Exception {
        try (ServerSocket l = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Integer> n = fake(l, 18, Status.ERR_UNAVAILABLE);
            try (TsdbClient c = TsdbClient.connect("127.0.0.1", l.getLocalPort())) {
                c.setRetry(Duration.ofSeconds(5));
                assertEquals(Status.ERR_UNAVAILABLE, status(() -> c.feed(FeedOptions.defaults(), e -> true)));
            }
            assertEquals(1, n.get(30, TimeUnit.SECONDS));
        }
    }

    @Test
    void durableSlotRoundTrip() throws Exception {
        Path dir = tmp.resolve("slot-db");
        TsdbServer.enableFeed(dir);
        try (TsdbServer srv = TsdbServer.start(dir); TsdbClient w = srv.client(); TsdbClient c = srv.client()) {
            long s = w.seriesCreate("slot.java", ValueType.FLOAT64);
            w.insertSeriesValues(s, new long[] {T0}, Column.ofDoubles(1.0));

            List<FeedCursor> start = c.feedSlotCreate(
                    new FeedSlotSpec("java-slot", null, null, 3600, 16L << 20), FeedSlotSpec.ALL_VOLUMES);
            assertEquals(1, start.size());
            List<FeedSlotInfo> list = c.feedSlotList();
            assertEquals(1, list.size());
            assertEquals("java-slot", list.get(0).name());

            w.insertSeriesValues(s, new long[] {T0 + 1000}, Column.ofDoubles(2.0));
            List<FeedEvent> got1 = new ArrayList<>();
            c.feedSlot("java-slot", FeedOptions.defaults(), ev -> {
                if (ev.kind() == Kind.ROWS) {
                    got1.add(ev);
                    return false;
                }
                return true;
            });
            assertEquals(1, got1.size());
            assertEquals(T0 + 1000, got1.get(0).timestamps()[0]);
            c.feedAdvance("java-slot", List.of(got1.get(0).cursor()), 0);

            w.insertSeriesValues(s, new long[] {T0 + 2000}, Column.ofDoubles(3.0));
            List<FeedEvent> got2 = new ArrayList<>();
            c.feedSlot("java-slot", FeedOptions.defaults(), ev -> {
                if (ev.kind() == Kind.ROWS) {
                    got2.add(ev);
                    return false;
                }
                return true;
            });
            assertEquals(1, got2.size());
            assertEquals(T0 + 2000, got2.get(0).timestamps()[0]);

            c.feedSlotDrop("java-slot");
            assertTrue(c.feedSlotList().isEmpty());
        }
    }
}
