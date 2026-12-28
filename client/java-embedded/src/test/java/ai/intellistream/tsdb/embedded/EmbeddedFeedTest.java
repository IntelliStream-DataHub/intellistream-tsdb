// SPDX-License-Identifier: AGPL-3.0-only
package ai.intellistream.tsdb.embedded;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.FeedCursor;
import ai.intellistream.tsdb.FeedEvent;
import ai.intellistream.tsdb.FeedEvent.Kind;
import ai.intellistream.tsdb.FeedEvent.Origin;
import ai.intellistream.tsdb.FeedInfo;
import ai.intellistream.tsdb.FeedOptions;
import ai.intellistream.tsdb.Selector;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The change feed read in this process: every value type and kind of event, how each series takes rows, positions of busy
 * and of quiet volumes, and closing.
 */
class EmbeddedFeedTest {
    private static final long T0 = 1_704_067_200_000L;
    private static final FeedOptions OLDEST = FeedOptions.defaults().fromOldest(true);

    @TempDir
    Path tmp;

    /** Every change up to where the database's one volume stands now. */
    private static List<FeedEvent> all(EmbeddedDb db, FeedOptions o) throws TsdbException {
        List<FeedEvent> l = new ArrayList<>();
        long last = db.feedInfo().get(0).lastEvent();
        db.feed(o, ev -> {
            if (ev.kind() != Kind.POSITION)
                l.add(ev);
            return ev.cursor().event() < last;
        });
        return l;
    }

    @Test
    void everyTypeAndKind() throws Exception {
        FeedCursor at;
        long f;
        try (EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"))) {
            assertFalse(db.feedInfo().get(0).on());
            assertEquals(Status.ERR_INVALID,
                    assertThrows(TsdbException.class, () -> db.feed(OLDEST, ev -> true)).status());
            db.feedEnable(3600, 1L << 30, 0);
            FeedInfo i = db.feedInfo().get(0);
            assertTrue(i.on());
            assertEquals(List.of(3600, 10), List.of(i.retentionS(), i.minFreePct()));
            assertEquals(1L << 30, i.maxBytes());

            BitSet second = new BitSet();
            second.set(1);
            long[] ts = {T0, T0 + 1, T0 + 2};
            Column[] cols = {Column.ofFloats(1.5f, 0, -2), Column.ofDoubles(1.25, 0, 1e300),
                Column.ofLongs((1L << 60) + 1, 0, -5), Column.ofBools(true, false, true), Column.ofStates(1, 0, 2)};
            for (Column c : cols) {
                long id = db.seriesCreate("t." + c.type(), c.type());
                if (c.type() == ValueType.STATE) {
                    assertEquals(1, db.state(id, "on"));
                    assertEquals(2, db.state(id, "off"));
                }
                db.insertSeriesValues(id, ts, c.withNulls(second));
            }
            List<FeedEvent> got = all(db, OLDEST);
            assertEquals(cols.length, got.size(), got.toString());
            for (int k = 0; k < cols.length; k++) {
                FeedEvent ev = got.get(k);
                Column c = ev.values();
                assertEquals("t." + cols[k].type(), ev.name());
                assertEquals(Origin.WAL, ev.origin());
                assertArrayEquals(ts, ev.timestamps());
                assertEquals(cols[k].type(), c.type());
                assertEquals(second, c.nulls());
                for (int r = 0; r < 3; r += 2)
                    switch (c.type()) {
                        case FLOAT32 -> assertEquals(cols[k].floats()[r], c.floats()[r]);
                        case FLOAT64 -> assertEquals(cols[k].doubles()[r], c.doubles()[r]);
                        case INT64 -> assertEquals(cols[k].longs()[r], c.longs()[r]);
                        case BOOL -> assertEquals(cols[k].bools()[r], c.bools()[r]);
                        default -> assertEquals(cols[k].states()[r], c.states()[r]);
                    }
            }
            at = got.get(cols.length - 1).cursor();
            f = got.get(0).series();

            db.deleteRange(f, T0, T0 + 1);
            db.replaceRange(f, T0 + 1, T0 + 3, new long[] {T0 + 2}, Column.ofFloats(9));
            db.setRetention(f, 400L * 86_400_000);
        }
        /* a stored position goes on in another process' open; every option reaches the engine */
        try (EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"))) {
            FeedOptions o = FeedOptions.defaults().cursors(List.of(FeedCursor.fromBytes(at.toBytes())));
            List<FeedEvent> got = all(db, o);
            assertEquals(List.of(Kind.DELETE, Kind.DELETE, Kind.ROWS, Kind.RETENTION),
                    got.stream().map(FeedEvent::kind).toList());
            assertEquals(List.of(T0, T0 + 1), List.of(got.get(0).start(), got.get(0).end()));
            assertEquals(Origin.REPLACE, got.get(1).origin());
            assertTrue(got.get(2).completesGroup());
            assertEquals(400L * 86_400_000, got.get(3).limitMs());
            assertEquals(1, all(db, OLDEST.select(Selector.name("t.INT64"))).size());
            assertEquals(10, all(db, OLDEST.select(Selector.all()).series(f).volumes(0)).size()
                    + all(db, OLDEST.series(got.get(0).series() + 1)).size());
            assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () -> db.feed(o.volumes(7), ev -> true))
                    .status());
            FeedCursor bad = new FeedCursor(at.feedId() ^ 1, at.event(), at.check(), at.volume());
            List<FeedEvent> ends = new ArrayList<>();
            assertEquals(Status.ERR_FEED_RESET, assertThrows(TsdbException.class,
                    () -> db.feed(FeedOptions.defaults().cursors(List.of(bad)), ends::add)).status());
            assertEquals(Status.ERR_FEED_RESET, ends.get(ends.size() - 1).status());
            db.feedDisable();
            assertFalse(db.feedInfo().get(0).on());
        }
    }

    /** The position that comes once a second does not complete the large insert that it comes in the middle of. */
    @Test
    void aPositionInsideALargeInsert() throws Exception {
        try (EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"))) {
            db.feedEnable(0, 0, 0);
            long[] ts = new long[100_000];
            Arrays.setAll(ts, i -> T0 + i);
            db.insertSeriesValues(db.seriesCreate("big", ValueType.FLOAT32), ts, Column.ofFloats(new float[ts.length]));
            int[] rows = {0}, inside = {0};
            db.feed(OLDEST, ev -> {
                if (ev.kind() == Kind.ROWS) {
                    rows[0] += ev.timestamps().length;
                    LockSupport.parkNanos(150_000_000); /* more than a second for its 13 events */
                } else {
                    assertEquals(Kind.POSITION, ev.kind());
                    inside[0] += rows[0] > 0 ? 1 : 0;
                }
                assertEquals(rows[0] == 0 || rows[0] == ts.length, ev.completesGroup(), ev.toString());
                return rows[0] < ts.length;
            });
            assertTrue(inside[0] > 0);
        }
    }

    /** Every event with a series says whether its times are unique; one without a series has no flags. */
    @Test
    void theFlagsOfTheSeries() throws Exception {
        try (EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"))) {
            db.feedEnable(0, 0, 0);
            long u = db.seriesCreate("flags.unique", ValueType.FLOAT64, null, true);
            long d = db.seriesCreate("flags.default", ValueType.FLOAT64), n = db.counterCreate("flags.counter");
            for (long id : new long[] {u, d, n}) {
                db.insertSeriesValues(id, new long[] {T0, T0}, id == n ? Column.ofCounters(1, 2)
                        : Column.ofDoubles(1, 2));
                db.replaceRange(id, T0 + 5, T0 + 6, new long[] {T0 + 5}, id == n ? Column.ofCounters(3)
                        : Column.ofDoubles(3));
                db.deleteRange(id, T0 + 5, T0 + 6);
                db.setRetention(id, 400L * 86_400_000);
            }
            db.setRetentionAll(500L * 86_400_000);
            db.dropBefore(T0 - 86_400_000);
            List<FeedEvent> got = all(db, OLDEST);
            int without = 0;
            for (FeedEvent ev : got) {
                assertEquals(ev.series() == u ? TsdbClient.SERIES_UNIQUE_TS : 0, ev.seriesFlags(), ev.toString());
                assertEquals(ev.series() == u, ev.uniqueTimestamps());
                if (ev.series() == 0)
                    without++;
                else
                    assertEquals(db.seriesFlags(ev.series()), ev.seriesFlags(), ev.toString());
                if (ev.kind() == Kind.ROWS)
                    assertEquals(ev.series() == n ? ValueType.COUNTER : ValueType.FLOAT64, ev.values().type());
            }
            assertEquals(3 * 5, got.size() - without, got.toString());
            assertTrue(without >= 1, got.toString());
        }
    }

    /**
     * A volume without selected writes has a position from the start, and it moves on while another volume is written to
     * all the time. So the stored positions name every volume, and what is written to the quiet one meanwhile comes
     * after a resume.
     */
    @Test
    void theQuietVolumesPositionComesWhileAnotherIsBusy() throws Exception {
        try (EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db").toString(),
                new EmbeddedOptions().fsync(false).createVolumes(true))) {
            long busy = db.seriesCreate("sel.busy", ValueType.INT64);
            long quiet = db.seriesCreate("sel.quiet", ValueType.INT64, tmp.resolve("v1").toString());
            long other = db.seriesCreate("other", ValueType.INT64, tmp.resolve("v1").toString());
            db.feedEnable(0, 0, 0);
            Map<Integer, FeedCursor> stored = new HashMap<>();
            List<FeedEvent> first = new ArrayList<>();
            FeedOptions sel = FeedOptions.defaults().select(Selector.prefix("sel."));
            AtomicBoolean stop = new AtomicBoolean();
            /* a row every few ms: far less than a second without an event, and the reader still gets to the end */
            CompletableFuture<Long> writer = new CompletableFuture<>();
            Thread w = new Thread(() -> {
                try {
                    long n = 0;
                    for (; !stop.get(); n++) {
                        write(db, busy, n);
                        Thread.sleep(5);
                    }
                    writer.complete(n);
                } catch (Throwable t) {
                    writer.completeExceptionally(t);
                }
            });
            long[] rows = {0}, begun = {0};
            boolean[] moved = {false};
            try {
                db.feed(sel, ev -> {
                    stored.put(ev.cursor().volume(), ev.cursor());
                    if (first.size() < 2) {
                        first.add(ev);
                        if (first.size() == 2) {
                            begun[0] = System.nanoTime();
                            write(db, other, 0); /* nobody selected it: only a position tells that it was passed */
                            w.start();
                        }
                        return true;
                    }
                    if (ev.kind() == Kind.ROWS)
                        rows[0]++;
                    moved[0] = ev.kind() == Kind.POSITION && ev.cursor().volume() == 1 && first.stream()
                            .allMatch(e -> e.cursor().volume() != 1 || ev.cursor().event() > e.cursor().event());
                    return !moved[0] && System.nanoTime() - begun[0] < 60_000_000_000L;
                });
            } finally {
                stop.set(true);
            }
            assertEquals(List.of(Kind.POSITION, Kind.POSITION), first.stream().map(FeedEvent::kind).toList());
            assertEquals(Set.of(0, 1), Set.copyOf(first.stream().map(e -> e.cursor().volume()).toList()));
            assertTrue(moved[0], "no position of the quiet volume in 60 s, after " + rows[0] + " rows of the busy one");
            assertTrue(rows[0] > 0);
            assertTrue(writer.get(60, TimeUnit.SECONDS) > 0);

            write(db, quiet, 7);
            List<FeedEvent> later = new ArrayList<>();
            db.feed(sel.cursors(stored.values()), ev -> {
                if (ev.kind() == Kind.ROWS && ev.series() == quiet)
                    later.add(ev);
                return later.isEmpty() && ev.kind() != Kind.END;
            });
            assertEquals(1, later.size());
            assertEquals(7, later.get(0).values().longs()[0]);

            /* the positions come first where events are waiting as well: a consumer that stops early holds them all */
            List<FeedEvent> head = new ArrayList<>();
            db.feed(OLDEST, ev -> {
                head.add(ev);
                return head.size() < 3;
            });
            assertEquals(List.of(Kind.POSITION, Kind.POSITION, Kind.ROWS), head.stream().map(FeedEvent::kind).toList());
            assertEquals(Set.of(0, 1), Set.copyOf(head.stream().limit(2).map(e -> e.cursor().volume()).toList()));
        }
    }

    private static void write(EmbeddedDb db, long series, long i) {
        try {
            db.insertSeriesValues(series, new long[] {T0 + i}, Column.ofLongs(i));
        } catch (TsdbException e) {
            throw new IllegalStateException(e);
        }
    }

    /** close() waits for calls that end, never for a feed, which has no end of its own; nor does it hold others up. */
    @Test
    void closeWhileAFeedRuns() throws Exception {
        EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"));
        db.feedEnable(0, 0, 0);
        CountDownLatch begun = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean();
        CompletableFuture<Void> feed = CompletableFuture.runAsync(() -> {
            try {
                db.feed(FeedOptions.defaults(), ev -> {
                    begun.countDown();
                    return !stop.get();
                });
            } catch (TsdbException e) {
                throw new IllegalStateException(e);
            }
        });
        assertTrue(begun.await(60, TimeUnit.SECONDS));
        assertTrue(assertThrows(IllegalStateException.class, db::close).getMessage().contains("stop it first"));
        db.series("still.open");
        stop.set(true);
        feed.get(60, TimeUnit.SECONDS);
        assertThrows(IllegalArgumentException.class, () -> {
            db.feed(OLDEST, ev -> {
                throw new IllegalArgumentException("mine");
            });
        });
        db.close();
        assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, () -> db.feed(OLDEST, ev -> true)).status());
    }

    /**
     * close() gets its turn while other threads call without a pause, each call longer than any wait it might give up
     * and begin again: it once waited 50 ms at a time, let every waiting call in each time, and never closed.
     */
    @Test
    void closeGetsItsTurnAmongBusyThreads() throws Exception {
        EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"));
        long s = db.series("s");
        db.insert(s, new long[] {T0}, new float[] {1}, 0, 1);
        int nt = 16;
        CountDownLatch begun = new CountDownLatch(nt);
        List<CompletableFuture<Integer>> calls = new ArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(nt + 1);
        try {
            for (int k = 0; k < nt; k++) {
                Random len = new Random(k); /* calls of one length fall into step, and all end at once now and then */
                calls.add(CompletableFuture.supplyAsync(() -> {
                    int n = 0;
                    try {
                        for (;; n++) /* until the database is closed */
                            db.queryRaw(s, T0, T0 + 1, (ts, vals, cnt) -> {
                                begun.countDown();
                                pause(100 + len.nextInt(200));
                                return true;
                            });
                    } catch (TsdbException e) {
                        return e.status() == Status.ERR_IO ? n : -1;
                    }
                }, pool));
            }
            assertTrue(begun.await(60, TimeUnit.SECONDS));
            CompletableFuture<Void> closed = CompletableFuture.runAsync(() -> {
                try {
                    db.close();
                } catch (TsdbException e) {
                    throw new IllegalStateException(e);
                }
            }, pool);
            closed.get(10, TimeUnit.SECONDS); /* the calls in progress end within 0.3 s */
            for (CompletableFuture<Integer> c : calls)
                assertTrue(c.get(10, TimeUnit.SECONDS) >= 0, "a call failed, and not because the database is closed");
        } finally {
            pool.shutdownNow();
        }
    }

    /** A feed that comes while close() waits for a call is refused: it would hold up the close with no end. */
    @Test
    void noFeedStartsWhileCloseWaits() throws Exception {
        EmbeddedDb db = EmbeddedDb.open(tmp.resolve("db"));
        db.feedEnable(0, 0, 0);
        long s = db.series("s");
        db.insert(s, new long[] {T0}, new float[] {1}, 0, 1);
        CountDownLatch begun = new CountDownLatch(1), go = new CountDownLatch(1);
        CompletableFuture<Void> call = CompletableFuture.runAsync(() -> {
            try {
                db.queryRaw(s, T0, T0 + 1, (ts, vals, cnt) -> {
                    begun.countDown();
                    try {
                        return go.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        return false;
                    }
                });
            } catch (TsdbException e) {
                throw new IllegalStateException(e);
            }
        });
        assertTrue(begun.await(60, TimeUnit.SECONDS));
        Thread closer = new Thread(() -> {
            try {
                db.close();
            } catch (TsdbException e) {
                throw new IllegalStateException(e);
            }
        });
        closer.start();
        while (closer.getState() != Thread.State.WAITING) { /* in the lock's queue, behind the call */
            assertTrue(closer.isAlive(), "close() did not wait for the call in progress");
            pause(5);
        }
        assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, () -> db.feed(OLDEST, ev -> false)).status());
        go.countDown();
        call.get(60, TimeUnit.SECONDS);
        closer.join(60_000);
        assertTrue(!closer.isAlive(), "close() did not end after the last call");
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
