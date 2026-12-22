// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Protocol version 18: a filter on the value, the first and last value of every bucket, and resampling. A real
 * tsdbd's answers are compared with what this file computes from the rows, the multi-series calls and the fluent
 * builders with the single calls.
 */
class V018QueriesTest {
    private static final long T0 = 1_704_067_200_000L, MIN = Long.MIN_VALUE, MAX = Long.MAX_VALUE;
    private static final int N = 20_000;
    private static final int STEP = 1_000;
    private static final QueryOptions ALL = QueryOptions.defaults();

    @TempDir
    Path tmp;

    /** Row {@code i}'s value; every 97th row is null (NaN here). */
    private static double v(int i) {
        return i % 97 == 3 ? Double.NaN : (i * 37 % 1000) / 4.0;
    }

    private long f, meter, state;
    private int on;

    private void load(TsdbClient c) throws TsdbException {
        long[] ts = new long[N], m = new long[N];
        double[] d = new double[N];
        int[] s = new int[N];
        BitSet nulls = new BitSet();
        state = c.seriesCreate("v18.state", ValueType.STATE);
        on = c.state(state, "on");
        int off = c.state(state, "off");
        for (int i = 0; i < N; i++) {
            ts[i] = T0 + (long) i * STEP;
            d[i] = Double.isNaN(v(i)) ? 0 : v(i);
            if (Double.isNaN(v(i)))
                nulls.set(i);
            m[i] = (1L << 60) + 3L * i; /* past 2^53, where a double cannot tell neighbours apart */
            s[i] = i / 10 % 2 == 0 ? on : off;
        }
        f = c.seriesCreate("v18.f64", ValueType.FLOAT64);
        meter = c.seriesCreate("v18.i64", ValueType.INT64);
        c.insertSeriesValues(f, ts, Column.ofDoubles(d).withNulls(nulls));
        c.insertSeriesValues(meter, ts, Column.ofLongs(m));
        c.insertSeriesValues(state, ts, Column.ofStates(s));
        c.flush();
    }

    private static void invalid(Executable e) {
        assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, e).status());
    }

    @Test
    void filters() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            load(c);
            ValueFilter hot = ValueFilter.between(200, 249);
            QueryOptions q = ALL.filter(hot);
            List<Long> ts = new ArrayList<>();
            double sum = 0;
            for (int i = 0; i < N; i++) {
                if (v(i) >= 200 && v(i) <= 249) {
                    ts.add(T0 + (long) i * STEP);
                    sum += v(i);
                }
            }
            assertFalse(ts.isEmpty());
            ValuePoints rows = c.queryValues(f, MIN, MAX, q);
            assertEquals(ts, boxed(rows.timestamps()));
            for (int i = 0; i < rows.size(); i++)
                assertEquals(v((int) ((rows.timestamps()[i] - T0) / STEP)), rows.values().getDouble(i));
            /* newest first, limited: the limit counts matching rows */
            assertEquals(List.of(ts.get(ts.size() - 1), ts.get(ts.size() - 2)),
                    boxed(c.queryValues(f, MIN, MAX, q.newestFirst().limit(2)).timestamps()));
            int[] seen = {0};
            assertTrue(c.queryValues(f, MIN, MAX, q, (t, col, n) -> {
                seen[0] += n;
                return true;
            }));
            assertEquals(ts.size(), seen[0]);
            /* the aggregates of the matching rows: fixed, calendar (UTC, and a zone: bounds), bounds, the spread */
            Bucket one = c.queryAgg(f, MIN, MAX, 0, q).get(0);
            assertEquals(ts.size(), one.count());
            assertEquals(sum, one.sum());
            for (Group g : List.of(Group.of(Unit.HOUR), Group.of(Unit.HOUR).in("Europe/Oslo"))) {
                assertEquals(ts.size(), c.queryGroup(f, MIN, MAX, g, q).stream().mapToLong(Bucket::count).sum());
                assertEquals(ts.size(), c.querySpreadGroup(f, MIN, MAX, g, q).stream()
                        .mapToLong(SpreadBucket::sampleCount).sum());
            }
            assertEquals(ts.stream().filter(t -> t < T0 + 5_000_000).count(),
                    c.queryBounds(f, MIN, MAX, new long[] {T0, T0 + 5_000_000}, q).get(0).count());
            ValuePoints l = c.queryLttb(f, MIN, MAX, 10, q);
            assertEquals(10, l.size());
            assertTrue(ts.containsAll(boxed(l.timestamps())));
            /* longs are compared exactly */
            long x = (1L << 60) + 3 * 1234;
            assertEquals(List.of(T0 + 1234L * STEP),
                    boxed(c.queryValues(meter, MIN, MAX, ALL.filter(ValueFilter.equalTo(x))).timestamps()));
            assertEquals(0, c.queryValues(meter, MIN, MAX, ALL.filter(ValueFilter.equalTo(x + 1))).size());
            /* a state can only be compared for equality */
            assertEquals(N / 2, c.queryAgg(state, MIN, MAX, 0, ALL.filter(ValueFilter.equalTo(on))).get(0).count());
            QueryOptions wrong = ALL.filter(ValueFilter.betweenExact(0, on + 1));
            invalid(() -> c.queryAgg(state, MIN, MAX, 0, wrong));
            /* also where there are no rows, and in local periods, for which the client asks about the rows first */
            for (Group g : List.of(Group.of(Unit.HOUR), Group.of(Unit.HOUR).in("Europe/Oslo"))) {
                invalid(() -> c.queryGroup(state, 0, 1000, g, wrong));
                invalid(() -> c.querySpreadGroup(state, 0, 1000, g, wrong));
                invalid(() -> c.queryFirstLastGroup(state, 0, 1000, g, wrong));
                assertTrue(c.queryGroup(state, 0, 1000, g, ALL.filter(ValueFilter.equalTo(on))).isEmpty());
                /* many series in one call: each has the answer of the single call */
                long[] two = {state, f};
                MultiOptions mo = MultiOptions.defaults();
                for (List<? extends SeriesResult<?>> r : List.of(
                        c.queryBucketsMulti(two, 0, 1000, Buckets.group(g), wrong, mo),
                        c.querySpreadMulti(two, 0, 1000, Buckets.group(g), wrong, mo),
                        c.queryFirstLastMulti(two, 0, 1000, Buckets.group(g), wrong, mo))) {
                    assertEquals(Status.ERR_INVALID, r.get(0).status());
                    assertEquals(List.of(), r.get(1).get());
                }
            }
            invalid(() -> c.queryValues(f, MIN, MAX, ALL.filter(ValueFilter.between(2, 1))));
            invalid(() -> c.queryValues(f, MIN, MAX, ALL.filter(ValueFilter.atLeast(Double.NaN))));
            /* float32 rows, by the raw calls */
            long r = c.series("v18.f32");
            c.insert(r, new long[] {T0, T0 + 1, T0 + 2}, new float[] {1, 2, 3});
            assertEquals(List.of(T0 + 1, T0 + 2),
                    boxed(c.queryPoints(r, MIN, MAX, ALL.filter(ValueFilter.atLeast(2))).timestamps()));
            assertTrue(c.queryRaw(r, MIN, MAX, ALL.filter(ValueFilter.atMost(1)), (t, vals, n) -> {
                assertEquals(1, n);
                assertEquals(T0, t[0]);
                return true;
            }));
            /* the builders are the same queries */
            assertEquals(ts, boxed(c.points(f).matching(hot).executeValues().timestamps()));
            assertEquals(List.of(one), c.aggregate(f).matching(hot).execute());
            assertEquals(ts.size(), c.spread(f).matching(hot).execute().get(0).sampleCount());
            assertEquals(boxed(l.timestamps()),
                    boxed(c.downsample(f).maxPoints(10).matching(hot).execute().timestamps()));
        }
    }

    /*
     * Numbers of bounds that leave less than the fields byte (1) and the filter (17) need free in the client's send
     * buffer of 1 MiB: after the 46 bytes before the bounds, 131,064 of them leave exactly 18, 131,065 leave 10 and
     * 131,066 leave 2; 131,072 more fill the next buffer the same way, and 262,138 leave nothing.
     */
    private static final int[] TIGHT = {131_064, 131_065, 131_066, 131_067, 262_136, 262_137, 262_138, 262_139};

    /** What follows the bounds goes out whole, and the same bytes go out again after a refusal. */
    @Test
    void boundsThatFillTheSendBuffer() throws Exception {
        long id = 1L << 32;
        ValueFilter hot = ValueFilter.between(-1.5, 2.5);
        int[] calls = {0};
        /* every request is refused once: the second frame is the one that the client kept */
        try (CompressionTest.FakeServer s = new CompressionTest.FakeServer(Protocol.VERSION, f -> new byte[4],
                     f -> calls[0]++ % 2 == 0 ? Status.ERR_UNAVAILABLE : 0);
             TsdbClient c = TsdbClient.connect("127.0.0.1", s.port())) {
            s.refusal = HaTest.unavailableBody(0, 1); /* ask again after 1 ms; without a body it is a second */
            c.setRetry(Duration.ofSeconds(30));
            for (int n : TIGHT) {
                long[] bounds = bounds(n);
                for (ValueFilter f : new ValueFilter[] {null, hot}) {
                    QueryOptions q = f == null ? ALL : ALL.filter(f);
                    int filter = f == null ? 0 : Protocol.QFIELDS_FILTER;
                    s.frames.clear();
                    assertEquals(0, c.queryBounds(id, MIN, MAX, bounds, q).size());
                    assertEquals(0, c.querySpreadBounds(id, MIN, MAX, bounds, q).size());
                    assertEquals(0, c.queryFirstLastBounds(id, MIN, MAX, bounds, q).size());
                    assertEquals(6, s.frames.size());
                    int[] fields = {filter, Protocol.SPREAD | filter, Protocol.QFIELDS_FIRST_LAST | filter};
                    for (int i = 0; i < 6; i++) {
                        assertEquals(Protocol.OP_QUERY_BOUNDS, (byte) s.frames.get(i).op());
                        assertEquals(boundsPayload(id, bounds, fields[i / 2], f), s.frames.get(i).payload(),
                                n + " bounds, fields " + fields[i / 2] + ", frame " + i);
                    }
                }
            }
        }
    }

    /** The same numbers of bounds asked of tsdbd, each followed by a request that finds the connection in order. */
    @Test
    void manyBoundsAnswered() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            long id = c.seriesCreate("v18.bounds", ValueType.FLOAT64);
            c.insertSeriesValues(id, new long[] {T0, T0 + 1, T0 + 131_000, T0 + 131_000, T0 + 500_000},
                    Column.ofDoubles(1, 2, 3, 4, 5));
            for (Duration retry : new Duration[] {Duration.ofSeconds(30), Duration.ZERO}) {
                c.setRetry(retry);
                for (int n : TIGHT) {
                    long[] bounds = bounds(n);
                    QueryOptions some = ALL.filter(ValueFilter.atLeast(2));
                    assertEquals(List.of(1L, 1L, 2L, 1L), counts(c.queryBounds(id, MIN, MAX, bounds, ALL)));
                    assertEquals(List.of(1L, 2L, 1L), counts(c.queryBounds(id, MIN, MAX, bounds, some)));
                    assertEquals(List.of(1L, 1L, 2L, 1L), c.queryFirstLastBounds(id, MIN, MAX, bounds, ALL).stream()
                            .map(b -> b.bucket().count()).toList());
                    List<FirstLastBucket> fl = c.queryFirstLastBounds(id, MIN, MAX, bounds, some);
                    assertEquals(List.of(2.0, 3.0, 5.0), fl.stream().map(FirstLastBucket::first).toList());
                    assertEquals(List.of(2.0, 4.0, 5.0), fl.stream().map(FirstLastBucket::last).toList());
                    assertEquals(3, c.querySpreadBounds(id, MIN, MAX, bounds, some).size());
                    assertEquals(id, c.series("v18.bounds", false));
                }
            }
        }
    }

    private static long[] bounds(int n) {
        long[] b = new long[n];
        for (int i = 0; i < n; i++)
            b[i] = T0 + i;
        return b;
    }

    private static List<Long> counts(List<Bucket> l) {
        return l.stream().map(Bucket::count).toList();
    }

    /** The payload of QUERY_BOUNDS as include/tsdb_protocol.h has it. */
    private static ByteBuffer boundsPayload(long id, long[] bounds, int fields, ValueFilter f) {
        ByteBuffer b = ByteBuffer.allocate(37 + bounds.length * 8 + (fields != 0 ? 1 : 0) + (f != null ? 17 : 0))
                .order(ByteOrder.LITTLE_ENDIAN);
        b.putLong(id).putLong(MIN).putLong(MAX).put((byte) 0).putLong(0).putInt(bounds.length);
        for (long x : bounds)
            b.putLong(x);
        if (fields != 0)
            b.put((byte) fields);
        if (f != null)
            b.put((byte) 1).putDouble(f.min()).putDouble(f.max());
        return b.flip();
    }

    @Test
    void firstAndLast() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            load(c);
            long iv = 60_000;
            List<FirstLastBucket> b = c.queryFirstLast(f, T0, MAX, iv, ALL);
            assertEquals(c.queryAgg(f, T0, MAX, iv), b.stream().map(FirstLastBucket::bucket).toList());
            for (FirstLastBucket x : b) {
                int lo = (int) ((x.start() - T0) / STEP), hi = Math.min(N, lo + (int) (iv / STEP)) - 1;
                while (Double.isNaN(v(lo)))
                    lo++;
                while (Double.isNaN(v(hi)))
                    hi--;
                assertEquals(new FirstLastBucket(x.bucket(), T0 + (long) lo * STEP, T0 + (long) hi * STEP, v(lo), v(hi),
                        0, 0), x);
                assertEquals(v(hi) - v(lo), x.delta());
            }
            FirstLastBucket m = c.queryFirstLast(meter, MIN, MAX, 0, ALL).get(0);
            assertEquals(3L * (N - 1), m.exactDelta());
            FirstLastBucket s = c.queryFirstLast(state, MIN, MAX, 0, ALL).get(0);
            assertTrue(Double.isNaN(s.first()));
            assertEquals(on, s.firstExact());
            Group oslo = Group.of(Unit.HOUR).in("Europe/Oslo");
            List<FirstLastBucket> g = c.queryFirstLastGroup(f, MIN, MAX, oslo, ALL);
            assertEquals(c.queryFirstLastGroup(f, MIN, MAX, Group.of(Unit.HOUR), ALL), g);
            FirstLastBucket whole = c.queryFirstLastBounds(f, MIN, MAX, new long[] {T0}, ALL).get(0);
            assertEquals(g.get(0).first(), whole.first());
            assertEquals(g.get(g.size() - 1).last(), whole.last());
            assertEquals(b, c.firstLast(f).between(T0, MAX).everyMs(iv).execute());
            invalid(() -> c.queryFirstLast(f, MIN, MAX, -1, ALL));
            /* first and last of the matching rows */
            FirstLastBucket hot = c.queryFirstLast(f, MIN, MAX, 0, ALL.filter(ValueFilter.between(200, 249))).get(0);
            ValuePoints rows = c.queryValues(f, MIN, MAX, ALL.filter(ValueFilter.between(200, 249)));
            assertEquals(rows.timestamps()[0], hot.firstTs());
            assertEquals(rows.values().getDouble(rows.size() - 1), hot.last());
        }
    }

    @Test
    void resampling() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            long id = c.seriesCreate("v18.sparse", ValueType.FLOAT64);
            c.insertSeriesValues(id, new long[] {T0, T0 + 100, T0 + 1_000}, Column.ofDoubles(0, 10, 100));
            ValuePoints p = c.queryResample(id, T0 - 50, T0 + 1_100, 50, ResampleOptions.previous());
            assertEquals(23, p.size());
            assertEquals(T0 - 50, p.timestamps()[0]);
            assertEquals(T0 + 1_050, p.timestamps()[22]);
            assertEquals(asList(null, 0.0, 0.0, 10.0, 10.0), values(p).subList(0, 5));
            assertEquals(100.0, values(p).get(22)); /* it holds past the last reading */
            ValuePoints l = c.queryResample(id, T0 - 50, T0 + 1_100, 50, ResampleOptions.linear());
            assertEquals(asList(null, 0.0, 5.0, 10.0, 15.0), values(l).subList(0, 5));
            assertEquals(null, values(l).get(22));
            /* readings 900 ms apart are not joined */
            List<Double> g = values(c.queryResample(id, T0 - 50, T0 + 1_100, 50,
                    ResampleOptions.linear().maxGap(Duration.ofMillis(500))));
            assertEquals(asList(10.0, null), g.subList(3, 5));
            assertEquals(100.0, g.get(21));
            /* the newest two times, nulls counted */
            ValuePoints d = c.queryResample(id, T0 - 50, T0 + 1_100, 50, ResampleOptions.linear().order(Order.DESC)
                    .limit(2));
            assertEquals(List.of(T0 + 1_050, T0 + 1_000), boxed(d.timestamps()));
            assertEquals(asList(null, 100.0), values(d));
            for (ResampleMethod m : ResampleMethod.values()) {
                ValuePoints x = c.queryResample(id, T0, T0 + 1_001, 100, ResampleOptions.of(m));
                assertEquals(11, x.size());
                assertEquals(10.0, values(x).get(1), m.name());
                assertEquals(values(x), values(c.resample(id).between(T0, T0 + 1_001).every(Duration.ofMillis(100))
                        .method(m).execute()), m.name());
            }
            /* a type of its own for a state, and no line between two states */
            long s = c.seriesCreate("v18.st", ValueType.STATE);
            int code = c.state(s, "on");
            c.insertSeriesValues(s, new long[] {T0}, Column.ofStates(code));
            ValuePoints st = c.queryResample(s, T0 + 5, T0 + 6, 0, ResampleOptions.previous());
            assertEquals(ValueType.STATE, st.type());
            assertEquals(code, st.values().states()[0]);
            invalid(() -> c.queryResample(s, T0, T0 + 6, 1, ResampleOptions.linear()));
            invalid(() -> c.queryResample(id, T0, T0 + 6, -1, ResampleOptions.linear()));
            assertEquals(Status.ERR_TOO_MANY_BUCKETS, assertThrows(TsdbException.class,
                    () -> c.queryResample(id, 0, MAX, 1, ResampleOptions.linear())).status());
            assertThrows(IllegalStateException.class, () -> c.resample(id).execute());
            /* an unknown series: no times, of the type the method gives */
            for (ResampleMethod m : ResampleMethod.values()) {
                ValuePoints none = c.queryResample((1L << 32) | 999_999, T0, T0 + 10, 1, ResampleOptions.of(m));
                assertEquals(0, none.size());
                assertEquals(m.computes() ? ValueType.FLOAT64 : ValueType.FLOAT32, none.type(), m.name());
            }
            /* more times than an array holds (100 here) are an error, never the first of them alone */
            int old = TsdbClient.collectLimit;
            TsdbClient.collectLimit = 100;
            try {
                assertEquals(100, c.queryResample(id, T0, T0 + 100, 1, ResampleOptions.linear()).size());
                assertEquals(Status.ERR_NOMEM, assertThrows(TsdbException.class,
                        () -> c.queryResample(id, T0, T0 + 101, 1, ResampleOptions.linear())).status());
            } finally {
                TsdbClient.collectLimit = old;
            }
            assertEquals(101, c.queryResample(id, T0, T0 + 101, 1, ResampleOptions.linear()).size());
        }
    }

    @Test
    void manySeriesAnswerAsOne() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            load(c);
            long[] ids = {f, meter, state, f};
            MultiOptions mo = MultiOptions.defaults();
            /* a range the state series refuses: its error alone */
            QueryOptions q = ALL.filter(ValueFilter.atLeast(100)).newestFirst().limit(7);
            List<SeriesResult<ValuePoints>> rows = c.queryValuesMulti(ids, MIN, MAX, q, mo);
            assertEquals(boxed(c.queryValues(f, MIN, MAX, q).timestamps()), boxed(rows.get(0).get().timestamps()));
            assertEquals(boxed(c.queryValues(meter, MIN, MAX, q).timestamps()), boxed(rows.get(1).get().timestamps()));
            assertEquals(Status.ERR_INVALID, rows.get(2).status());
            assertEquals(boxed(c.queryLttb(f, MIN, MAX, 9, q).timestamps()),
                    boxed(c.queryLttbMulti(ids, MIN, MAX, 9, q, mo).get(3).get().timestamps()));
            Group oslo = Group.of(Unit.HOUR).in("Europe/Oslo");
            for (Buckets b : List.of(Buckets.one(), Buckets.every(60_000), Buckets.group(Group.of(Unit.HOUR)),
                    Buckets.group(oslo), Buckets.bounds(new long[] {T0, T0 + 7_000}),
                    Buckets.intervals(new long[] {0, 60_000, 0, 3_600_000}))) {
                List<SeriesResult<List<FirstLastBucket>>> fl = c.queryFirstLastMulti(ids, MIN, MAX, b, ALL, mo);
                List<SeriesResult<List<FirstLastBucket>>> ff = c.queryFirstLastMulti(ids, MIN, MAX, b, q, mo);
                List<SeriesResult<List<SpreadBucket>>> sp = c.querySpreadMulti(ids, MIN, MAX, b, q, mo);
                for (int i = 0; i < 2; i++) {
                    assertEquals(single(c, ids[i], b, i, ALL), fl.get(i).get(), b + " " + i);
                    assertEquals(single(c, ids[i], b, i, q), ff.get(i).get(), b + " filtered " + i);
                    assertEquals(ff.get(i).get().stream().map(FirstLastBucket::bucket).toList(),
                            sp.get(i).get().stream().map(SpreadBucket::bucket).toList(), b + " spread " + i);
                }
            }
            for (ResampleMethod m : ResampleMethod.values()) {
                ResampleOptions o = ResampleOptions.of(m).maxGapMs(5_000).order(Order.DESC).limit(40);
                List<SeriesResult<ValuePoints>> r = c.queryResampleMulti(ids, T0, T0 + 100_000, 250, o, mo);
                for (int i = 0; i < ids.length; i++) {
                    if (ids[i] == state && m.computes()) {
                        assertEquals(Status.ERR_INVALID, r.get(i).status());
                        continue;
                    }
                    ValuePoints want = c.queryResample(ids[i], T0, T0 + 100_000, 250, o);
                    assertEquals(want.type(), r.get(i).get().type());
                    assertEquals(boxed(want.timestamps()), boxed(r.get(i).get().timestamps()));
                    assertEquals(values(want), values(r.get(i).get()), m + " " + i);
                }
            }
            /* each series its own range */
            List<SeriesResult<ValuePoints>> own = c.queryResampleMulti(new long[] {f, f}, 0, 0, 1_000,
                    ResampleOptions.previous(), mo.starts(new long[] {T0, T0 + 5_000}).ends(new long[] {T0 + 2_000,
                        T0 + 9_000}));
            assertEquals(2, own.get(0).get().size());
            assertEquals(4, own.get(1).get().size());
            invalid(() -> c.queryResampleMulti(ids, T0, T0 + 1, -1, ResampleOptions.previous(), mo));
        }
    }

    private static List<FirstLastBucket> single(TsdbClient c, long id, Buckets b, int i, QueryOptions q)
            throws TsdbException {
        return switch (b.kind()) {
            case GROUP -> c.queryFirstLastGroup(id, MIN, MAX, b.group(), q);
            case BOUNDS -> c.queryFirstLastBounds(id, MIN, MAX, b.bounds(), q);
            case INTERVALS -> c.queryFirstLast(id, MIN, MAX, b.intervals()[i], q);
            default -> c.queryFirstLast(id, MIN, MAX, b.interval(), q);
        };
    }

    /** A server of version 17 would take the new bytes for damage: it must get none of them. */
    @Test
    void anOlderServerIsNotAsked() throws Exception {
        ValueFilter hot = ValueFilter.atLeast(1);
        long id = 1L << 32;
        Group oslo = Group.of(Unit.DAY).in("Europe/Oslo");
        MultiOptions mo = MultiOptions.defaults();
        long[] ids = {id};
        long[] bounds = {0};
        /* the fake server answers HELLO and nothing else: a request sent to it would wait and time out */
        try (CompressionTest.FakeServer s = new CompressionTest.FakeServer(17);
             TsdbClient c = TsdbClient.connect("127.0.0.1", s.port())) {
            QueryOptions q = ALL.filter(hot);
            invalid(() -> c.queryPoints(id, 0, 1, q));
            invalid(() -> c.queryRaw(id, 0, 1, q, (t, v, n) -> true));
            invalid(() -> c.queryValues(id, 0, 1, q));
            invalid(() -> c.queryLttb(id, 0, 1, 3, q));
            invalid(() -> c.queryAgg(id, 0, 1, 0, q));
            invalid(() -> c.queryGroup(id, 0, 1, oslo, q));
            invalid(() -> c.queryBounds(id, 0, 1, bounds, q));
            invalid(() -> c.querySpread(id, 0, 1, 0, q));
            invalid(() -> c.querySpreadGroup(id, 0, 1, oslo, q));
            invalid(() -> c.queryFirstLast(id, 0, 1, 0, ALL));
            invalid(() -> c.queryFirstLastGroup(id, 0, 1, oslo, ALL));
            invalid(() -> c.queryFirstLastBounds(id, 0, 1, bounds, ALL));
            invalid(() -> c.queryResample(id, 0, 1, 1, ResampleOptions.previous()));
            invalid(() -> c.queryValuesMulti(ids, 0, 1, q, mo));
            invalid(() -> c.queryLttbMulti(ids, 0, 1, 3, q, mo));
            invalid(() -> c.queryBucketsMulti(ids, 0, 1, Buckets.group(oslo), q, mo));
            invalid(() -> c.queryFirstLastMulti(ids, 0, 1, Buckets.group(oslo), ALL, mo));
            invalid(() -> c.queryResampleMulti(ids, 0, 1, 1, ResampleOptions.previous(), mo));
            assertTrue(c.isOpen());
        }
    }

    private static List<Long> boxed(long[] a) {
        List<Long> l = new ArrayList<>();
        for (long x : a)
            l.add(x);
        return l;
    }

    private static List<Double> asList(Double... a) {
        return java.util.Arrays.asList(a);
    }

    /** The values as doubles, null for a null. */
    private static List<Double> values(ValuePoints p) {
        List<Double> l = new ArrayList<>();
        for (int i = 0; i < p.size(); i++)
            l.add(p.values().isNull(i) ? null : p.values().getDouble(i));
        return l;
    }
}
