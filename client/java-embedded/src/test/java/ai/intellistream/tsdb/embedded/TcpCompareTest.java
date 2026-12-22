// SPDX-License-Identifier: AGPL-3.0-only
package ai.intellistream.tsdb.embedded;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.Group;
import ai.intellistream.tsdb.Latest;
import ai.intellistream.tsdb.LatestOptions;
import ai.intellistream.tsdb.MultiOptions;
import ai.intellistream.tsdb.Order;
import ai.intellistream.tsdb.ResampleMethod;
import ai.intellistream.tsdb.ResampleOptions;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.TwaOptions;
import ai.intellistream.tsdb.Unit;
import ai.intellistream.tsdb.ValuePoints;
import ai.intellistream.tsdb.ValueType;

import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The same data answers the same through both doors: written embedded, then served by build/tsdbd from the same
 * directory and read with the TCP client, every query is compared with the embedded answer.
 */
class TcpCompareTest {
    /** The answers of a latest call as text: the row, or the status (the messages differ between the doors). */
    static String answers(List<ai.intellistream.tsdb.SeriesResult<Latest>> r) {
        StringBuilder b = new StringBuilder();
        for (ai.intellistream.tsdb.SeriesResult<Latest> x : r)
            b.append(x.ok() ? x.toString() : "status " + x.status()).append('\n');
        return b.toString();
    }

    static final long T0 = 1_704_067_200_000L;

    @TempDir
    Path tmp;

    @Test
    void embeddedAndTcpAnswerAlike() throws Exception {
        Path bin = Paths.get(System.getProperty("tsdbd", "../../build/tsdbd"));
        Assumptions.assumeTrue(Files.isExecutable(bin), bin + " is missing: run make first");
        Path dir = tmp.resolve("db");
        int n = 50_000;
        long[] ts = new long[n];
        float[] f = new float[n];
        double[] d = new double[n];
        long[] l = new long[n];
        boolean[] b = new boolean[n];
        BitSet nulls = new BitSet();
        for (int i = 0; i < n; i++) {
            ts[i] = T0 + i * 60_000L;
            f[i] = (float) Math.sin(i / 100.0) * 50;
            d[i] = Math.cos(i / 77.0) * 1e6;
            l[i] = (long) i * i - 1_000_000_000L;
            b[i] = i % 3 == 0;
            if (i % 97 == 5)
                nulls.set(i);
        }
        f[7] = Float.NaN;
        f[8] = Float.NEGATIVE_INFINITY;
        String[] names = {"f32", "f64", "i64", "bool", "state"};
        long[] ids = new long[names.length];
        try (EmbeddedDb db = EmbeddedDb.open(dir.toString(), new EmbeddedOptions().fsync(false))) {
            ids[0] = db.seriesCreate(names[0], ValueType.FLOAT32, null, true);
            db.insert(ids[0], ts, f);
            ids[1] = db.seriesCreate(names[1], ValueType.FLOAT64);
            db.insertSeriesValues(ids[1], ts, Column.ofDoubles(d).withNulls(nulls));
            ids[2] = db.seriesCreate(names[2], ValueType.INT64);
            db.insertSeriesValues(ids[2], ts, Column.ofLongs(l).withNulls(nulls));
            ids[3] = db.seriesCreate(names[3], ValueType.BOOL);
            db.insertSeriesValues(ids[3], ts, Column.ofBools(b).withNulls(nulls));
            ids[4] = db.seriesCreate(names[4], ValueType.STATE);
            int[] codes = {db.state(ids[4], "idle"), db.state(ids[4], "run"), db.state(ids[4], "stop")};
            int[] st = new int[n];
            for (int i = 0; i < n; i++)
                st[i] = codes[i % 3];
            db.insertSeriesValues(ids[4], ts, Column.ofStates(st).withNulls(nulls));
            db.insert(ids[0], new long[] {T0}, new float[] {123}); /* a correction, in the memtable */
            /* tombstones both doors must apply: a delete and a replace in every type, a retention limit */
            for (int k = 0; k < 4; k++) {
                db.deleteRange(ids[k], T0 + 1000 * 60_000L, T0 + 1500 * 60_000L);
                long[] rts = {T0 + 2000 * 60_000L + 1, T0 + 2000 * 60_000L + 30_000};
                Column rc = switch (k) {
                case 0 -> Column.ofFloats(new float[] {1.5f, -2});
                case 1 -> Column.ofDoubles(new double[] {1e9, -7}).withNulls(BitSet.valueOf(new long[] {2}));
                case 2 -> Column.ofLongs(new long[] {Long.MAX_VALUE - 1, 3});
                default -> Column.ofBools(new boolean[] {true, true});
                };
                db.replaceRange(ids[k], T0 + 2000 * 60_000L, T0 + 2600 * 60_000L, rts, rc);
            }
            db.setRetention(ids[1], 1000L * 86400 * 365 * 200); /* long enough to keep every row */
        }
        /* tsdbd picks a free port itself (--port 0) and writes "PORT PID" to the port file once it serves: a port
         * picked here and released could be taken by another tree's tsdbd, whose answers this test would then check */
        Path log = tmp.resolve("tsdbd.log");
        Path portFile = tmp.resolve("tsdbd.port");
        Process server = new ProcessBuilder(bin.toString(), "--dir", dir.toString(), "--port", "0", "--port-file",
                portFile.toString(), "--no-fsync", "--workers", "2", "--no-auth",
                "--exit-with-parent=" + ProcessHandle.current().pid())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile()).start();
        try {
            int port = -1;
            for (int i = 0; i < 1500 && server.isAlive() && port < 0; i++) {
                if (Files.exists(portFile)) {
                    String[] pf = Files.readString(portFile, StandardCharsets.UTF_8).trim().split("\\s+");
                    assertEquals(server.pid(), Long.parseLong(pf[1]), "the port file names another process");
                    port = Integer.parseInt(pf[0]);
                } else {
                    Thread.sleep(20);
                }
            }
            assertTrue(server.isAlive() && port > 0, () -> "tsdbd did not serve: " + read(log));
            try (EmbeddedDb db = EmbeddedDb.open(dir.toString(), new EmbeddedOptions().readOnly(true));
                 TsdbClient tcp = TsdbClient.connect("127.0.0.1", port)) {
                /* the newest row of every series, both doors: unbounded, with nulls, bounded (the deleted and the
                 * replaced ranges, the nulls at i % 97 == 5), by id and by name, and an id nobody has */
                long[] lids = {ids[0], ids[1], ids[2], ids[3], ids[4], (1L << 32) | 999_999};
                String[] lnames = {names[0], names[1], names[2], names[3], names[4], "no.such.series"};
                for (LatestOptions lo : new LatestOptions[] {LatestOptions.defaults(),
                    LatestOptions.defaults().withNulls(true), LatestOptions.defaults().end(T0 + 1200 * 60_000L),
                    LatestOptions.defaults().end(T0 + 2000 * 60_000L + 1).withNulls(true),
                    LatestOptions.defaults().end(T0 + 5 * 60_000L).withNulls(true),
                    LatestOptions.defaults().ends(new long[] {T0 + 7 * 60_000L, T0, T0 + 1, T0 + 1_000_000L,
                        Long.MAX_VALUE, T0})}) {
                    assertEquals(answers(tcp.latest(lids, lo)), answers(db.latest(lids, lo)), "latest " + lo);
                    assertEquals(answers(tcp.latestByName(lnames, lo)), answers(db.latestByName(lnames, lo)),
                            "latest by name " + lo);
                }
                assertEquals(Latest.Kind.VALUE, db.latest(lids[1]).get(0).get().kind());
                assertEquals(ai.intellistream.tsdb.Status.ERR_NOTFOUND, db.latest(lids).get(5).status());
                for (int k = 0; k < names.length; k++) {
                    long id = ids[k];
                    assertEquals(tcp.series(names[k], false), id);
                    assertEquals(tcp.seriesName(id), db.seriesName(id));
                    assertEquals(tcp.seriesType(id), db.seriesType(id));
                    for (Order o : Order.values()) {
                        for (long limit : new long[] {0, 1, 777}) {
                            ValuePoints a = db.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE, o, limit);
                            ValuePoints c = tcp.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE, o, limit);
                            assertArrayEquals(c.timestamps(), a.timestamps(), names[k]);
                            assertEquals(c.values().nulls(), a.values().nulls(), names[k]);
                            for (int i = 0; i < a.size(); i++)
                                if (!a.values().isNull(i))
                                    assertEquals(Double.doubleToRawLongBits(c.values().getDouble(i)),
                                            Double.doubleToRawLongBits(a.values().getDouble(i)), names[k] + " " + i);
                            alike("agg " + names[k], tcp.queryAgg(id, T0, T0 + n * 60_000L, 3_600_000L, o, limit),
                                    db.queryAgg(id, T0, T0 + n * 60_000L, 3_600_000L, o, limit));
                            for (Group g : new Group[] {null, Group.of(Unit.DAY), Group.of(Unit.WEEK).in("Europe/Oslo"),
                                Group.of(Unit.HOUR, 5).in("America/St_Johns"), Group.of(Unit.MONTH).in("Asia/Kolkata"),
                                /* zone ids of java.time that the engine's calendar does not know: the embedded
                                 * calls must compute the bounds in Java, as TsdbClient does */
                                Group.of(Unit.DAY).in("UTC+2"), Group.of(Unit.HOUR, 7).in("GMT-05:30")}) {
                                alike(names[k] + " group " + g,
                                        tcp.queryGroup(id, Long.MIN_VALUE, Long.MAX_VALUE, g, o, limit),
                                        db.queryGroup(id, Long.MIN_VALUE, Long.MAX_VALUE, g, o, limit));
                                long gl = limit;
                                for (long[] r : new long[][] {{Long.MIN_VALUE, Long.MAX_VALUE},
                                    {T0 + 12_345_678L, T0 + 2_000_000_000L}}) {
                                    same(names[k] + " spread " + g, () -> tcp.querySpreadGroup(id, r[0], r[1], g, o,
                                            gl), () -> db.querySpreadGroup(id, r[0], r[1], g, o, gl));
                                    TwaOptions to = TwaOptions.linear().order(o).limit(gl);
                                    same(names[k] + " twa " + g, () -> tcp.queryTwaGroup(id, r[0], r[1], g, to),
                                            () -> db.queryTwaGroup(id, r[0], r[1], g, to));
                                }
                            }
                            long[] bounds = {T0 - 1, T0 + 1_000_000, T0 + 9_999_999};
                            alike(names[k] + " bounds", tcp.queryBounds(id, T0, T0 + 20_000_000L, bounds, o, limit),
                                    db.queryBounds(id, T0, T0 + 20_000_000L, bounds, o, limit));
                            long ol = limit;
                            long lo = T0 + 999 * 60_000L, hi = T0 + 30_000 * 60_000L;
                            same(names[k] + " spread", () -> tcp.querySpread(id, lo, hi, 3_600_000L, o, ol),
                                    () -> db.querySpread(id, lo, hi, 3_600_000L, o, ol));
                            same(names[k] + " spread 0", () -> tcp.querySpread(id, Long.MIN_VALUE, Long.MAX_VALUE, 0,
                                    o, ol), () -> db.querySpread(id, Long.MIN_VALUE, Long.MAX_VALUE, 0, o, ol));
                            same(names[k] + " spread bounds", () -> tcp.querySpreadBounds(id, T0, hi, bounds, o, ol),
                                    () -> db.querySpreadBounds(id, T0, hi, bounds, o, ol));
                            for (TwaOptions t : new TwaOptions[] {TwaOptions.step(), TwaOptions.linear(),
                                TwaOptions.step().maxGap(90_000), TwaOptions.linear().maxGap(30 * 60_000L)}) {
                                TwaOptions to = t.order(o).limit(ol);
                                same(names[k] + " twa " + to, () -> tcp.queryTwa(id, lo + 7, hi, 3_600_000L, to),
                                        () -> db.queryTwa(id, lo + 7, hi, 3_600_000L, to));
                                same(names[k] + " twa 0 " + to, () -> tcp.queryTwa(id, Long.MIN_VALUE,
                                        Long.MAX_VALUE, 0, to), () -> db.queryTwa(id, Long.MIN_VALUE, Long.MAX_VALUE,
                                        0, to));
                                same(names[k] + " twa bounds " + to, () -> tcp.queryTwaBounds(id, T0, hi, bounds, to),
                                        () -> db.queryTwaBounds(id, T0, hi, bounds, to));
                            }
                            for (long th : new long[] {0, 2, 3, 100, 49_000, 1_000_000, -1})
                                sameExact(names[k] + " lttb " + th, () -> points(tcp.queryLttb(id, Long.MIN_VALUE,
                                        Long.MAX_VALUE, th, o, ol)), () -> points(db.queryLttb(id, Long.MIN_VALUE,
                                        Long.MAX_VALUE, th, o, ol)));
                        }
                    }
                }
                /* an unknown series: no points, after the threshold check; a truncated id (no volume field): INVALID */
                for (long th : new long[] {2, 10})
                    for (long u : new long[] {(1L << 32) | 987_654, 987_654})
                        sameExact("lttb of an unknown series " + u + " " + th, () -> points(tcp.queryLttb(u,
                                Long.MIN_VALUE, Long.MAX_VALUE, th)), () -> points(db.queryLttb(u, Long.MIN_VALUE,
                                Long.MAX_VALUE, th)));
                /* resampling: an unknown series has no times, but the type the method gives (float64 for a curve) */
                for (ResampleMethod m : ResampleMethod.values()) {
                    ResampleOptions ro = ResampleOptions.of(m);
                    for (long u : new long[] {ids[0], ids[1], ids[2], ids[3], (1L << 32) | 987_654, 987_654}) {
                        String w = m + " of " + u;
                        sameExact(w, () -> points(tcp.queryResample(u, T0, T0 + 600_000, 45_000, ro)),
                                () -> points(db.queryResample(u, T0, T0 + 600_000, 45_000, ro)));
                        sameExact(w + ", multi", () -> multi(tcp.queryResampleMulti(new long[] {u}, T0, T0 + 600_000,
                                45_000, ro, MultiOptions.defaults())), () -> multi(db.queryResampleMulti(new long[] {u},
                                T0, T0 + 600_000, 45_000, ro, MultiOptions.defaults())));
                    }
                }
                var p = db.queryPoints(ids[0], Long.MIN_VALUE, Long.MAX_VALUE);
                var q = tcp.queryPoints(ids[0], Long.MIN_VALUE, Long.MAX_VALUE);
                assertArrayEquals(q.timestamps(), p.timestamps());
                assertArrayEquals(q.values(), p.values());
                assertEquals(123f, p.value(0));
                assertEquals(tcp.retention(ids[1]), db.retention(ids[1]));
                assertEquals(0, db.retention(ids[0]));
                assertEquals(tcp.stateName(ids[4], 2), db.stateName(ids[4], 2));
                assertEquals(tcp.stateLookup(ids[4], "stop"), db.stateLookup(ids[4], "stop"));
            }
        } finally {
            server.destroy(); /* SIGTERM to this one process */
            if (!server.waitFor(60, TimeUnit.SECONDS))
                server.destroyForcibly().waitFor();
        }
    }

    /**
     * A database tiered by the CLI ({@code tsdb DIR tier add}) and settled by tsdbd opens in {@link EmbeddedDb}
     * without {@code TSDB_TEST_TIER} and answers settled keys identically to tsdbd (E55, D19).
     */
    @Test
    void tieredDatabaseOpensEmbeddedAndMatchesTcp() throws Exception {
        Path bin = Paths.get(System.getProperty("tsdbd", "../../build/tsdbd"));
        Assumptions.assumeTrue(Files.isExecutable(bin), bin + " is missing: run make first");
        Path cli = bin.resolveSibling("tsdb");
        Assumptions.assumeTrue(Files.isExecutable(cli), cli + " is missing: run make first");

        Path dir = tmp.resolve("tiered_db");
        runCli(cli, dir, "create", "f32", "--type", "float32");
        Process probe = new ProcessBuilder(cli.toString(), dir.toString(), "tier", "status")
                .redirectErrorStream(true).start();
        String probeOut = new String(probe.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int probeRc = probe.waitFor();
        if (probeRc != 0 && probeOut.contains("not built with the erasure codec"))
            Assumptions.abort("tsdb built without TSDB_EC");
        assertEquals(0, probeRc, "tsdb tier status: " + probeOut);

        for (int i = 0; i < 3; i++)
            runCli(cli, dir, "tier", "add", tmp.resolve("st" + i) + ":hdd", "--allow-shared-device");

        Path log = tmp.resolve("tsdbd-tier.log");
        Path portFile = tmp.resolve("tsdbd-tier.port");
        ProcessBuilder pb = new ProcessBuilder(bin.toString(), "--dir", dir.toString(), "--port", "0", "--port-file",
                portFile.toString(), "--no-fsync", "--workers", "2", "--no-auth",
                "--exit-with-parent=" + ProcessHandle.current().pid())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        pb.environment().put("TSDB_TEST_TIER", "grace_s=0,keep_s=1,coarse_s=1,eager=1");
        pb.environment().put("TSDB_TEST_TIER_I_KNOW", "1");
        Process server = pb.start();

        int n = 20_000;
        long[] ts = new long[n];
        float[] f = new float[n];
        double[] d = new double[n];
        long[] l = new long[n];
        boolean[] b = new boolean[n];
        BitSet nulls = new BitSet();
        for (int i = 0; i < n; i++) {
            ts[i] = T0 + i * 60_000L;
            f[i] = (float) Math.sin(i / 100.0) * 50;
            d[i] = Math.cos(i / 77.0) * 1e6;
            l[i] = (long) i * i - 1_000_000_000L;
            b[i] = i % 3 == 0;
            if (i % 97 == 5)
                nulls.set(i);
        }
        String[] names = {"f32", "f64", "i64", "bool", "state"};
        long[] ids = new long[names.length];
        long lo = T0 + 999 * 60_000L, hi = T0 + 15_000 * 60_000L;
        long[] bounds = {T0 - 1, T0 + 1_000_000, T0 + 9_999_999};
        Group oslo = Group.of(Unit.DAY).in("Europe/Oslo");

        List<Object> tcpAnswers = new ArrayList<>();
        try {
            int port = -1;
            for (int i = 0; i < 1500 && server.isAlive() && port < 0; i++) {
                if (Files.exists(portFile)) {
                    String[] pf = Files.readString(portFile, StandardCharsets.UTF_8).trim().split("\\s+");
                    assertEquals(server.pid(), Long.parseLong(pf[1]), "the port file names another process");
                    port = Integer.parseInt(pf[0]);
                } else {
                    Thread.sleep(20);
                }
            }
            assertTrue(server.isAlive() && port > 0, () -> "tsdbd did not serve: " + read(log));

            try (TsdbClient tcp = TsdbClient.connect("127.0.0.1", port)) {
                ids[0] = tcp.series(names[0]);
                tcp.insert(ids[0], ts, f);
                ids[1] = tcp.seriesCreate(names[1], ValueType.FLOAT64);
                tcp.insertSeriesValues(ids[1], ts, Column.ofDoubles(d).withNulls(nulls));
                ids[2] = tcp.seriesCreate(names[2], ValueType.INT64);
                tcp.insertSeriesValues(ids[2], ts, Column.ofLongs(l).withNulls(nulls));
                ids[3] = tcp.seriesCreate(names[3], ValueType.BOOL);
                tcp.insertSeriesValues(ids[3], ts, Column.ofBools(b).withNulls(nulls));
                ids[4] = tcp.seriesCreate(names[4], ValueType.STATE);
                int[] codes = {tcp.state(ids[4], "idle"), tcp.state(ids[4], "run"), tcp.state(ids[4], "stop")};
                int[] st = new int[n];
                for (int i = 0; i < n; i++)
                    st[i] = codes[i % 3];
                tcp.insertSeriesValues(ids[4], ts, Column.ofStates(st).withNulls(nulls));
                tcp.flush();
                tcp.optimize();

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                boolean settled = false;
                while (System.nanoTime() < deadline) {
                    boolean hasEc = false, hasLivePart = false;
                    try (var stream = Files.list(dir)) {
                        for (Path p : stream.toList()) {
                            String fn = p.getFileName().toString();
                            if (fn.endsWith(".ec") && !fn.startsWith("tmp_") && !fn.startsWith("retired_"))
                                hasEc = true;
                            if (fn.endsWith(".part") && !fn.startsWith("tmp_") && !fn.startsWith("settled_")
                                    && !fn.startsWith("retired_"))
                                hasLivePart = true;
                        }
                    }
                    if (hasEc && !hasLivePart) {
                        settled = true;
                        break;
                    }
                    Thread.sleep(100);
                }
                assertTrue(settled, () -> "partitions did not settle within 60 s: " + read(log));

                tcpAnswers.add(answers(tcp.latest(ids, LatestOptions.defaults())));
                tcpAnswers.add(answers(tcp.latest(ids, LatestOptions.defaults().withNulls(true))));
                for (long id : ids) {
                    tcpAnswers.add(points(tcp.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE, Order.ASC, 0)));
                    tcpAnswers.add(points(tcp.queryValues(id, lo, hi, Order.DESC, 500)));
                    tcpAnswers.add(tcp.queryAgg(id, T0, T0 + n * 60_000L, 3_600_000L, Order.ASC, 0));
                    tcpAnswers.add(tcp.queryGroup(id, Long.MIN_VALUE, Long.MAX_VALUE, oslo, Order.ASC, 0));
                    tcpAnswers.add(tcp.queryBounds(id, T0, hi, bounds, Order.ASC, 0));
                    tcpAnswers.add(capture(() -> tcp.querySpread(id, lo, hi, 3_600_000L, Order.ASC, 0)));
                    tcpAnswers.add(capture(() -> tcp.queryTwa(id, lo, hi, 3_600_000L, TwaOptions.linear())));
                    tcpAnswers.add(capture(() -> points(tcp.queryLttb(id, Long.MIN_VALUE, Long.MAX_VALUE, 100,
                            Order.ASC, 0))));
                }
            }
        } finally {
            server.destroy(); /* SIGTERM to this one process */
            if (!server.waitFor(60, TimeUnit.SECONDS))
                server.destroyForcibly().waitFor();
        }
        assertEquals(0, server.exitValue(), () -> "tsdbd exited with " + server.exitValue() + ": " + read(log));

        try (EmbeddedDb db = EmbeddedDb.open(dir.toString(), new EmbeddedOptions().fsync(false))) {
            List<PartInfo> parts = db.parts();
            assertTrue(parts.stream().anyMatch(p -> p.name().endsWith(".ec")), "expected settled .ec parts: " + parts);

            List<Object> embAnswers = new ArrayList<>();
            embAnswers.add(answers(db.latest(ids, LatestOptions.defaults())));
            embAnswers.add(answers(db.latest(ids, LatestOptions.defaults().withNulls(true))));
            for (int k = 0; k < names.length; k++) {
                long id = ids[k];
                assertEquals(id, db.series(names[k], false));
                embAnswers.add(points(db.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE, Order.ASC, 0)));
                embAnswers.add(points(db.queryValues(id, lo, hi, Order.DESC, 500)));
                embAnswers.add(db.queryAgg(id, T0, T0 + n * 60_000L, 3_600_000L, Order.ASC, 0));
                embAnswers.add(db.queryGroup(id, Long.MIN_VALUE, Long.MAX_VALUE, oslo, Order.ASC, 0));
                embAnswers.add(db.queryBounds(id, T0, hi, bounds, Order.ASC, 0));
                embAnswers.add(capture(() -> db.querySpread(id, lo, hi, 3_600_000L, Order.ASC, 0)));
                embAnswers.add(capture(() -> db.queryTwa(id, lo, hi, 3_600_000L, TwaOptions.linear())));
                embAnswers.add(capture(() -> points(db.queryLttb(id, Long.MIN_VALUE, Long.MAX_VALUE, 100,
                        Order.ASC, 0))));
            }
            assertEquals(tcpAnswers.size(), embAnswers.size());
            for (int i = 0; i < tcpAnswers.size(); i++)
                alike("tiered[" + i + "]", tcpAnswers.get(i), embAnswers.get(i));
        }
    }

    private static void runCli(Path cli, Path dir, String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(cli.toString());
        cmd.add(dir.toString());
        for (String a : args)
            cmd.add(a);
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, p.waitFor(), () -> "tsdb " + String.join(" ", args) + ": " + out);
    }

    private static <T> Object capture(Query<T> q) {
        try {
            return q.run();
        } catch (TsdbException e) {
            return "status " + e.status();
        }
    }

    interface Query<T> {
        T run() throws TsdbException;
    }

    /** Both answer alike (see {@link #alike}), or both fail with the same status. */
    private static <T> void same(String what, Query<T> tcp, Query<T> embedded) {
        Object[] r = run(tcp, embedded);
        alike(what, r[0], r[1]);
    }

    /** Both answer equal, or both fail with the same status: for answers that are picks, not sums (LTTB). */
    private static <T> void sameExact(String what, Query<T> tcp, Query<T> embedded) {
        Object[] r = run(tcp, embedded);
        assertEquals(r[0], r[1], what);
    }

    private static <T> Object[] run(Query<T> tcp, Query<T> embedded) {
        Object a, b;
        try {
            a = tcp.run();
        } catch (TsdbException e) {
            a = "status " + e.status();
        }
        try {
            b = embedded.run();
        } catch (TsdbException e) {
            b = "status " + e.status();
        }
        return new Object[] {a, b};
    }

    /*
     * tsdbd runs background merges while this test queries (and the embedded reader sees whatever layout the merge
     * has reached), so the two doors can read the same rows grouped into granules differently. tsdb's rule: answers
     * are bit-identical on one layout; across layouts the float sums, the spread (variance and deviation, combined
     * granule by granule with Chan's formula) and the TWA areas agree to a relative 1e-12, not in the last bits.
     * Hence alike(): double and float fields match bit for bit or within 1e-12 relative (NaN equals NaN), except
     * min and max, which are picks and stay exact; longs, timestamps, counts, strings and everything else must be
     * equal. A mismatch names the path to the field and both values.
     */
    private static void alike(String what, Object a, Object b) {
        String diff = diff(what, a, b);
        if (diff != null)
            fail(diff);
    }

    private static boolean close(double a, double b) {
        if (Double.doubleToRawLongBits(a) == Double.doubleToRawLongBits(b) || (Double.isNaN(a) && Double.isNaN(b)))
            return true;
        if (Double.isNaN(a) || Double.isNaN(b) || Double.isInfinite(a) || Double.isInfinite(b))
            return false;
        return Math.abs(a - b) <= 1e-12 * Math.max(Math.abs(a), Math.abs(b));
    }

    private static String diff(String path, Object a, Object b) {
        return diff(path, a, b, false);
    }

    private static String diff(String path, Object a, Object b, boolean exact) {
        if (a == null || b == null)
            return a == b ? null : path + ": " + a + " != " + b;
        if (a instanceof Double x && b instanceof Double y)
            return (exact ? x.equals(y) : close(x, y)) ? null : path + ": " + a + " != " + b;
        if (a instanceof Float x && b instanceof Float y)
            return (exact ? x.equals(y) : close(x, y)) ? null : path + ": " + a + " != " + b;
        if (a instanceof Record ra && b instanceof Record rb) {
            if (ra.getClass() != rb.getClass())
                return path + ": " + ra.getClass() + " != " + rb.getClass();
            for (var c : ra.getClass().getRecordComponents()) {
                try {
                    var m = c.getAccessor();
                    m.setAccessible(true);
                    String d = diff(path + "." + c.getName(), m.invoke(ra), m.invoke(rb),
                            exact || c.getName().equals("min") || c.getName().equals("max"));
                    if (d != null)
                        return d;
                } catch (ReflectiveOperationException e) {
                    throw new AssertionError(path + "." + c.getName(), e);
                }
            }
            return null;
        }
        if (a.getClass().isArray() && b.getClass().isArray()) {
            int n = Array.getLength(a);
            if (n != Array.getLength(b) || a.getClass() != b.getClass())
                return path + ": length " + n + " (" + a.getClass().getSimpleName() + ") != " + Array.getLength(b)
                        + " (" + b.getClass().getSimpleName() + ")";
            for (int i = 0; i < n; i++) {
                String d = diff(path + "[" + i + "]", Array.get(a, i), Array.get(b, i), exact);
                if (d != null)
                    return d;
            }
            return null;
        }
        if (a instanceof List<?> la && b instanceof List<?> lb) {
            if (la.size() != lb.size())
                return path + ": size " + la.size() + " != " + lb.size();
            for (int i = 0; i < la.size(); i++) {
                String d = diff(path + "[" + i + "]", la.get(i), lb.get(i), exact);
                if (d != null)
                    return d;
            }
            return null;
        }
        return a.equals(b) ? null : path + ": " + a + " != " + b;
    }

    /** A comparable form of points: timestamps, then each value's bits or null. */
    private static List<Object> points(ValuePoints p) {
        List<Object> l = new ArrayList<>();
        l.add(p.values().type());
        for (int i = 0; i < p.size(); i++) {
            l.add(p.timestamps()[i]);
            l.add(p.values().isNull(i) ? null : Double.doubleToRawLongBits(p.values().getDouble(i)));
        }
        return l;
    }

    private static Object multi(List<ai.intellistream.tsdb.SeriesResult<ValuePoints>> r) throws TsdbException {
        return r.get(0).ok() ? points(r.get(0).get()) : "status " + r.get(0).status();
    }

    private static String read(Path p) {
        try {
            return Files.readString(p, StandardCharsets.UTF_8);
        } catch (IOException e) {
            return e.toString();
        }
    }
}
