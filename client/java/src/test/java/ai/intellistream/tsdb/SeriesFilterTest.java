// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Unit, vector, property, spool, and end-to-end tests for {@link SeriesFilter}. */
class SeriesFilterTest {
    private static Path vectorsPath() {
        return Path.of("../../tests/data/lossy_filter_vectors.json").toAbsolutePath().normalize();
    }

    @Test
    void matchesAllCanonicalVectorsBitForBit() throws Exception {
        String json = Files.readString(vectorsPath(), StandardCharsets.UTF_8);
        @SuppressWarnings("unchecked")
        Map<String, Object> root = (Map<String, Object>) new MiniJson(json).parse();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> vectors = (List<Map<String, Object>>) root.get("vectors");
        assertEquals(10, vectors.size(), "expected 10 canonical vectors");

        for (Map<String, Object> vec : vectors) {
            String name = (String) vec.get("name");
            String mode = (String) vec.get("mode");
            double band = ((Number) vec.get("band")).doubleValue();
            long maxGapMs = ((Number) vec.get("max_gap_ms")).longValue();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> input = (List<Map<String, Object>>) vec.get("input");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> expected = (List<Map<String, Object>>) vec.get("expected");

            SeriesFilter sf = "deadband".equals(mode)
                    ? SeriesFilter.deadband(band, maxGapMs)
                    : SeriesFilter.swingDoor(band, maxGapMs);

            // 1. Streaming push + flush
            List<long[]> gotTs = new ArrayList<>();
            List<Double> gotVal = new ArrayList<>();
            List<Boolean> gotNull = new ArrayList<>();
            SeriesFilter.PointConsumer sink = (t, v, isNull) -> {
                gotTs.add(new long[] {t});
                gotVal.add(isNull ? null : v);
                gotNull.add(isNull);
            };
            for (Map<String, Object> pt : input) {
                long ts = ((Number) pt.get("ts")).longValue();
                Object rawVal = pt.get("val");
                if (rawVal == null)
                    sf.pushNull(ts, sink);
                else
                    sf.push(ts, ((Number) rawVal).doubleValue(), sink);
            }
            sf.flush(sink);

            assertEquals(input.size(), sf.inputCount(), name + " inputCount");
            assertEquals(expected.size(), sf.keptCount(), name + " keptCount");
            assertEquals(input.size() - expected.size(), sf.droppedCount(), name + " droppedCount");
            assertFalse(sf.hasPending(), name + " hasPending after flush");
            assertPointsEqual(name + " streaming", expected, gotTs, gotVal, gotNull);

            // 2. Batch filterDoubles
            long[] tsArr = new long[input.size()];
            double[] valArr = new double[input.size()];
            BitSet nulls = new BitSet();
            for (int i = 0; i < input.size(); i++) {
                tsArr[i] = ((Number) input.get(i).get("ts")).longValue();
                Object rv = input.get(i).get("val");
                if (rv == null)
                    nulls.set(i);
                else
                    valArr[i] = ((Number) rv).doubleValue();
            }
            sf.reset();
            assertEquals(0, sf.inputCount());
            assertEquals(0, sf.keptCount());
            assertEquals(0, sf.droppedCount());
            SeriesFilter.FilteredDoubles fd = sf.filterDoubles(tsArr, valArr, nulls.isEmpty() ? null : nulls, true);
            assertEquals(expected.size(), fd.size(), name + " batch size");
            for (int i = 0; i < expected.size(); i++) {
                long expTs = ((Number) expected.get(i).get("ts")).longValue();
                Object expV = expected.get(i).get("val");
                assertEquals(expTs, fd.timestamps()[i], name + " batch ts[" + i + "]");
                if (expV == null) {
                    assertTrue(fd.nulls() != null && fd.nulls().get(i), name + " batch null[" + i + "]");
                } else {
                    assertFalse(fd.nulls() != null && fd.nulls().get(i), name + " batch non-null[" + i + "]");
                    double ev = ((Number) expV).doubleValue();
                    assertEquals(Double.doubleToRawLongBits(ev), Double.doubleToRawLongBits(fd.values()[i]),
                            name + " batch val bits[" + i + "]");
                }
            }
        }
    }

    @Test
    void validationAndFloat32Preservation() {
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.deadband(-0.1, 0));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.deadband(-0.0, 0));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.deadband(Double.NaN, 0));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.deadband(Double.POSITIVE_INFINITY, 0));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.deadband(0.5, -1));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.swingDoor(-0.0, 0));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.of(LossyConfig.step10(1)));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.of(LossyConfig.lossless()));
        assertThrows(IllegalArgumentException.class, () -> SeriesFilter.of(new LossyConfig(LossyMode.DEADBAND, 1, 0.5, LossyConfig.TS_ALL, 0)));

        SeriesFilter sf = SeriesFilter.storeOnChange(0);
        long[] ts = {1000, 2000, 3000, 4000};
        float[] vals = {10.0f, 10.0f, -0.0f, 0.0f};
        SeriesFilter.FilteredFloats ff = sf.filterFloats(ts, vals, true);
        assertArrayEquals(new long[] {1000, 3000}, ff.timestamps());
        assertEquals(Float.floatToRawIntBits(10.0f), Float.floatToRawIntBits(ff.values()[0]));
        assertEquals(Float.floatToRawIntBits(-0.0f), Float.floatToRawIntBits(ff.values()[1]));
    }

    @Test
    void propertyReconstructionAndTwaBounds() {
        int n = 400;
        long[] ts = new long[n];
        double[] vals = new double[n];
        for (int i = 0; i < n; i++) {
            ts[i] = i * 1000L;
            vals[i] = 50.0 + 15.0 * Math.sin(i * 0.09) + 3.0 * Math.cos(i * 0.23);
        }
        double band = 0.5;
        // Deadband: step-hold reconstruction within ±band, step TWA error <= band
        SeriesFilter db = SeriesFilter.deadband(band, 0);
        SeriesFilter.FilteredDoubles dbf = db.filterDoubles(ts, vals, true);
        assertTrue(dbf.size() < n, "deadband should drop points");
        int k = 0;
        for (int i = 0; i < n; i++) {
            while (k + 1 < dbf.size() && dbf.timestamps()[k + 1] <= ts[i])
                k++;
            double err = Math.abs(vals[i] - dbf.values()[k]);
            assertTrue(err <= band + 1e-12, "deadband step err " + err + " > " + band);
        }
        double rawStepTwa = stepTwa(ts, vals);
        double dbStepTwa = stepTwa(dbf.timestamps(), dbf.values());
        assertTrue(Math.abs(rawStepTwa - dbStepTwa) <= band + 1e-9,
                "deadband step TWA diff " + Math.abs(rawStepTwa - dbStepTwa));

        // Swinging door: linear reconstruction within ±band, linear TWA error <= band
        SeriesFilter sd = SeriesFilter.swingDoor(band, 0);
        SeriesFilter.FilteredDoubles sdf = sd.filterDoubles(ts, vals, true);
        assertTrue(sdf.size() < n, "swingdoor should drop points");
        int j = 0;
        for (int i = 0; i < n; i++) {
            while (j + 1 < sdf.size() && sdf.timestamps()[j + 1] < ts[i])
                j++;
            double recon;
            if (sdf.timestamps()[j] == ts[i]) {
                recon = sdf.values()[j];
            } else {
                long t0 = sdf.timestamps()[j], t1 = sdf.timestamps()[j + 1];
                double frac = (double) (ts[i] - t0) / (double) (t1 - t0);
                recon = sdf.values()[j] + frac * (sdf.values()[j + 1] - sdf.values()[j]);
            }
            double err = Math.abs(vals[i] - recon);
            assertTrue(err <= band + 1e-9, "swingdoor linear err " + err + " > " + band);
        }
        double rawLinTwa = linearTwa(ts, vals);
        double sdLinTwa = linearTwa(sdf.timestamps(), sdf.values());
        assertTrue(Math.abs(rawLinTwa - sdLinTwa) <= band + 1e-9,
                "swingdoor linear TWA diff " + Math.abs(rawLinTwa - sdLinTwa));
    }

    @Test
    void endToEndWithTsdbdAndSpool(@TempDir Path dir) throws Exception {
        Path dbDir = dir.resolve("db");
        Files.createDirectories(dbDir);
        Path spoolDir = dir.resolve("spool");
        Files.createDirectories(spoolDir);

        try (TsdbServer srv = TsdbServer.start(dbDir);
                TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            // Lossless series has no warning
            long plain = c.seriesCreate("plain.f64", ValueType.FLOAT64, null);
            c.insertSeriesValues(plain, new long[] {1000, 2000}, Column.ofDoubles(1.0, 2.0));
            c.queryValues(plain, 0, 5000);
            assertNull(c.lastQueryStats().lossyWarning());

            // Deadband end-to-end
            LossyConfig dbCfg = LossyConfig.deadband(0.5, 0);
            long sdb = c.createSeriesFiltered("flt.db", ValueType.FLOAT64, null, TsdbClient.SERIES_UNIQUE_TS, dbCfg);
            assertEquals(LossyMode.DEADBAND, c.seriesLossy(sdb).mode());
            assertEquals(0.5, c.seriesLossy(sdb).band());

            SeriesFilter dbFlt = SeriesFilter.of(dbCfg);
            int keptDb = c.insertSeriesFiltered(sdb, dbFlt,
                    new long[] {1000, 2000, 3000, 4000, 5000},
                    Column.ofDoubles(10.0, 10.2, 10.5, 10.51, 10.6),
                    true);
            assertEquals(2, keptDb);
            ValuePoints gotDb = c.queryValues(sdb, 0, 10_000);
            assertArrayEquals(new long[] {1000, 4000}, gotDb.timestamps());
            assertArrayEquals(new double[] {10.0, 10.51}, gotDb.values().doubles());
            QueryStats qsDb = c.lastQueryStats();
            assertTrue(qsDb.isLossy());
            assertTrue((qsDb.lossyFlags() & LossyConfig.F_DEADBAND) != 0);
            assertEquals(0.5, qsDb.maxAbsError());
            String warnDb = qsDb.lossyWarning();
            assertNotNull(warnDb);
            assertTrue(warnDb.contains("deadband") && warnDb.contains("TWA"), warnDb);

            // Swinging door streaming + empty flush
            LossyConfig sdCfg = LossyConfig.swingdoor(0.0, 0);
            long ssd = c.createSeriesFiltered("flt.sd", ValueType.FLOAT64, null, TsdbClient.SERIES_UNIQUE_TS, sdCfg);
            SeriesFilter sdFlt = SeriesFilter.of(sdCfg);
            int kept1 = c.insertSeriesFiltered(ssd, sdFlt,
                    new long[] {1000, 2000, 3000, 4000},
                    Column.ofDoubles(12.5, 15.0, 17.5, 20.0),
                    false);
            assertEquals(1, kept1);
            assertTrue(sdFlt.hasPending());
            int kept2 = c.insertSeriesFiltered(ssd, sdFlt, new long[0], Column.ofDoubles(), true);
            assertEquals(1, kept2);
            ValuePoints gotSd = c.queryValues(ssd, 0, 10_000);
            assertArrayEquals(new long[] {1000, 4000}, gotSd.timestamps());
            assertArrayEquals(new double[] {12.5, 20.0}, gotSd.values().doubles());
            QueryStats qsSd = c.lastQueryStats();
            assertTrue((qsSd.lossyFlags() & LossyConfig.F_SWINGDOOR) != 0);
            assertNotNull(qsSd.lossyWarning());
            assertTrue(qsSd.lossyWarning().contains("swinging door") && qsSd.lossyWarning().contains("TWA"));

            // declareFilter on existing series + A3 warning on post-last-row span
            long eff = c.declareFilter(plain, LossyConfig.deadband(1.0, 0));
            c.queryValues(plain, eff, eff + 5000);
            QueryStats qsA3 = c.lastQueryStats();
            assertTrue((qsA3.lossyFlags() & LossyConfig.F_DEADBAND) != 0,
                    "expected F_DEADBAND for [" + eff + ", " + (eff + 5000) + "), got flags=" + qsA3.lossyFlags());
            assertEquals(1.0, qsA3.maxAbsError());
            assertNotNull(qsA3.lossyWarning());

            // Spool setFilter (swinging door flushed on flush() and filter declared on server)
            try (TsdbSpool spool = TsdbSpool.open("127.0.0.1:" + srv.port, SpoolOptions.of(spoolDir))) {
                spool.setFilter("spool.sd", LossyConfig.swingdoor(0.0, 0));
                spool.write("spool.sd", new long[] {1000, 2000, 3000}, Column.ofDoubles(10.0, 20.0, 30.0));
                spool.flush();
            }
            long sidSpool = c.series("spool.sd", false);
            assertEquals(LossyMode.SWINGDOOR, c.seriesLossy(sidSpool).mode());
            ValuePoints spPts = c.queryValues(sidSpool, 0, 10_000);
            assertArrayEquals(new long[] {1000, 3000}, spPts.timestamps());
            assertArrayEquals(new double[] {10.0, 30.0}, spPts.values().doubles());

            // Spool setFilter AFTER series was already written & drained (cached id must still declare filter)
            Path spoolDir2 = dir.resolve("spool2");
            Files.createDirectories(spoolDir2);
            try (TsdbSpool spool = TsdbSpool.open("127.0.0.1:" + srv.port, SpoolOptions.of(spoolDir2))) {
                spool.write("spool.late", new long[] {1000}, Column.ofDoubles(5.0));
                spool.flush();
                spool.setFilter("spool.late", LossyConfig.deadband(0.5, 0));
                spool.write("spool.late", new long[] {2000, 3000, 4000}, Column.ofDoubles(5.1, 5.2, 6.0));
                spool.flush();
            }
            long sidLate = c.series("spool.late", false);
            assertEquals(LossyMode.DEADBAND, c.seriesLossy(sidLate).mode());
            assertEquals(0.5, c.seriesLossy(sidLate).band());
            assertArrayEquals(new long[] {1000, 2000, 4000}, c.queryValues(sidLate, 0, 10_000).timestamps());

            // Spool setFilter(null) while filtered frames are queued still declares the filter on drain
            Path spoolDir3 = dir.resolve("spool3");
            Files.createDirectories(spoolDir3);
            try (TsdbSpool spool = TsdbSpool.open("127.0.0.1:" + srv.port, SpoolOptions.of(spoolDir3))) {
                spool.setFilter("spool.clear", LossyConfig.deadband(0.25, 0));
                spool.write("spool.clear", new long[] {1000, 2000, 3000}, Column.ofDoubles(1.0, 1.1, 2.0));
                spool.setFilter("spool.clear", null);
                spool.flush();
            }
            long sidClear = c.series("spool.clear", false);
            assertEquals(LossyMode.DEADBAND, c.seriesLossy(sidClear).mode());
            assertArrayEquals(new long[] {1000, 3000}, c.queryValues(sidClear, 0, 10_000).timestamps());

            // insertSeriesFiltered rolls back filter state when the insert fails
            SeriesFilter retryFlt = SeriesFilter.swingDoor(0.0, 0);
            int k1 = c.insertSeriesFiltered(ssd, retryFlt,
                    new long[] {10_000, 11_000, 12_000}, Column.ofDoubles(1.0, 2.0, 3.0), false);
            assertEquals(1, k1);
            assertTrue(retryFlt.hasPending());
            assertThrows(TsdbException.class, () -> c.insertSeriesFiltered(999_999L, retryFlt,
                    new long[0], Column.ofDoubles(), true));
            assertTrue(retryFlt.hasPending(), "pending point must survive failed insertSeriesFiltered");
            assertEquals(3, retryFlt.inputCount());
            assertEquals(1, retryFlt.keptCount());
            int k2 = c.insertSeriesFiltered(ssd, retryFlt, new long[0], Column.ofDoubles(), true);
            assertEquals(1, k2);
            assertFalse(retryFlt.hasPending());

            // Spool BLOCK + close() while writer is blocked must not lose already-accepted pending point P0
            Path spoolDir4 = dir.resolve("spool4");
            Files.createDirectories(spoolDir4);
            // Pick a closed port by starting and stopping a dummy server
            int deadPort;
            try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
                deadPort = ss.getLocalPort();
            }
            SpoolOptions blkOpts = SpoolOptions.of(spoolDir4)
                    .maxBytes(90)
                    .memBytes(0)
                    .compression(0)
                    .fullPolicy(SpoolPolicy.BLOCK)
                    .filter("blk.sd", LossyConfig.swingdoor(0.0, 0));
            java.util.concurrent.atomic.AtomicReference<Throwable> writerErr =
                    new java.util.concurrent.atomic.AtomicReference<>();
            try (TsdbSpool spool = TsdbSpool.open("127.0.0.1:" + deadPort, blkOpts)) {
                // Fill disk with an anchor (1000, 1.0) so spool is near full; (2000, 2.0) stays pending in memory (P0).
                spool.write("blk.sd", new long[] {1000, 2000}, Column.ofDoubles(1.0, 2.0));
                // This write closes the door on P0 (emits P0 + holds P1) and blocks because maxBytes is full.
                Thread w = new Thread(() -> {
                    try {
                        spool.write("blk.sd", new long[] {3000, 4000}, Column.ofDoubles(100.0, 200.0));
                    } catch (Throwable t) {
                        writerErr.set(t);
                    }
                });
                w.start();
                long waitEnd = System.nanoTime() + 5_000_000_000L;
                while (w.getState() != Thread.State.WAITING && System.nanoTime() < waitEnd)
                    Thread.sleep(5);
                assertEquals(Thread.State.WAITING, w.getState(), "writer should be blocked waiting for spool space");
                // close() must flush accepted P0 (2000, 2.0) and wake w with ERR_STOPPED.
                spool.close();
                w.join(5000);
                assertTrue(writerErr.get() instanceof TsdbException,
                        "blocked writer should fail with TsdbException on close, got: " + writerErr.get());
                assertEquals(Status.ERR_STOPPED, ((TsdbException) writerErr.get()).status());
            }
            // Reopen with the real server and pre-registered filter via SpoolOptions (SHOULD-FIX #1).
            SpoolOptions recoverOpts = SpoolOptions.of(spoolDir4)
                    .maxBytes(1024 * 1024)
                    .filter("blk.sd", LossyConfig.swingdoor(0.0, 0));
            try (TsdbSpool spool = TsdbSpool.open("127.0.0.1:" + srv.port, recoverOpts)) {
                spool.flush();
            }
            long sidBlk = c.series("blk.sd", false);
            assertEquals(LossyMode.SWINGDOOR, c.seriesLossy(sidBlk).mode());
            ValuePoints blkPts = c.queryValues(sidBlk, 0, 10_000);
            assertArrayEquals(new long[] {1000, 2000}, blkPts.timestamps());
            assertArrayEquals(new double[] {1.0, 2.0}, blkPts.values().doubles());
        }
    }

    private static double stepTwa(long[] ts, double[] vals) {
        double area = 0.0;
        for (int i = 0; i + 1 < ts.length; i++)
            area += vals[i] * (ts[i + 1] - ts[i]);
        return area / (ts[ts.length - 1] - ts[0]);
    }

    private static double linearTwa(long[] ts, double[] vals) {
        double area = 0.0;
        for (int i = 0; i + 1 < ts.length; i++)
            area += 0.5 * (vals[i] + vals[i + 1]) * (ts[i + 1] - ts[i]);
        return area / (ts[ts.length - 1] - ts[0]);
    }

    private static void assertPointsEqual(String label, List<Map<String, Object>> expected,
            List<long[]> gotTs, List<Double> gotVal, List<Boolean> gotNull) {
        assertEquals(expected.size(), gotTs.size(), label + " count");
        for (int i = 0; i < expected.size(); i++) {
            long expTs = ((Number) expected.get(i).get("ts")).longValue();
            Object expV = expected.get(i).get("val");
            assertEquals(expTs, gotTs.get(i)[0], label + " ts[" + i + "]");
            if (expV == null) {
                assertTrue(gotNull.get(i), label + " expected null at " + i);
            } else {
                assertFalse(gotNull.get(i), label + " unexpected null at " + i);
                double ev = ((Number) expV).doubleValue();
                assertEquals(Double.doubleToRawLongBits(ev), Double.doubleToRawLongBits(gotVal.get(i)),
                        label + " val bits at " + i + " (exp=" + ev + ", got=" + gotVal.get(i) + ")");
            }
        }
    }

    /** Minimal self-contained JSON parser (objects, arrays, strings, numbers, null) for test vectors. */
    private static final class MiniJson {
        private final String s;
        private int i;

        MiniJson(String s) {
            this.s = s;
        }

        Object parse() {
            skipWs();
            Object v = value();
            skipWs();
            return v;
        }

        private void skipWs() {
            while (i < s.length() && Character.isWhitespace(s.charAt(i)))
                i++;
        }

        private Object value() {
            skipWs();
            char ch = s.charAt(i);
            if (ch == '{')
                return object();
            if (ch == '[')
                return array();
            if (ch == '"')
                return string();
            if (ch == 'n') {
                i += 4;
                return null;
            }
            return number();
        }

        private Map<String, Object> object() {
            Map<String, Object> m = new LinkedHashMap<>();
            i++; // '{'
            skipWs();
            if (s.charAt(i) == '}') {
                i++;
                return m;
            }
            while (true) {
                skipWs();
                String k = string();
                skipWs();
                i++; // ':'
                Object v = value();
                m.put(k, v);
                skipWs();
                char c = s.charAt(i++);
                if (c == '}')
                    return m;
            }
        }

        private List<Object> array() {
            List<Object> list = new ArrayList<>();
            i++; // '['
            skipWs();
            if (s.charAt(i) == ']') {
                i++;
                return list;
            }
            while (true) {
                list.add(value());
                skipWs();
                char c = s.charAt(i++);
                if (c == ']')
                    return list;
            }
        }

        private String string() {
            i++; // '"'
            int start = i;
            while (s.charAt(i) != '"')
                i++;
            String out = s.substring(start, i);
            i++; // '"'
            return out;
        }

        private Number number() {
            int start = i;
            boolean isFloat = false;
            if (s.charAt(i) == '-')
                i++;
            while (i < s.length()) {
                char c = s.charAt(i);
                if (c == '.' || c == 'e' || c == 'E') {
                    isFloat = true;
                    i++;
                } else if ((c >= '0' && c <= '9') || c == '+' || c == '-') {
                    if ((c == '+' || c == '-') && i > start && s.charAt(i - 1) != 'e' && s.charAt(i - 1) != 'E')
                        break;
                    i++;
                } else {
                    break;
                }
            }
            String tok = s.substring(start, i);
            return isFloat ? Double.parseDouble(tok) : Long.parseLong(tok);
        }
    }
}
