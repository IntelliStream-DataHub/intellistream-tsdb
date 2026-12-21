// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.tsdb.LossyConfig;
import ai.intellistream.tsdb.LossyMode;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.ValueType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** Unit tests for Pulsar sink deadband / store-on-change / swinging-door filtering. */
class FilterSinkTest {
    private static void eventually(BooleanSupplier ok, long ms, String what) throws InterruptedException {
        long end = System.nanoTime() + ms * 1_000_000;
        while (!ok.getAsBoolean()) {
            if (System.nanoTime() > end)
                throw new AssertionError("timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    private static TsdbSinkConfig baseConfig(String mode, double band, long maxGapMs) {
        TsdbSinkConfig c = new TsdbSinkConfig();
        c.filterMode = mode;
        c.filterBand = band;
        c.filterMaxGapMs = maxGapMs;
        c.lingerMs = 5;
        c.retryInitialMs = 5;
        c.retryMaxMs = 20;
        c.closeTimeoutMs = 5000;
        return c;
    }

    @Test
    void configValidation() {
        assertNull(TsdbSinkConfig.load(Map.of()).filterConfig());
        assertEquals(LossyMode.DEADBAND,
                TsdbSinkConfig.load(Map.of("filterMode", "store-on-change")).filterConfig().mode());
        assertEquals(0.0,
                TsdbSinkConfig.load(Map.of("filterMode", "store-on-change")).filterConfig().band());
        assertEquals(LossyMode.DEADBAND,
                TsdbSinkConfig.load(Map.of("filterMode", "deadband", "filterBand", 0.5, "filterMaxGapMs", 3000))
                        .filterConfig().mode());
        assertEquals(LossyMode.SWINGDOOR,
                TsdbSinkConfig.load(Map.of("filterMode", "swingdoor", "filterBand", 0.25))
                        .filterConfig().mode());

        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "bogus")));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "none", "filterBand", 0.5)));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "none", "filterMaxGapMs", 1000)));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "store-on-change", "filterBand", 0.1)));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "deadband", "filterBand", -0.5)));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "deadband", "filterBand", -0.0)));
        assertThrows(IllegalArgumentException.class,
                () -> TsdbSinkConfig.load(Map.of("filterMode", "swingdoor", "filterMaxGapMs", -1)));
    }

    @Test
    void defaultIsLosslessAndNoFilterDeclared() throws Exception {
        FakeTsdb db = new FakeTsdb();
        TsdbSink sink = new TsdbSink(db);
        sink.open(baseConfig("none", 0.0, 0), null, new CapturingDeadLetter());
        List<FakeRecord> rs = List.of(
                new FakeRecord(0, "{\"series\":\"t\",\"ts\":1000,\"value\":10.0}"),
                new FakeRecord(1, "{\"series\":\"t\",\"ts\":2000,\"value\":10.0}"),
                new FakeRecord(2, "{\"series\":\"t\",\"ts\":3000,\"value\":10.0}"));
        for (FakeRecord r : rs)
            sink.write(r);
        eventually(() -> rs.stream().allMatch(FakeRecord::settled), 5000, "acks");
        sink.close();
        assertEquals(3, db.rows().size());
        assertTrue(db.declaredFilters.isEmpty());
        assertEquals(0, sink.metrics().filteredDropped());
    }

    @Test
    void matchesAllCanonicalVectorsThroughSink() throws Exception {
        Path vecPath = Path.of("../../tests/data/lossy_filter_vectors.json").toAbsolutePath().normalize();
        JsonNode root = new ObjectMapper().readTree(vecPath.toFile());
        JsonNode vectors = root.get("vectors");
        assertEquals(10, vectors.size());

        for (JsonNode vec : vectors) {
            String name = vec.get("name").asText();
            String mode = vec.get("mode").asText();
            double band = vec.get("band").asDouble();
            long maxGapMs = vec.get("max_gap_ms").asLong();
            JsonNode input = vec.get("input");
            JsonNode expected = vec.get("expected");

            FakeTsdb db = new FakeTsdb();
            TsdbSinkConfig cfg = baseConfig(mode, band, maxGapMs);
            cfg.validate();
            TsdbSink sink = new TsdbSink(db);
            CapturingDeadLetter dlq = new CapturingDeadLetter();
            sink.open(cfg, null, dlq);

            List<FakeRecord> rs = new ArrayList<>();
            int seq = 0;
            for (JsonNode pt : input) {
                long ts = pt.get("ts").asLong();
                String valStr = pt.get("val").isNull() ? "null" : pt.get("val").asText();
                FakeRecord r = new FakeRecord(seq++,
                        "{\"series\":\"" + name + "\",\"ts\":" + ts + ",\"value\":" + valStr + "}");
                rs.add(r);
                sink.write(r);
            }
            if ("swingdoor".equals(mode)) {
                /* Wait briefly for all but the final pending swinging-door record, then close() flushes & settles it. */
                eventually(() -> rs.stream().filter(FakeRecord::settled).count() >= rs.size() - 1, 5000, name + " acks");
            } else {
                eventually(() -> rs.stream().allMatch(FakeRecord::settled), 5000, name + " acks");
            }
            sink.close();
            assertTrue(rs.stream().allMatch(FakeRecord::settled), name + " unsettled after close");

            assertTrue(dlq.records.isEmpty(), name + " dlq: " + dlq.reasons);
            LossyConfig decl = db.declaredFilters.get(name);
            assertEquals("deadband".equals(mode) ? LossyMode.DEADBAND : LossyMode.SWINGDOOR, decl.mode(), name);
            assertEquals(band, decl.band(), name);
            assertEquals(maxGapMs, decl.maxGapMs(), name);

            List<FakeTsdb.Row> got = db.rows();
            assertEquals(expected.size(), got.size(), name + " row count");
            assertEquals(input.size() - expected.size(), sink.metrics().filteredDropped(), name + " dropped metric");
            for (int i = 0; i < expected.size(); i++) {
                assertEquals(expected.get(i).get("ts").asLong(), got.get(i).ts, name + " ts[" + i + "]");
                if (expected.get(i).get("val").isNull()) {
                    assertTrue(Double.isNaN(got.get(i).value), name + " null[" + i + "]");
                } else {
                    double ev = expected.get(i).get("val").asDouble();
                    assertEquals(Double.doubleToRawLongBits(ev), Double.doubleToRawLongBits(got.get(i).value),
                            name + " val bits[" + i + "]");
                }
            }
        }
    }

    @Test
    void nonFloatSeriesUntouchedAndExistingFloatDeclaredAndRetrySafe() throws Exception {
        FakeTsdb db = new FakeTsdb();
        db.series.put("pre", new SeriesCache.Entry(1, ValueType.FLOAT64));
        db.names.put(1L, "pre");

        TsdbSinkConfig cfg = baseConfig("deadband", 0.5, 0);
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        sink.open(cfg, null, new CapturingDeadLetter());

        // Inject transient ERR_IO on first await to confirm the batch is NOT double-filtered on retry.
        db.awaitFailures.add(Status.ERR_IO);
        List<FakeRecord> rs = List.of(
                new FakeRecord(0, "{\"series\":\"pre\",\"ts\":1000,\"value\":10.0}"),
                new FakeRecord(1, "{\"series\":\"pre\",\"ts\":2000,\"value\":10.2}"),
                new FakeRecord(2, "{\"series\":\"pre\",\"ts\":3000,\"value\":11.0}"),
                new FakeRecord(3, "{\"series\":\"cnt\",\"ts\":1000,\"value\":5,\"type\":\"int64\"}"),
                new FakeRecord(4, "{\"series\":\"cnt\",\"ts\":2000,\"value\":5,\"type\":\"int64\"}"));
        for (FakeRecord r : rs)
            sink.write(r);
        eventually(() -> rs.stream().allMatch(FakeRecord::settled), 5000, "acks");
        sink.close();

        assertEquals(LossyMode.DEADBAND, db.declaredFilters.get("pre").mode());
        assertNull(db.declaredFilters.get("cnt"));
        long preRows = db.rows().stream().filter(r -> "pre".equals(r.series)).count();
        long cntRows = db.rows().stream().filter(r -> "cnt".equals(r.series)).count();
        assertEquals(2, preRows);
        assertEquals(2, cntRows);
        assertEquals(1, sink.metrics().filteredDropped());
    }

    @Test
    void swingDoorPendingRecordUnackedUntilFlushedAndUnackedOnCloseTimeout() throws Exception {
        // Normal close flushes pending point and only then acks the record holding it.
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        sink.open(cfg, null, new CapturingDeadLetter());
        FakeRecord r0 = new FakeRecord(0, "{\"series\":\"ramp\",\"ts\":1000,\"value\":10.0}");
        FakeRecord r1 = new FakeRecord(1, "{\"series\":\"ramp\",\"ts\":2000,\"value\":20.0}");
        FakeRecord r2 = new FakeRecord(2, "{\"series\":\"ramp\",\"ts\":3000,\"value\":30.0}");
        sink.write(r0);
        sink.write(r1);
        sink.write(r2);
        eventually(() -> r0.settled() && r1.settled(), 5000, "r0 and r1 settled");
        assertTrue(!r2.settled(), "pending swinging-door record must stay unacked before close()");
        sink.close();
        assertTrue(r2.settled() && r2.acks.get() == 1, "pending record must be acked once flushed on close()");
        assertEquals(2, db.rows().size());

        // Close timeout while tsdbd is down leaves the pending record unacknowledged for redelivery.
        FakeTsdb downDb = new FakeTsdb();
        TsdbSinkConfig timeoutCfg = baseConfig("swingdoor", 0.0, 0);
        timeoutCfg.closeTimeoutMs = 150;
        timeoutCfg.validate();
        TsdbSink sink2 = new TsdbSink(downDb);
        sink2.open(timeoutCfg, null, new CapturingDeadLetter());
        FakeRecord a = new FakeRecord(0, "{\"series\":\"r\",\"ts\":1000,\"value\":1.0}");
        FakeRecord b = new FakeRecord(1, "{\"series\":\"r\",\"ts\":2000,\"value\":2.0}");
        sink2.write(a);
        sink2.write(b);
        eventually(a::settled, 5000, "anchor acked");
        assertTrue(!b.settled());
        downDb.down = true;
        sink2.close();
        assertTrue(!b.settled(), "pending record must stay unacked when close() fails past deadline");
    }

    @Test
    void staleCacheTypeChangeWithFilterRefreshesCleanly() throws Exception {
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("deadband", 0.5, 0);
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord r0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":10.0}");
        sink.write(r0);
        eventually(r0::settled, 5000, "r0 acked");

        // Replace series "s" behind the cache with INT64 and force one permanent error to clear cache.
        synchronized (db) {
            db.series.put("s", new SeriesCache.Entry(2, ValueType.INT64));
            db.names.put(2L, "s");
            db.awaitFailures.add(Status.ERR_INVALID);
        }
        FakeRecord r1 = new FakeRecord(1, "{\"series\":\"s\",\"ts\":2000,\"value\":12.0}");
        sink.write(r1);
        eventually(r1::settled, 5000, "r1 settled without ClassCastException loop");
        sink.close();
        assertEquals(1, r1.acks.get());
        assertTrue(dlq.records.isEmpty(), "reconverted INT64 row should succeed: " + dlq.reasons);
    }

    @Test
    void poisonRecordDoesNotLoseOtherRecordsPendingPoint() throws Exception {
        // Trigger B: P closes Q's door, then tsdbd permanently refuses P -> Q's pending corner is STILL written!
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord r0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":0.0}");
        FakeRecord rQ = new FakeRecord(1, "{\"series\":\"s\",\"ts\":2000,\"value\":10.0}");
        sink.write(r0);
        sink.write(rQ);
        eventually(r0::settled, 5000, "r0 acked");
        assertTrue(!rQ.settled(), "Q should be held pending");

        // Next record closes Q's door (3000, 100.0 is NOT on the 0->10 line). Refuse the batch containing P twice
        // so P is poisoned (first failure hits writeEvicted only if refused there; here use Trigger B on live row:
        // mark a sibling series "bad" in the same multi-point record P as refused!).
        db.refused.add("bad");
        FakeRecord rP = new FakeRecord(2, "{\"points\":["
                + "{\"series\":\"s\",\"ts\":3000,\"value\":100.0},"
                + "{\"series\":\"bad\",\"ts\":3000,\"value\":1.0}"
                + "]}");
        sink.write(rP);
        eventually(rP::settled, 5000, "P dead-lettered");
        sink.close();

        assertEquals(1, rQ.acks.get(), "Q must be acked after its pending corner is flushed on close()");
        assertEquals(1, dlq.records.size(), "P must be dead-lettered");
        assertTrue(db.rows().stream().anyMatch(r -> "s".equals(r.series) && r.ts == 2000 && r.value == 10.0),
                "Q's pending corner (2000, 10.0) must not be lost when P is poisoned: " + db.rows());
    }

    @Test
    void evictedPendingPointDeadLetteredWhenRefused() throws Exception {
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.seriesCacheSize = 1;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord a0 = new FakeRecord(0, "{\"series\":\"a\",\"ts\":1000,\"value\":1.0}");
        FakeRecord a1 = new FakeRecord(1, "{\"series\":\"a\",\"ts\":2000,\"value\":2.0}");
        sink.write(a0);
        sink.write(a1);
        eventually(a0::settled, 5000, "a0 acked");
        assertTrue(!a1.settled());

        // Now mark "a" permanently refused and trigger LRU eviction by writing series "b".
        synchronized (db) {
            db.refused.add("a");
        }
        FakeRecord b0 = new FakeRecord(2, "{\"series\":\"b\",\"ts\":1000,\"value\":5.0}");
        sink.write(b0);
        eventually(() -> a1.settled() && b0.settled(), 5000, "a1 dead-lettered and b0 acked");
        sink.close();

        assertEquals(1, dlq.records.size(), "evicted refused pending point must be dead-lettered, not acked");
        assertEquals(1, b0.acks.get());
        assertTrue(db.rows().stream().anyMatch(r -> "b".equals(r.series) && r.ts == 1000));
    }

    @Test
    void heldBudgetPreventsDeadlockWithMultipleConnectionsAndSmallBytes() throws Exception {
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.connections = 2;
        cfg.maxInFlightRecords = 2;
        cfg.maxInFlightBytes = 512;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        List<FakeRecord> rs = new ArrayList<>();
        for (int s = 0; s < 8; s++) {
            rs.add(new FakeRecord(s * 2, "{\"series\":\"s" + s + "\",\"ts\":1000,\"value\":1.0}"));
            rs.add(new FakeRecord(s * 2 + 1, "{\"series\":\"s" + s + "\",\"ts\":2000,\"value\":2.0}"));
        }
        for (FakeRecord r : rs)
            sink.write(r);
        sink.close();
        assertTrue(rs.stream().allMatch(r -> r.acks.get() == 1), "all records must complete without deadlock");
        assertTrue(dlq.records.isEmpty(), String.valueOf(dlq.reasons));
        assertEquals(16, db.rows().size());
    }

    @Test
    void lruEvictionFlushesBeforeNewerBatchRows() throws Exception {
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.seriesCacheSize = 1;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord a0 = new FakeRecord(0, "{\"series\":\"a\",\"ts\":1000,\"value\":1.0}");
        FakeRecord a1 = new FakeRecord(1, "{\"series\":\"a\",\"ts\":2000,\"value\":2.0}");
        sink.write(a0);
        sink.write(a1);
        eventually(a0::settled, 5000, "a0 acked");
        assertTrue(!a1.settled());

        // Writing "b" evicts "a" from LRU and must flush (2000, 2.0) before "b" finishes.
        FakeRecord b0 = new FakeRecord(2, "{\"series\":\"b\",\"ts\":1000,\"value\":5.0}");
        sink.write(b0);
        eventually(() -> a1.settled() && b0.settled(), 5000, "a1 evicted+flushed and b0 acked");
        sink.close();

        assertEquals(1, a1.acks.get());
        assertTrue(dlq.records.isEmpty(), String.valueOf(dlq.reasons));
        assertTrue(db.rows().stream().anyMatch(r -> "a".equals(r.series) && r.ts == 2000 && r.value == 2.0));
        assertTrue(db.rows().stream().anyMatch(r -> "b".equals(r.series) && r.ts == 1000 && r.value == 5.0));
    }

    @Test
    void correctionWinsInSameRecordAndAcrossRetry() throws Exception {
        // Round-3 MUST-FIX #1a: single columnar record ts=[5,3,5,9], val=[1,0,2,100] -> stored ts=5 MUST be 2.
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord single = new FakeRecord(0, "{\"points\":["
                + "{\"series\":\"s\",\"ts\":5,\"value\":1.0},"
                + "{\"series\":\"s\",\"ts\":3,\"value\":0.0},"
                + "{\"series\":\"s\",\"ts\":5,\"value\":2.0},"
                + "{\"series\":\"s\",\"ts\":9,\"value\":100.0}"
                + "]}");
        sink.write(single);
        sink.close();
        assertTrue(dlq.records.isEmpty(), String.valueOf(dlq.reasons));
        assertEquals(2.0, db.last().get("s@5"), "correction (5, 2.0) must win over (5, 1.0)");

        // Round-3 MUST-FIX #1b: across records A, B, C with a transient ERR_IO retry -> stored ts=5 MUST be 2.
        FakeTsdb db2 = new FakeTsdb();
        db2.awaitFailures.add(Status.ERR_IO);
        TsdbSinkConfig cfg2 = baseConfig("swingdoor", 0.0, 0);
        cfg2.lingerMs = 50;
        cfg2.validate();
        TsdbSink sink2 = new TsdbSink(db2);
        CapturingDeadLetter dlq2 = new CapturingDeadLetter();
        sink2.open(cfg2, null, dlq2);
        FakeRecord rA = new FakeRecord(0, "{\"points\":["
                + "{\"series\":\"s\",\"ts\":5,\"value\":1.0},"
                + "{\"series\":\"s\",\"ts\":3,\"value\":0.0}"
                + "]}");
        FakeRecord rB = new FakeRecord(1, "{\"series\":\"s\",\"ts\":5,\"value\":2.0}");
        FakeRecord rC = new FakeRecord(2, "{\"series\":\"s\",\"ts\":9,\"value\":100.0}");
        sink2.write(rA);
        sink2.write(rB);
        sink2.write(rC);
        sink2.close();
        assertTrue(dlq2.records.isEmpty(), String.valueOf(dlq2.reasons));
        assertEquals(2.0, db2.last().get("s@5"), "correction (5, 2.0) must win after transient retry");
    }

    @Test
    void poisoningPartDoesNotLoseSuccessorPointsInDeadbandOrSwingDoor() throws Exception {
        // Round-3 MUST-FIX #2a: deadband r0={s@1000=0}, P={s@3000=100, bad@3000=1}, R={s@4000=100}.
        // When P is poisoned, R must NOT be dropped against P's discarded anchor 100.
        FakeTsdb db = new FakeTsdb();
        db.refused.add("bad");
        TsdbSinkConfig cfg = baseConfig("deadband", 0.5, 0);
        cfg.lingerMs = 50;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord r0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":0.0}");
        FakeRecord rP = new FakeRecord(1, "{\"points\":["
                + "{\"series\":\"s\",\"ts\":3000,\"value\":100.0},"
                + "{\"series\":\"bad\",\"ts\":3000,\"value\":1.0}"
                + "]}");
        FakeRecord rR = new FakeRecord(2, "{\"series\":\"s\",\"ts\":4000,\"value\":100.0}");
        sink.write(r0);
        sink.write(rP);
        sink.write(rR);
        sink.close();
        assertEquals(1, r0.acks.get());
        assertEquals(1, dlq.records.size());
        assertEquals(1, rR.acks.get());
        assertEquals(100.0, db.last().get("s@4000"), "R must be kept when P's anchor is rolled back");

        // Round-3 MUST-FIX #2b: swinging door p2 poisoned while later p3 holds the slot -> p3 MUST be written!
        FakeTsdb db2 = new FakeTsdb();
        db2.refused.add("bad");
        TsdbSinkConfig cfg2 = baseConfig("swingdoor", 0.0, 0);
        cfg2.lingerMs = 50;
        cfg2.validate();
        TsdbSink sink2 = new TsdbSink(db2);
        CapturingDeadLetter dlq2 = new CapturingDeadLetter();
        sink2.open(cfg2, null, dlq2);

        FakeRecord p0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":0.0}");
        FakeRecord p2 = new FakeRecord(1, "{\"points\":["
                + "{\"series\":\"s\",\"ts\":2000,\"value\":10.0},"
                + "{\"series\":\"bad\",\"ts\":2000,\"value\":1.0}"
                + "]}");
        FakeRecord p3 = new FakeRecord(2, "{\"series\":\"s\",\"ts\":3000,\"value\":50.0}");
        sink2.write(p0);
        sink2.write(p2);
        sink2.write(p3);
        sink2.close();
        assertEquals(1, dlq2.records.size());
        assertEquals(1, p3.acks.get());
        assertEquals(50.0, db2.last().get("s@3000"), "p3's pending point must survive p2 being poisoned");
    }

    @Test
    void oversizedRecordFlushesHeldPointAndProceedsWithoutDeadlock() throws Exception {
        // Round-3 MUST-FIX #3: maxInFlightBytes=512, hold s@2000, then write a ~1000-byte columnar record.
        FakeTsdb db = new FakeTsdb();
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.0, 0);
        cfg.maxInFlightBytes = 512;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        FakeRecord r0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":1.0}");
        FakeRecord r1 = new FakeRecord(1, "{\"series\":\"s\",\"ts\":2000,\"value\":2.0}");
        sink.write(r0);
        sink.write(r1);
        eventually(r0::settled, 5000, "r0 acked");

        StringBuilder sb = new StringBuilder("{\"points\":[");
        for (int i = 0; i < 20; i++) {
            if (i > 0)
                sb.append(',');
            sb.append("{\"series\":\"s\",\"ts\":").append(3000 + i * 1000)
                    .append(",\"value\":").append(10.0 + i * i).append('}');
        }
        sb.append("]}");
        FakeRecord big = new FakeRecord(2, sb.toString());
        // Must NOT block forever: InFlightLimiter.onWait flushes held r1 so count drops to 0 and admits big.
        sink.write(big);
        sink.close();
        assertEquals(1, r1.acks.get());
        assertEquals(1, big.acks.get());
        assertTrue(dlq.records.isEmpty(), String.valueOf(dlq.reasons));
    }

    @Test
    void rollbackDraftPreservesHeldBudgetAccounting() throws Exception {
        // Regression: pre-existing hold p0 is replaced by p1 inside a draft that later rolls back on poisoned p2.
        // Without clearing slot.budgetCharged when releasing p1's draftCharge, p0's budget would not be re-reserved
        // and heldBudget.heldRecords() / heldBytes() would underflow negative once p0 later releases.
        FakeTsdb db = new FakeTsdb();
        db.refused.add("bad");
        TsdbSinkConfig cfg = baseConfig("swingdoor", 0.5, 0);
        cfg.lingerMs = 40;
        cfg.validate();
        TsdbSink sink = new TsdbSink(db);
        CapturingDeadLetter dlq = new CapturingDeadLetter();
        sink.open(cfg, null, dlq);

        // Batch 1: anchor s@1000 and hold p0 at s@2000.
        FakeRecord a0 = new FakeRecord(0, "{\"series\":\"s\",\"ts\":1000,\"value\":10.0}");
        FakeRecord p0 = new FakeRecord(1, "{\"series\":\"s\",\"ts\":2000,\"value\":10.1}");
        sink.write(a0);
        sink.write(p0);
        eventually(a0::settled, 5000, "a0 acked");
        eventually(() -> sink.heldBudget().heldRecords() == 1, 5000, "p0 held in budget");

        // Batch 2: p1 replaces held p0 with s@3000 (within deadband/door), followed by poisoned p2 in same batch.
        FakeRecord p1 = new FakeRecord(2, "{\"series\":\"s\",\"ts\":3000,\"value\":10.2}");
        FakeRecord p2 = new FakeRecord(3, "{\"series\":\"bad\",\"ts\":3500,\"value\":1.0}");
        sink.write(p1);
        sink.write(p2);
        eventually(() -> dlq.records.size() == 1, 5000, "p2 dead-lettered");
        assertTrue(sink.heldBudget().heldRecords() >= 0, "heldBudget.records must never underflow");
        assertTrue(sink.heldBudget().heldBytes() >= 0, "heldBudget.bytes must never underflow");

        sink.close();
        assertEquals(0, sink.heldBudget().heldRecords(), "heldBudget.records must return to exact 0 on close");
        assertEquals(0L, sink.heldBudget().heldBytes(), "heldBudget.bytes must return to exact 0 on close");
        assertEquals(1, p0.acks.get());
        assertEquals(1, p1.acks.get());
    }
}
