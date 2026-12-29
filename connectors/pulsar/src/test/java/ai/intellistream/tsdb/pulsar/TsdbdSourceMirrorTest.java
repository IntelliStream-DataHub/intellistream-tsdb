// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.FeedSlotInfo;
import ai.intellistream.tsdb.FeedSlotSpec;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.ValuePoints;
import ai.intellistream.tsdb.ValueType;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.functions.api.Record;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end tests of {@link TsdbSource} + {@link TsdbSink} mirroring between two real {@code build/tsdbd} instances
 * (docs/design-cdc.md §4.9): all value types, nulls, deletes, atomic replaces, retention, kill -9 of source tsdbd
 * with zero-gap durable slot resume, and F20 {@code onGone=resync} snapshot recovery.
 */
class TsdbdSourceMirrorTest {
    private Path dirA, dirB;
    private Tsdbd serverA, serverB;
    private TsdbSource source;
    private TsdbSink sink;
    private Thread pumpThread;
    private final AtomicBoolean pumpStop = new AtomicBoolean();
    private final CapturingDeadLetter dlq = new CapturingDeadLetter();

    @BeforeEach
    void setup() throws Exception {
        dirA = Tsdbd.scratch("tsdb-src-a-");
        dirB = Tsdbd.scratch("tsdb-src-b-");
        /* Enable the change feed on source server A before starting. */
        serverA = Tsdbd.start(dirA);
        serverA.close();
        Tsdbd.cli(dirA, "feed", "enable");
        serverA = Tsdbd.start(dirA);
        serverB = Tsdbd.start(dirB);
    }

    @AfterEach
    void teardown() throws Exception {
        stopMirror();
        if (serverA != null)
            serverA.close();
        if (serverB != null)
            serverB.close();
        Tsdbd.delete(dirA);
        Tsdbd.delete(dirB);
    }

    private void startMirror(String format, String onGone, String slotName) {
        pumpStop.set(false);
        TsdbSinkConfig sinkCfg = new TsdbSinkConfig();
        sinkCfg.port = serverB.port;
        sinkCfg.lingerMs = 5;
        sinkCfg.retryInitialMs = 20;
        sinkCfg.retryMaxMs = 200;
        sinkCfg.validate();
        sink = new TsdbSink(TsdbConnection.client(sinkCfg));
        sink.open(sinkCfg, null, dlq);

        TsdbSourceConfig srcCfg = new TsdbSourceConfig();
        srcCfg.port = serverA.port;
        srcCfg.slot = slotName;
        srcCfg.createSlot = true;
        srcCfg.topic = "topic://mirror";
        srcCfg.format = format;
        srcCfg.onGone = onGone;
        srcCfg.advanceMs = 100;
        srcCfg.retryInitialMs = 50;
        srcCfg.retryMaxMs = 250;
        srcCfg.validate();
        source = new TsdbSource();
        source.open(srcCfg, null, 0, 1);

        /* Bridge source.read() -> sink.write(), forwarding sink's ack/fail back to the source record. */
        pumpThread = new Thread(() -> {
            while (!pumpStop.get()) {
                try {
                    Record<GenericRecord> rec = source.read();
                    if (rec == null)
                        break;
                    sink.write(adaptForSink(rec, "json".equals(format)));
                } catch (InterruptedException e) {
                    break;
                } catch (Exception e) {
                    if (!pumpStop.get())
                        e.printStackTrace();
                    break;
                }
            }
        }, "test-mirror-pump");
        pumpThread.setDaemon(true);
        pumpThread.start();
    }

    private void stopMirror() throws Exception {
        pumpStop.set(true);
        if (source != null) {
            source.close();
            source = null;
        }
        if (pumpThread != null) {
            pumpThread.interrupt();
            pumpThread.join(5000);
            pumpThread = null;
        }
        if (sink != null) {
            sink.close();
            sink = null;
        }
    }

    private static Record<GenericObject> adaptForSink(Record<GenericRecord> src, boolean asJsonBytes) {
        return new Record<>() {
            @Override
            public GenericObject getValue() {
                byte[] bytes = src.getSchema().encode(src.getValue());
                if (asJsonBytes) {
                    org.apache.pulsar.common.schema.SchemaType st = src.getSchema().getSchemaInfo().getType();
                    return new GenericObject() {
                        @Override
                        public org.apache.pulsar.common.schema.SchemaType getSchemaType() {
                            return st;
                        }

                        @Override
                        public Object getNativeObject() {
                            return bytes;
                        }
                    };
                }
                /* Always exercise genuine Avro wire encode() + decode() in Avro mirror tests. */
                @SuppressWarnings("unchecked")
                GenericSchema<GenericRecord> gs = (GenericSchema<GenericRecord>) src.getSchema();
                return gs.decode(bytes);
            }

            @Override
            public void ack() {
                src.ack();
            }

            @Override
            public void fail() {
                src.fail();
            }
        };
    }

    private static void eventually(BooleanSupplier ok, long ms, String what) throws InterruptedException {
        long end = System.nanoTime() + ms * 1_000_000L;
        while (!ok.getAsBoolean()) {
            if (System.nanoTime() > end)
                throw new AssertionError("timed out waiting for " + what);
            Thread.sleep(25);
        }
    }

    @Test
    void mirrorAvroRowsDeletesReplacesRetentionAndKill9Resume() throws Exception {
        runMirrorScenario("avro", "slot_avro");
    }

    @Test
    void mirrorJsonWithChangeWrapperMatchesSourceExactly() throws Exception {
        runMirrorScenario("json", "slot_json");
    }

    private void runMirrorScenario(String format, String slotName) throws Exception {
        startMirror(format, "fail", slotName);
        /* Wait until the durable slot is created on A. */
        eventually(() -> {
            try (TsdbClient c = serverA.client()) {
                return c.feedSlotList().stream().anyMatch(s -> slotName.equals(s.name()));
            } catch (Exception e) {
                return false;
            }
        }, 10_000, "slot creation");

        try (TsdbClient a = serverA.client()) {
            long sF64 = a.seriesCreate("plant.flow", ValueType.FLOAT64, null, true);
            long sI64 = a.seriesCreate("plant.count", ValueType.INT64, null, true);
            long sCtr = a.seriesCreate("plant.ticks", ValueType.COUNTER, null, false);
            long sState = a.seriesCreate("plant.mode", ValueType.STATE, null, true);
            int stRun = a.state(sState, "run");
            int stStop = a.state(sState, "stop");

            long[] ts = {1000, 2000, 3000, 4000, 5000};
            a.insertValues(new long[] {sF64, sF64, sF64, sF64, sF64}, ts,
                    Column.ofDoubles(new double[] {1.0, 2.0, 3.0, 4.0, 5.0}));
            a.insertValues(new long[] {sI64, sI64}, new long[] {1000, 2000},
                    Column.ofLongs(new long[] {10L, 20L}));
            a.insertValues(new long[] {sCtr, sCtr}, new long[] {1000, 2000},
                    Column.ofCounters(new long[] {3L, 5L}));
            a.insertValues(new long[] {sState, sState}, new long[] {1000, 2000},
                    Column.ofStates(new int[] {stRun, stStop}));

            /* Delete [2000, 3000) and replace [3000, 5000) with a single corrected point at 3500. */
            a.deleteRange(sF64, 2000, 3000);
            a.replaceRange(sF64, 3000, 5000, new long[] {3500}, Column.ofDoubles(new double[] {33.5}));
            a.setRetention(sI64, 86_400_000L * 30L);
        }

        /* Wait for B to mirror the post-replace state of plant.flow: [1000->1.0, 3500->33.5, 5000->5.0]. */
        eventually(() -> {
            try (TsdbClient b = serverB.client()) {
                long id = b.series("plant.flow", false);
                ValuePoints vp = b.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE);
                return vp.size() == 3 && vp.timestamps()[1] == 3500 && vp.values().doubles()[1] == 33.5;
            } catch (Exception e) {
                return false;
            }
        }, 15_000, "initial mirror convergence (" + format + ")");

        /* Wait for slot advance on A before kill -9. */
        eventually(() -> {
            try (TsdbClient a = serverA.client()) {
                List<FeedSlotInfo> list = a.feedSlotList();
                return list.stream().anyMatch(s -> slotName.equals(s.name())
                        && !s.volumes().isEmpty() && s.volumes().get(0).event() > 0);
            } catch (Exception e) {
                return false;
            }
        }, 10_000, "slot advance");

        /* Write a fresh batch and immediately kill -9 source server A mid-stream (before slot advances), then restart
         * on same port, write one more batch, and verify zero-gap mirror equality across all rows. */
        int portA = serverA.port;
        try (TsdbClient a = serverA.client()) {
            long sF64 = a.series("plant.flow", false);
            a.insertValues(new long[] {sF64}, new long[] {6000}, Column.ofDoubles(new double[] {6.0}));
        }
        serverA.kill();
        serverA = Tsdbd.start(dirA, portA);
        try (TsdbClient a = serverA.client()) {
            long sF64 = a.series("plant.flow", false);
            a.insertValues(new long[] {sF64}, new long[] {7000}, Column.ofDoubles(new double[] {7.0}));
        }

        eventually(() -> {
            try (TsdbClient b = serverB.client()) {
                long id = b.series("plant.flow", false);
                ValuePoints vp = b.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE);
                return vp.size() == 5 && vp.timestamps()[4] == 7000 && vp.values().doubles()[4] == 7.0;
            } catch (Exception e) {
                return false;
            }
        }, 15_000, "post-kill9 mirror convergence (" + format + ")");

        /* Verify full equality between A and B across all mirrored series and zero dead letters. */
        assertTrue(dlq.records.isEmpty(), "unexpected DLQ records: " + dlq.reasons);
        try (TsdbClient a = serverA.client(); TsdbClient b = serverB.client()) {
            ValuePoints af = a.queryValues(a.series("plant.flow", false), Long.MIN_VALUE, Long.MAX_VALUE);
            ValuePoints bf = b.queryValues(b.series("plant.flow", false), Long.MIN_VALUE, Long.MAX_VALUE);
            assertArrayEquals(af.timestamps(), bf.timestamps());
            assertArrayEquals(af.values().doubles(), bf.values().doubles());

            ValuePoints ai = a.queryValues(a.series("plant.count", false), Long.MIN_VALUE, Long.MAX_VALUE);
            ValuePoints bi = b.queryValues(b.series("plant.count", false), Long.MIN_VALUE, Long.MAX_VALUE);
            assertArrayEquals(ai.timestamps(), bi.timestamps());
            assertArrayEquals(ai.values().longs(), bi.values().longs());

            long bcId = b.series("plant.ticks", false);
            assertEquals(ValueType.COUNTER, b.seriesType(bcId));
            ValuePoints ac = a.queryValues(a.series("plant.ticks", false), Long.MIN_VALUE, Long.MAX_VALUE);
            ValuePoints bc = b.queryValues(bcId, Long.MIN_VALUE, Long.MAX_VALUE);
            assertArrayEquals(ac.timestamps(), bc.timestamps());
            assertArrayEquals(ac.values().longs(), bc.values().longs());

            long as = a.series("plant.mode", false);
            long bs = b.series("plant.mode", false);
            ValuePoints am = a.queryValues(as, Long.MIN_VALUE, Long.MAX_VALUE);
            ValuePoints bm = b.queryValues(bs, Long.MIN_VALUE, Long.MAX_VALUE);
            assertEquals(2, bm.size());
            assertEquals("run", b.stateName(bs, bm.values().states()[0]));
            assertEquals("stop", b.stateName(bs, bm.values().states()[1]));
            assertArrayEquals(am.timestamps(), bm.timestamps());
        }
        assertTrue(source.metrics().events() > 0);
        assertTrue(source.metrics().reconnects() >= 1);
    }

    @Test
    void onGoneResyncSnapshotsAndConvergesMirror() throws Exception {
        /* Write initial rows and delete one before starting the slot so snapshot catches the exact state. */
        try (TsdbClient a = serverA.client()) {
            long s = a.seriesCreate("resync.temp", ValueType.FLOAT64, null, true);
            a.insertValues(new long[] {s, s, s}, new long[] {1000, 2000, 3000},
                    Column.ofDoubles(new double[] {10.0, 20.0, 30.0}));
            a.deleteRange(s, 2000, 3000);
        }
        /* Pre-write a stale point on B that does NOT exist on A so we prove snapshot replaces (not upserts) B! */
        try (TsdbClient b = serverB.client()) {
            long sb = b.seriesCreate("resync.temp", ValueType.FLOAT64, null, true);
            b.insertValues(new long[] {sb, sb}, new long[] {2000, 9999},
                    Column.ofDoubles(new double[] {999.0, 888.0}));
        }
        /* Create a slot, then reset it so it starts in RESYNCING state and triggers F20 resync on open. */
        try (TsdbClient a = serverA.client()) {
            a.feedSlotCreate(new ai.intellistream.tsdb.FeedSlotSpec("slot_resync", null, null, 0, 0),
                    ai.intellistream.tsdb.FeedSlotSpec.ALL_VOLUMES);
            a.feedSlotCreate(new ai.intellistream.tsdb.FeedSlotSpec("slot_resync", null, null, 0, 0),
                    ai.intellistream.tsdb.FeedSlotSpec.RESET);
        }

        startMirror("avro", "resync", "slot_resync");

        /* Write a post-resync point on A too. */
        eventually(() -> source.metrics().resyncs() >= 1, 10_000, "resync started");
        eventually(() -> {
            try (TsdbClient b = serverB.client()) {
                long id = b.series("resync.temp", false);
                ValuePoints vp = b.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE);
                return vp.size() == 2 && vp.timestamps()[0] == 1000 && vp.timestamps()[1] == 3000;
            } catch (Exception e) {
                return false;
            }
        }, 15_000, "snapshot replaced stale rows on mirror B");

        try (TsdbClient a = serverA.client()) {
            long s = a.series("resync.temp", false);
            a.insertValues(new long[] {s}, new long[] {4000}, Column.ofDoubles(new double[] {40.0}));
        }
        eventually(() -> {
            try (TsdbClient b = serverB.client()) {
                long id = b.series("resync.temp", false);
                ValuePoints vp = b.queryValues(id, Long.MIN_VALUE, Long.MAX_VALUE);
                return vp.size() == 3 && vp.timestamps()[2] == 4000 && vp.values().doubles()[2] == 40.0;
            } catch (Exception e) {
                return false;
            }
        }, 15_000, "post-resync live event on mirror B");

        assertTrue(dlq.records.isEmpty(), "unexpected DLQ records: " + dlq.reasons);
    }

    @Test
    void startOldestDeliversPreExistingEventsAndMultiInstanceIdleProducesNoDuplicates() throws Exception {
        try (TsdbClient a = serverA.client()) {
            long s = a.seriesCreate("hist.val", ValueType.FLOAT64, null, true);
            a.insertValues(new long[] {s, s}, new long[] {1000, 2000}, Column.ofDoubles(new double[] {11.0, 22.0}));
        }
        /* Two instances sharing one slot over 1 volume: instance 0 owns vol 0, instance 1 is idle (0 duplicates). */
        TsdbSourceConfig c0 = new TsdbSourceConfig();
        c0.port = serverA.port;
        c0.slot = "slot_oldest";
        c0.createSlot = true;
        c0.start = "oldest";
        c0.topic = "topic://mirror";
        c0.advanceMs = 100;
        c0.validate();
        TsdbSource s0 = new TsdbSource();
        TsdbSource s1 = new TsdbSource();
        s0.open(c0, null, 0, 2);
        s1.open(c0, null, 1, 2);
        try {
            Record<GenericRecord> r = s0.read();
            assertTrue(r != null);
            assertEquals("hist.val", r.getValue().getField("series").toString());
            r.ack();
            Thread.sleep(250);
            assertEquals(0, s1.metrics().events(), "idle instance with no assigned volumes must emit 0 events");
        } finally {
            s0.close();
            s1.close();
        }
    }

    @Test
    void largeReplaceDoesNotDeadlockLimiterAndSnapshotWaitsForExplicitEnd() throws Exception {
        TsdbSinkConfig sinkCfg = new TsdbSinkConfig();
        sinkCfg.port = serverB.port;
        sinkCfg.lingerMs = 5;
        sinkCfg.maxInFlightRecords = 2;
        sinkCfg.maxInFlightBytes = 4096;
        sinkCfg.validate();
        TsdbSink tightSink = new TsdbSink(TsdbConnection.client(sinkCfg));
        CapturingDeadLetter tightDlq = new CapturingDeadLetter();
        tightSink.open(sinkCfg, null, tightDlq);
        try {
            /* Pre-populate B with stale data, then send a 6-record snapshot (exceeding maxInFlightRecords=2) with a
             * >150 ms pause before the last chunk and explicit snapshotEnd sentinel: must never deadlock and must not
             * truncate during the pause. */
            try (TsdbClient b = serverB.client()) {
                long sb = b.seriesCreate("snap.big", ValueType.FLOAT64, null, true);
                b.insertValues(new long[] {sb}, new long[] {999}, Column.ofDoubles(new double[] {999.0}));
            }
            AtomicBoolean allAcked = new AtomicBoolean(true);
            FeedEventRecord begin = FeedEventRecord.build(
                    FeedEventRecord.snapshotBegin("snap.big", ValueType.FLOAT64, 0, 50L, 7L, 5000L), true, "t",
                    () -> {}, e -> allAcked.set(false));
            tightSink.write(adaptForSink(begin, false));
            for (int i = 0; i < 4; i++) {
                if (i == 2)
                    Thread.sleep(160); /* > 100 ms poll interval must NOT flush an incomplete snapshot */
                FeedEventRecord chunk = FeedEventRecord.build(
                        new FeedEventRecord.EventData("rows", "snap.big", "float64", List.of(1000L + i * 100L),
                                List.of((double) i), null, null, null, null, 0, 50L, 50L, 7L, "SNAPSHOT", 5000L),
                        true, "t", () -> {}, e -> allAcked.set(false));
                tightSink.write(adaptForSink(chunk, false));
            }
            FeedEventRecord end = FeedEventRecord.build(
                    FeedEventRecord.snapshotEnd("snap.big", ValueType.FLOAT64, 0, 50L, 7L, 5000L), true, "t",
                    () -> {}, e -> allAcked.set(false));
            tightSink.write(adaptForSink(end, false));

            eventually(() -> {
                try (TsdbClient b = serverB.client()) {
                    ValuePoints vp = b.queryValues(b.series("snap.big", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    return vp.size() == 4 && vp.timestamps()[0] == 1000L && vp.timestamps()[3] == 1300L;
                } catch (Exception e) {
                    return false;
                }
            }, 10_000, "tight-limiter snapshot completion");
            assertTrue(allAcked.get());
            assertTrue(tightDlq.records.isEmpty());

            /* Interrupted incomplete snapshot superseded by plain rows must be ABORTED (never delete/truncate). */
            FeedEventRecord partialBegin = FeedEventRecord.build(
                    FeedEventRecord.snapshotBegin("snap.big", ValueType.FLOAT64, 0, 60L, 8L, 6000L), true, "t",
                    () -> {}, e -> {});
            tightSink.write(adaptForSink(partialBegin, false));
            FeedEventRecord plainNext = FeedEventRecord.build(
                    new FeedEventRecord.EventData("rows", "snap.big", "float64", List.of(1400L), List.of(4.0d), null,
                            null, null, null, 0, 61L, 61L, 8L, "WAL", 6000L),
                    true, "t", () -> {}, e -> {});
            tightSink.write(adaptForSink(plainNext, false));
            eventually(() -> {
                try (TsdbClient b = serverB.client()) {
                    ValuePoints vp = b.queryValues(b.series("snap.big", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    return vp.size() == 5 && vp.timestamps()[0] == 1000L && vp.timestamps()[4] == 1400L;
                } catch (Exception e) {
                    return false;
                }
            }, 10_000, "aborted incomplete snapshot preserved prior 4 rows plus new row");

            /* Duplicate COUNTER CDC event replay must be deduplicated (never double-counted on mirror B). */
            FeedEventRecord ctr1 = FeedEventRecord.build(
                    new FeedEventRecord.EventData("rows", "ctr.dup", "counter", List.of(1000L, 2000L),
                            List.of(4L, 6L), null, null, null, null, 0, 70L, 70L, 99L, "WAL", 7000L),
                    true, "t", () -> {}, e -> {});
            FeedEventRecord ctr1Replay = FeedEventRecord.build(
                    new FeedEventRecord.EventData("rows", "ctr.dup", "counter", List.of(1000L, 2000L),
                            List.of(4L, 6L), null, null, null, null, 0, 70L, 70L, 99L, "WAL", 7000L),
                    true, "t", () -> {}, e -> {});
            FeedEventRecord ctr2 = FeedEventRecord.build(
                    new FeedEventRecord.EventData("rows", "ctr.dup", "counter", List.of(3000L),
                            List.of(5L), null, null, null, null, 0, 71L, 71L, 99L, "WAL", 7100L),
                    true, "t", () -> {}, e -> {});
            tightSink.write(adaptForSink(ctr1, false));
            tightSink.write(adaptForSink(ctr1Replay, false));
            tightSink.write(adaptForSink(ctr2, false));
            eventually(() -> {
                try (TsdbClient b = serverB.client()) {
                    ValuePoints vp = b.queryValues(b.series("ctr.dup", false), Long.MIN_VALUE, Long.MAX_VALUE);
                    return vp.size() == 3 && vp.values().longs()[0] == 4L && vp.values().longs()[1] == 6L
                            && vp.values().longs()[2] == 5L;
                } catch (Exception e) {
                    return false;
                }
            }, 10_000, "replayed COUNTER event deduplicated on mirror B");
        } finally {
            tightSink.close();
        }
    }

    @Test
    void autoCreateFalseDeadLettersMissingSeriesInReplaceAndPerVolumeResetPreservesSibling() throws Exception {
        /* autoCreate=false on a replace targeting a missing series must dead-letter ERR_NOTFOUND, not silently ACK. */
        TsdbSinkConfig noCreate = new TsdbSinkConfig();
        noCreate.port = serverB.port;
        noCreate.autoCreate = false;
        noCreate.lingerMs = 5;
        noCreate.validate();
        TsdbSink ncSink = new TsdbSink(TsdbConnection.client(noCreate));
        CapturingDeadLetter ncDlq = new CapturingDeadLetter();
        ncSink.open(noCreate, null, ncDlq);
        try {
            FeedEventRecord rep = FeedEventRecord.build(
                    new FeedEventRecord.EventData("replace", "missing.series", "float64", List.of(), List.of(), 1000L,
                            2000L, null, null, 0, 10L, 11L, 1L, "REPLACE", 5000L),
                    true, "t", () -> {}, e -> {});
            FeedEventRecord rows = FeedEventRecord.build(
                    new FeedEventRecord.EventData("rows", "missing.series", "float64", List.of(1500L), List.of(1.0d),
                            null, null, null, null, 0, 11L, 11L, 1L, "REPLACE", 5000L),
                    true, "t", () -> {}, e -> {});
            ncSink.write(adaptForSink(rep, false));
            ncSink.write(adaptForSink(rows, false));
            eventually(() -> ncDlq.records.size() >= 2, 10_000, "dead-lettering missing series with autoCreate=false");
            assertEquals(Status.ERR_NOTFOUND, ncDlq.statuses.get(0));
        } finally {
            ncSink.close();
        }

        /* Per-volume RESET must reset only volume 0 and leave volume 1 ACTIVE at its prior event. */
        Path vol1 = Tsdbd.scratch("tsdb-src-v1-");
        try {
            Tsdbd.cli(dirA, "volume", "add", vol1.toString());
            try (TsdbClient a = serverA.client()) {
                long s0 = a.seriesCreate("v0.s", ValueType.FLOAT64, null, true);
                long s1 = a.seriesCreate("v1.s", ValueType.FLOAT64, vol1.toString(), true);
                a.insertValues(new long[] {s0}, new long[] {1000}, Column.ofDoubles(new double[] {1.0}));
                a.insertValues(new long[] {s1}, new long[] {1000}, Column.ofDoubles(new double[] {2.0}));
                a.feedSlotCreate(new FeedSlotSpec("slot_pv", null, null, 0, 0), FeedSlotSpec.ALL_VOLUMES);
                a.insertValues(new long[] {s0}, new long[] {2000}, Column.ofDoubles(new double[] {3.0}));
                a.insertValues(new long[] {s1}, new long[] {2000}, Column.ofDoubles(new double[] {4.0}));
                List<ai.intellistream.tsdb.FeedCursor> reset = a.feedSlotCreate(
                        new FeedSlotSpec("slot_pv", null, new int[] {0}, 0, 0), FeedSlotSpec.RESET);
                assertEquals(1, reset.size());
                assertEquals(0, reset.get(0).volume());
                FeedSlotInfo info = a.feedSlotList().stream().filter(s -> "slot_pv".equals(s.name())).findFirst()
                        .orElseThrow();
                for (FeedSlotInfo.VolInfo vi : info.volumes()) {
                    if (vi.volume() == 0)
                        assertEquals(FeedSlotInfo.STATE_RESYNCING, vi.state());
                    else if (vi.volume() == 1)
                        assertEquals(FeedSlotInfo.STATE_ACTIVE, vi.state());
                }
            }
        } finally {
            Tsdbd.delete(vol1);
        }
    }
}
