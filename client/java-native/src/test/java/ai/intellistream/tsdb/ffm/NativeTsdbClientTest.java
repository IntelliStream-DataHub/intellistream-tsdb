// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.Group;
import ai.intellistream.tsdb.Latest;
import ai.intellistream.tsdb.LatestOptions;
import ai.intellistream.tsdb.Order;
import ai.intellistream.tsdb.Points;
import ai.intellistream.tsdb.QueryStats;
import ai.intellistream.tsdb.SeriesResult;
import ai.intellistream.tsdb.Stats;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TlsOptions;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.Unit;
import ai.intellistream.tsdb.ValuePoints;
import ai.intellistream.tsdb.QueryOptions;
import ai.intellistream.tsdb.ValueFilter;
import ai.intellistream.tsdb.ValueType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end integration tests of {@link NativeTsdbClient} against {@code tsdbd --io epoll}, checking full parity
 * with pure-Java {@link TsdbClient}, pipelining, typed columns, auth, RDMA fallback, error mapping, and close safety.
 */
class NativeTsdbClientTest {
    private static final long T0 = 1_704_067_200_000L;

    @TempDir
    Path tmp;

    private static Path tsdbdBin() {
        Path p = Paths.get(System.getProperty("tsdbd", "../../build/tsdbd"));
        Assumptions.assumeTrue(Files.isExecutable(p), p + " is missing: run make first");
        return p;
    }

    private static Path tsdbCliBin() {
        Path p = Paths.get(System.getProperty("tsdb.cli", "../../build/tsdb"));
        Assumptions.assumeTrue(Files.isExecutable(p), p + " is missing: run make first");
        return p;
    }

    private record Server(Process proc, int port, Path log) implements AutoCloseable {
        @Override
        public void close() {
            proc.destroy();
            try {
                if (!proc.waitFor(5, TimeUnit.SECONDS))
                    proc.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private Server startServer(Path dir, boolean noAuth) throws Exception {
        Path bin = tsdbdBin();
        Path log = dir.getParent().resolve(dir.getFileName() + ".log");
        Path portFile = dir.getParent().resolve(dir.getFileName() + ".port");
        List<String> cmd = new ArrayList<>(List.of(
                bin.toString(),
                "--dir", dir.toString(),
                "--io", "epoll",
                "--port", "0",
                "--port-file", portFile.toString(),
                "--no-fsync",
                "--workers", "2",
                "--exit-with-parent=" + ProcessHandle.current().pid()));
        if (noAuth)
            cmd.add("--no-auth");
        Process proc = new ProcessBuilder(cmd)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        int port = -1;
        for (int i = 0; i < 1500 && proc.isAlive() && port < 0; i++) {
            if (Files.exists(portFile)) {
                String content = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                if (!content.isEmpty()) {
                    String[] parts = content.split("\\s+");
                    assertEquals(proc.pid(), Long.parseLong(parts[1]), "port file pid mismatch");
                    port = Integer.parseInt(parts[0]);
                }
            } else {
                Thread.sleep(20);
            }
        }
        assertTrue(proc.isAlive() && port > 0, () -> "tsdbd did not start: " + readLog(log));
        return new Server(proc, port, log);
    }

    private static String readLog(Path log) {
        try {
            return Files.exists(log) ? Files.readString(log, StandardCharsets.UTF_8) : "(no log)";
        } catch (IOException e) {
            return e.toString();
        }
    }

    @Test
    void libraryAvailabilityAndMetadata() {
        assertTrue(NativeClientLib.isAvailable(), () -> "libtsdbclient load failed: "
                + NativeClientLib.unavailabilityCause());
        assertNotNull(NativeClientLib.librarySource());
        assertEquals("ok", NativeClientLib.strerror(Status.OK));
        assertTrue(NativeClientLib.strerror(Status.ERR_NOTFOUND).toLowerCase().contains("not found"));
        // isRdmaAvailable() must never throw, regardless of host hardware
        boolean rdma = NativeClientLib.isRdmaAvailable();
        assertTrue(rdma || !rdma);
    }

    @Test
    void parityWithPureJavaClient() throws Exception {
        Path dir = tmp.resolve("parity");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true);
             NativeTsdbClient nat = NativeTsdbClient.connect("127.0.0.1", srv.port());
             TsdbClient java = TsdbClient.connect("127.0.0.1", srv.port())) {

            assertTrue(nat.isOpen());
            assertFalse(nat.isRdma());
            assertEquals("tcp", nat.transportName());
            assertTrue(nat.serverVersion() >= 14);
            nat.ping();

            // Series creation & metadata
            long f32Id = nat.series("sensor.temp");
            assertEquals(f32Id, java.series("sensor.temp", false));
            assertEquals("sensor.temp", nat.seriesName(f32Id));
            assertEquals(ValueType.FLOAT32, nat.seriesType(f32Id));

            // Float32 insert (sync + pipelined async)
            int n = 5_000;
            long[] ts = new long[n];
            float[] vals = new float[n];
            for (int i = 0; i < n; i++) {
                ts[i] = T0 + i * 1_000L;
                vals[i] = (float) (20.0 + Math.sin(i / 50.0) * 10.0);
            }
            nat.insert(f32Id, ts, vals, 0, 1_000);
            for (int off = 1_000; off < n; off += 500)
                nat.insertAsync(f32Id, ts, vals, off, 500);
            nat.await();
            assertTrue(nat.bytesSent() > 0);

            // queryPoints parity (ASC, DESC, limit, empty)
            for (Order order : Order.values()) {
                for (long limit : new long[] {0, 1, 100, 1_500}) {
                    Points np = nat.queryPoints(f32Id, T0, T0 + n * 1_000L, order, limit);
                    Points jp = java.queryPoints(f32Id, T0, T0 + n * 1_000L, order, limit);
                    assertArrayEquals(jp.timestamps(), np.timestamps(), "ts " + order + " lim=" + limit);
                    assertArrayEquals(jp.values(), np.values(), "vals " + order + " lim=" + limit);
                }
            }
            Points empty = nat.queryPoints(f32Id, T0 - 10_000L, T0);
            assertEquals(0, empty.size());

            // queryAgg parity (fixed step, single-bucket step=0, DESC + limit, empty range)
            for (long step : new long[] {60_000L, 300_000L, 0L}) {
                List<Bucket> nb = nat.queryAgg(f32Id, T0, T0 + n * 1_000L, step);
                List<Bucket> jb = java.queryAgg(f32Id, T0, T0 + n * 1_000L, step);
                assertEquals(jb, nb, "queryAgg step=" + step);
            }
            assertEquals(
                    java.queryAgg(f32Id, T0, T0 + n * 1_000L, 60_000L, Order.DESC, 10),
                    nat.queryAgg(f32Id, T0, T0 + n * 1_000L, 60_000L, Order.DESC, 10));
            assertTrue(nat.queryAgg(f32Id, T0 - 60_000L, T0, 10_000L).isEmpty());

            // a filter on the value reaches the C client, and does not stay for the next call
            QueryOptions some = QueryOptions.defaults().filter(ValueFilter.atMost(15));
            List<Bucket> few = nat.queryAgg(f32Id, T0, T0 + n * 1_000L, 0, some);
            assertEquals(java.queryAgg(f32Id, T0, T0 + n * 1_000L, 0, some), few);
            List<Bucket> whole = nat.queryAgg(f32Id, T0, T0 + n * 1_000L, 0, Order.DESC, 5);
            assertEquals(java.queryAgg(f32Id, T0, T0 + n * 1_000L, 0), whole);
            assertTrue(few.get(0).count() > 0 && few.get(0).count() < whole.get(0).count());

            // queryGroup parity (UTC)
            Group g = Group.of(Unit.MINUTE, 5);
            assertEquals(
                    java.queryGroup(f32Id, T0, T0 + n * 1_000L, g),
                    nat.queryGroup(f32Id, T0, T0 + n * 1_000L, g));

            // queryLatest single & batch
            Latest nl = nat.queryLatest(f32Id);
            Latest jl = java.latest(f32Id).get(0).get();
            assertEquals(jl, nl);
            assertEquals(T0 + (n - 1) * 1_000L, nl.ts());
            assertEquals(vals[n - 1], (float) nl.asDouble());

            // QueryStats & Stats
            QueryStats qs = nat.lastQueryStats();
            assertTrue(qs.elapsedS() >= 0.0);
            nat.flush();
            Stats st = nat.stats();
            assertTrue(st.rows() >= n);

            // Compression toggle & multi-series insert
            long s2 = nat.series("sensor.other");
            nat.setCompression(0);
            nat.insert(new long[] {f32Id, s2}, new long[] {T0 + n * 1_000L, T0}, new float[] {99.5f, -4.25f});
            assertEquals(99.5f, (float) nat.queryLatest(f32Id).asDouble());
            assertEquals(-4.25f, (float) nat.queryLatest(s2).asDouble());
            nat.setCompression(-1);
        }
    }

    @Test
    void typedValuesNullsAndStreaming() throws Exception {
        Path dir = tmp.resolve("typed");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true);
             NativeTsdbClient nat = NativeTsdbClient.connect("127.0.0.1", srv.port());
             TsdbClient java = TsdbClient.connect("127.0.0.1", srv.port())) {

            long f64 = nat.series("m.f64", ValueType.FLOAT64);
            long i64 = nat.series("m.i64", ValueType.INT64);
            long bl = nat.series("m.bool", ValueType.BOOL);
            long st = nat.series("m.state", ValueType.STATE);
            long emptySeries = nat.series("m.empty", ValueType.FLOAT64);

            int n = 200;
            long[] ts = new long[n];
            double[] dv = new double[n];
            long[] lv = new long[n];
            boolean[] bv = new boolean[n];
            int[] sv = new int[n];
            BitSet nulls = new BitSet();
            int cIdle = nat.state(st, "idle");
            int cRun = nat.state(st, "run");
            assertEquals(cIdle, nat.stateLookup(st, "idle"));
            assertEquals("run", nat.stateName(st, cRun));

            for (int i = 0; i < n; i++) {
                ts[i] = T0 + i * 1_000L;
                dv[i] = i * 1.25;
                lv[i] = 1_000_000_000_000L + i * 7L;
                bv[i] = (i & 1) == 0;
                sv[i] = (i % 2 == 0) ? cIdle : cRun;
                if (i % 13 == 0)
                    nulls.set(i);
            }
            // Make the very last point null on f64 to test LatestOptions.withNulls
            nulls.set(n - 1);

            nat.insertValues(f64, ts, Column.ofDoubles(dv).withNulls(nulls));
            nat.insertValues(i64, ts, Column.ofLongs(lv).withNulls(nulls));
            nat.insertValuesAsync(bl, ts, Column.ofBools(bv).withNulls(nulls));
            nat.insertValuesAsync(st, ts, Column.ofStates(sv).withNulls(nulls));
            nat.await();

            for (long sid : new long[] {f64, i64, bl, st, emptySeries}) {
                ValuePoints nv = nat.queryValues(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                ValuePoints jv = java.queryValues(sid, Long.MIN_VALUE, Long.MAX_VALUE);
                assertArrayEquals(jv.timestamps(), nv.timestamps());
                assertEquals(jv.type(), nv.type());
                assertEquals(jv.values().nulls(), nv.values().nulls());
                for (int i = 0; i < nv.size(); i++) {
                    if (!nv.values().isNull(i))
                        assertEquals(jv.values().getDouble(i), nv.values().getDouble(i));
                }
            }

            // Streaming queryValues + early stop
            AtomicInteger seen = new AtomicInteger();
            boolean finished = nat.queryValues(i64, Long.MIN_VALUE, Long.MAX_VALUE, Order.ASC, 0,
                    (t, col, count) -> {
                        seen.addAndGet(count);
                        return false; // stop after first chunk
                    });
            assertFalse(finished);
            assertTrue(seen.get() > 0);

            // Batch queryLatest with nulls, empty series, and unknown id
            long missingId = (1L << 32) | 999_999L;
            long[] ids = {f64, i64, bl, st, emptySeries, missingId};
            List<SeriesResult<Latest>> nr = nat.queryLatest(ids, LatestOptions.defaults().withNulls(true));
            List<SeriesResult<Latest>> jr = java.latest(ids, LatestOptions.defaults().withNulls(true));
            assertEquals(jr.size(), nr.size());
            for (int i = 0; i < ids.length; i++) {
                assertEquals(jr.get(i).status(), nr.get(i).status(), "status at " + i);
                if (jr.get(i).ok())
                    assertEquals(jr.get(i).get(), nr.get(i).get(), "value at " + i);
            }
            assertEquals(Latest.Kind.NULL, nr.get(0).get().kind());
            assertEquals(Latest.Kind.NONE, nr.get(4).get().kind());
            assertEquals(Status.ERR_NOTFOUND, nr.get(5).status());

            // Single-series queryLatest on missing id throws ERR_NOTFOUND
            TsdbException ex = assertThrows(TsdbException.class, () -> nat.queryLatest(missingId));
            assertEquals(Status.ERR_NOTFOUND, ex.status());

            // Delete range & retention
            nat.deleteRange(i64, T0, T0 + 10_000L);
            assertEquals(n - 10, nat.queryValues(i64, Long.MIN_VALUE, Long.MAX_VALUE).size());
            nat.setRetention(f64, 86_400_000L * 365);
            assertEquals(86_400_000L * 365, nat.retention(f64));
            nat.setRetentionMulti(new long[]{f64, i64}, 86_400_000L * 180);
            assertEquals(86_400_000L * 180, nat.retention(f64));
            assertEquals(86_400_000L * 180, nat.retention(i64));
            nat.setRetentionAll(86_400_000L * 90);
            long future = nat.series("future_ret");
            assertEquals(86_400_000L * 90, nat.retention(f64));
            assertEquals(86_400_000L * 90, nat.retention(future));
            nat.setRetentionAll(0);
            assertEquals(0, nat.retention(future));

            // Opt-in lossy compression & query error bounds
            long lossy = nat.createLossySeries("nat.lossy.s1", ValueType.FLOAT64, null, 0,
                    ai.intellistream.tsdb.LossyConfig.step10(1));
            assertEquals(ai.intellistream.tsdb.LossyMode.STEP10, nat.seriesLossy(lossy).mode());
            nat.insertSeriesValues(lossy, new long[] {T0}, Column.ofDoubles(new double[] {12.3456}));
            List<Bucket> lbk = nat.queryAgg(lossy, T0, T0 + 1000, 0);
            assertEquals(1, lbk.get(0).count());
            QueryStats lqs = nat.lastQueryStats();
            assertTrue(lqs.isLossy() && lqs.lossyFlags() == ai.intellistream.tsdb.LossyConfig.F_ABS
                    && Math.abs(lqs.maxAbsError() - 0.05) < 1e-12);
            assertEquals(1, nat.seriesLossyHistory(lossy).size());
            assertTrue(nat.seriesLossyBound(lossy, T0, T0 + 1000).isLossy());

            // Declared deadband filter + client-side filtering (E2)
            ai.intellistream.tsdb.LossyConfig fltCfg = ai.intellistream.tsdb.LossyConfig.deadband(0.5, 0);
            long fltSid = nat.createSeriesFiltered("nat.flt.s1", ValueType.FLOAT64, null, 0, fltCfg);
            assertEquals(ai.intellistream.tsdb.LossyMode.DEADBAND, nat.seriesLossy(fltSid).mode());
            ai.intellistream.tsdb.SeriesFilter sf = ai.intellistream.tsdb.SeriesFilter.of(fltCfg);
            int kept = nat.insertSeriesFiltered(fltSid, sf,
                    new long[] {T0, T0 + 1000, T0 + 2000, T0 + 3000},
                    Column.ofDoubles(new double[] {10.0, 10.2, 10.5, 10.6}), true);
            assertEquals(2, kept);
            assertEquals(2, nat.queryValues(fltSid, T0, T0 + 4000).size());
            QueryStats fqs = nat.lastQueryStats();
            assertTrue((fqs.lossyFlags() & ai.intellistream.tsdb.LossyConfig.F_DEADBAND) != 0);
            assertTrue(fqs.lossyWarning() != null && fqs.lossyWarning().contains("TWA"));

            long fltSid2 = nat.seriesCreate("nat.flt.s2", ValueType.FLOAT64);
            nat.declareFilter(fltSid2, ai.intellistream.tsdb.LossyConfig.swingdoor(0.1, 0));
            assertEquals(ai.intellistream.tsdb.LossyMode.SWINGDOOR, nat.seriesLossy(fltSid2).mode());
        }
    }

    @Test
    void authAndGrants() throws Exception {
        Path dir = tmp.resolve("auth");
        Files.createDirectories(dir);
        Path cli = tsdbCliBin();

        // Create superuser and restricted user using CLI (password passed via TSDB_PASSWORD env var)
        runCli(cli, "admin-secret", dir.toString(), "user", "add", "admin", "--superuser");
        runCli(cli, "ingest-secret", dir.toString(), "user", "add", "ingest");
        runCli(cli, null, dir.toString(), "user", "grant", "ingest", "read,insert,create", "prefix:acme/");
        Path pwFile = tmp.resolve("ingest.pw");
        Files.writeString(pwFile, "ingest-secret\n", StandardCharsets.UTF_8);

        try (Server srv = startServer(dir, false)) {
            // Unauthenticated connect fails with ERR_AUTH
            TsdbException noAuth = assertThrows(TsdbException.class,
                    () -> NativeTsdbClient.connect("127.0.0.1", srv.port()));
            assertEquals(Status.ERR_AUTH, noAuth.status());

            // Wrong password fails with ERR_AUTH
            TsdbException badPw = assertThrows(TsdbException.class,
                    () -> NativeTsdbClient.connect("127.0.0.1", srv.port(),
                            NativeConnectOptions.defaults().user("ingest").password("wrong-pw")));
            assertEquals(Status.ERR_AUTH, badPw.status());

            // Valid restricted user works on acme/* and gets ERR_DENIED elsewhere
            try (NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port(),
                    NativeConnectOptions.defaults().user("ingest").password("ingest-secret").requireAuth(true))) {
                c.ping();
                long sid = c.series("acme/cpu");
                c.insert(sid, new long[] {T0}, new float[] {42.0f});
                assertEquals(42.0f, (float) c.queryLatest(sid).asDouble());

                TsdbException denied = assertThrows(TsdbException.class, () -> c.series("other/cpu"));
                assertEquals(Status.ERR_DENIED, denied.status());
            }

            // Password file authentication works too
            try (NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port(),
                    NativeConnectOptions.defaults().user("ingest").passwordFile(pwFile).requireAuth(true))) {
                c.ping();
            }
        }
    }

    @Test
    void fluentAggregateAndPointsBuilders() throws Exception {
        Path dir = tmp.resolve("fluent-ffm");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true);
             NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port())) {
            long id = c.series("ffm.fluent.flow");
            Instant start = Instant.parse("2026-01-01T00:00:00Z");
            Instant end = start.plus(Duration.ofHours(2));
            long t0 = start.toEpochMilli();
            c.insert(id,
                    new long[] {t0, t0 + 60_000L, t0 + 3_600_000L, t0 + 3_660_000L},
                    new float[] {10.0f, 20.0f, 30.0f, 40.0f});

            // Interval aggregate builder matches queryAgg
            List<Bucket> fluentAgg = c.aggregate(id)
                    .between(start, end)
                    .every(Duration.ofHours(1))
                    .oldestFirst()
                    .execute();
            List<Bucket> rawAgg = c.queryAgg(id, t0, end.toEpochMilli(), 3_600_000L, Order.ASC, 0L);
            assertEquals(rawAgg, fluentAgg);
            assertEquals(2, fluentAgg.size());
            assertEquals(start, fluentAgg.get(0).windowStart());
            assertEquals(15.0, fluentAgg.get(0).average(), 1e-6);

            // Calendar group builder matches queryGroup
            Group utcHours = Group.hours().inTimeZone("UTC");
            List<Bucket> fluentCal = c.aggregate(id)
                    .between(start, end)
                    .byCalendar(utcHours)
                    .newestFirst()
                    .limit(1)
                    .execute();
            List<Bucket> rawCal = c.queryGroup(id, t0, end.toEpochMilli(), utcHours, Order.DESC, 1L);
            assertEquals(rawCal, fluentCal);
            assertEquals(1, fluentCal.size());
            assertEquals(35.0, fluentCal.get(0).average(), 1e-6);

            // Points builder (float32 & typed) matches queryPoints / queryValues
            Points pts = c.points(id).between(start, end).newestFirst().limit(2).execute();
            Points rawPts = c.queryPoints(id, t0, end.toEpochMilli(), Order.DESC, 2L);
            assertEquals(rawPts.size(), pts.size());
            assertEquals(40.0f, pts.value(0));

            ValuePoints vpts = c.points(id).allTime().oldestFirst().limit(2).executeValues();
            assertEquals(2, vpts.size());
            assertEquals(10.0f, vpts.values().floats()[0]);
        }
    }

    @Test
    void rdmaModesTlsGuardErrorsAndCloseSafety() throws Exception {
        Path dir = tmp.resolve("rdma-close");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true)) {
            // requireAuth against --no-auth server must fail with ERR_AUTH
            TsdbException reqAuth = assertThrows(TsdbException.class,
                    () -> NativeTsdbClient.connect("127.0.0.1", srv.port(),
                            NativeConnectOptions.defaults().requireAuth(true)));
            assertEquals(Status.ERR_AUTH, reqAuth.status());

            // TLS must fail cleanly with ERR_INVALID (never silently downgrade)
            TsdbException tlsErr = assertThrows(TsdbException.class,
                    () -> NativeTsdbClient.connect("127.0.0.1", srv.port(),
                            NativeConnectOptions.defaults().tls(TlsOptions.defaults())));
            assertEquals(Status.ERR_INVALID, tlsErr.status());

            // RdmaMode.AUTO falls back gracefully to TCP against a TCP-only server
            try (NativeTsdbClient auto = NativeTsdbClient.connect("127.0.0.1", srv.port(),
                    NativeConnectOptions.rdmaAuto().rdmaPollUs(25))) {
                assertFalse(auto.isRdma());
                assertEquals("tcp", auto.transportName());
                auto.ping();
                long id = auto.series("auto.s");
                auto.insert(id, new long[] {T0}, new float[] {7.5f});
                assertEquals(7.5f, (float) auto.queryLatest(id).asDouble());
            }

            // RdmaMode.ON against a server not advertising RDMA fails cleanly
            TsdbException rdmaOn = assertThrows(TsdbException.class,
                    () -> NativeTsdbClient.connect("127.0.0.1", srv.port(), NativeConnectOptions.rdmaOn()));
            assertTrue(rdmaOn.status() == Status.ERR_INVALID || rdmaOn.status() == Status.ERR_IO,
                    "unexpected status: " + rdmaOn.status());

            // Close idempotency & use-after-close safety
            NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port(),
                    NativeConnectOptions.defaults()
                            .connectTimeout(Duration.ofSeconds(5))
                            .requestTimeout(Duration.ofSeconds(5))
                            .retryBudget(Duration.ZERO));
            long sid = c.series("close.s");
            // Invalid args before close
            TsdbException notFound = assertThrows(TsdbException.class, () -> c.series("does.not.exist", false));
            assertEquals(Status.ERR_NOTFOUND, notFound.status());
            TsdbException invalidAgg = assertThrows(TsdbException.class, () -> c.queryAgg(sid, T0, T0 + 1000, -1));
            assertEquals(Status.ERR_INVALID, invalidAgg.status());

            c.close();
            c.close(); // idempotent
            assertFalse(c.isOpen());

            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::ping).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::isRdma).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::transportName).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, () -> c.series("x")).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class,
                    () -> c.insert(sid, new long[] {T0}, new float[] {1f})).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, () -> c.queryLatest(sid)).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class,
                    () -> c.queryPoints(sid, T0, T0 + 1000)).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class,
                    () -> c.queryAgg(sid, T0, T0 + 1000, 1000)).status());
            assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::await).status());
        }
    }

    @Test
    void largeBatchGrowsScratchCleanly() throws Exception {
        Path dir = tmp.resolve("scratch-grow");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true);
             NativeTsdbClient nat = NativeTsdbClient.connect("127.0.0.1", srv.port())) {
            long sid = nat.series("bulk.s");
            // 20,000 points = 240 KiB > 64 KiB initial Scratch block -> triggers grow & reuse
            int n = 20_000;
            long[] ts = new long[n];
            float[] v = new float[n];
            for (int i = 0; i < n; i++) {
                ts[i] = T0 + i * 10L;
                v[i] = i * 0.5f;
            }
            nat.insert(sid, ts, v);
            for (int i = 0; i < n; i++)
                ts[i] += n * 10L;
            nat.insert(sid, ts, v);
            Points pts = nat.queryPoints(sid, T0, T0 + 2L * n * 10L);
            assertEquals(2 * n, pts.size());
        }
    }

    @Test
    void concurrentAndReentrantCloseDefersDestroySafely() throws Exception {
        Path dir = tmp.resolve("close-defer");
        Files.createDirectories(dir);
        try (Server srv = startServer(dir, true)) {
            // 1. Re-entrant close() inside a streaming ValuesConsumer callback must defer native destroy cleanly.
            try (NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port())) {
                long sid = c.series("close.reentrant");
                long[] ts = new long[128];
                float[] v = new float[128];
                for (int i = 0; i < ts.length; i++) {
                    ts[i] = T0 + i * 10L;
                    v[i] = i;
                }
                c.insert(sid, ts, v);
                int[] seen = {0};
                c.queryValues(sid, T0, T0 + 10_000L, Order.ASC, 0, (t, col, count) -> {
                    seen[0] += count;
                    c.close();
                    assertFalse(c.isOpen());
                    return true;
                });
                assertEquals(128, seen[0]);
                assertFalse(c.isOpen());
                assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::ping).status());
            }

            // 2. Concurrent close() from another thread while a call is in flight must never UAF/crash the JVM.
            try (NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port())) {
                long sid = c.series("close.concurrent");
                c.insert(sid, new long[] {T0}, new float[] {1.0f});
                var entered = new java.util.concurrent.CountDownLatch(1);
                var release = new java.util.concurrent.CountDownLatch(1);
                Thread closer = new Thread(() -> {
                    try {
                        entered.await();
                        c.close();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    } finally {
                        release.countDown();
                    }
                });
                closer.start();
                c.queryValues(sid, T0, T0 + 10_000L, Order.ASC, 0, (t, col, count) -> {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return true;
                });
                closer.join(5_000);
                assertFalse(closer.isAlive());
                assertFalse(c.isOpen());
                assertEquals(Status.ERR_IO, assertThrows(TsdbException.class, c::ping).status());
            }
        }
    }

    private static void runCli(Path cli, String passwordEnv, String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(cli.toString());
        cmd.addAll(List.of(args));
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
        if (passwordEnv != null)
            pb.environment().put("TSDB_PASSWORD", passwordEnv);
        Process p = pb.start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, p.waitFor(), "CLI failed: " + out);
    }
}
