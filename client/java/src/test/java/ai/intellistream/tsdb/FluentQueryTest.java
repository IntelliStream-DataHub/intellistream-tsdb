// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** End-to-end verification of the human-readable fluent query APIs on TsdbClient and TsdbClusterClient. */
class FluentQueryTest {
    static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    static final Instant END = START.plus(Duration.ofHours(2));

    static Path scratch;
    static TsdbServer server;
    static TsdbClient client;
    static long flow;

    @BeforeAll
    static void start() throws Exception {
        scratch = TsdbServer.scratch("tsdbd-java-fluent-");
        server = TsdbServer.start(scratch.resolve("db"));
        client = server.client();
        flow = client.seriesCreate("pump7.flow", ValueType.FLOAT64);

        // Hour 0: linear ramp from 10.0 to 30.0 across 5-min spacing -> TWA = 20.0, covered = 10 min
        // Plus a 30-min gap after 00:10 -> ignored by 10-minute max gap!
        // Hour 1: 01:00 -> 100.0, 01:05 -> 100.0 -> TWA = 100.0, covered = 5 min
        long t0 = START.toEpochMilli();
        long[] ts = new long[] {
            t0,
            t0 + Duration.ofMinutes(5).toMillis(),
            t0 + Duration.ofMinutes(10).toMillis(),
            t0 + Duration.ofMinutes(40).toMillis(),
            t0 + Duration.ofHours(1).toMillis(),
            t0 + Duration.ofHours(1).plusMinutes(5).toMillis(),
        };
        client.insertSeriesValues(flow, ts, Column.ofDoubles(10.0, 20.0, 30.0, 999.0, 100.0, 100.0));
    }

    @AfterAll
    static void stop() throws Exception {
        try {
            if (client != null)
                client.close();
        } finally {
            if (server != null)
                assertEquals(0, server.stop(), () -> TsdbClientTest.logOf(server));
            TsdbServer.delete(scratch);
        }
    }

    @Test
    void fluentQueriesOnClient() throws Exception {
        // Linear time-weighted average per hour with a 10-minute max gap
        List<TwaBucket> hourly = client.timeWeightedAverage(flow)
                .between(START, END)
                .every(Duration.ofHours(1))
                .interpolateLinearly()
                .ignoreGapsLongerThan(Duration.ofMinutes(10))
                .execute();

        assertEquals(2, hourly.size());
        TwaBucket h0 = hourly.get(0);
        assertEquals(START, h0.windowStart());
        assertTrue(h0.hasData());
        assertEquals(20.0, h0.average(), 1e-6);
        assertEquals(Duration.ofMinutes(10), h0.coveredDuration());
        assertEquals(4L, h0.sampleCount());

        TwaBucket h1 = hourly.get(1);
        assertEquals(START.plus(Duration.ofHours(1)), h1.windowStart());
        assertTrue(h1.hasData());
        assertEquals(100.0, h1.average(), 1e-6);
        assertEquals(Duration.ofMinutes(5), h1.coveredDuration());

        // Aggregate query using Duration and calendar Group
        List<Bucket> agg = client.aggregate(flow)
                .between(START, END)
                .byCalendar(Group.hours().inTimeZone("UTC"))
                .oldestFirst()
                .execute();
        assertEquals(2, agg.size());
        assertEquals(START, agg.get(0).windowStart());
        assertEquals(4L, agg.get(0).sampleCount());
        assertEquals(10.0, agg.get(0).min(), 1e-6);
        assertEquals(999.0, agg.get(0).max(), 1e-6);

        // Spread query with readable variance/stddev accessors
        List<SpreadBucket> spread = client.spread(flow)
                .between(START, END)
                .every(Duration.ofHours(1))
                .execute();
        assertEquals(2, spread.size());
        assertEquals(START, spread.get(0).windowStart());
        assertTrue(spread.get(0).populationStdDev() > 0.0);
        assertTrue(spread.get(0).sampleStdDev() > 0.0);
        assertEquals(0.0, spread.get(1).populationVariance(), 1e-9);

        // Downsample & raw points queries
        ValuePoints ds = client.downsample(flow)
                .between(START, END)
                .maxPoints(4)
                .execute();
        assertTrue(ds.size() >= 2 && ds.size() <= 4);

        ValuePoints raw = client.points(flow)
                .between(START, END)
                .newestFirst()
                .limit(2)
                .executeValues();
        assertEquals(2, raw.size());
        assertEquals(100.0, raw.values().doubles()[0], 1e-6);

        // Duration-based retention on a dedicated series so TTL cannot affect other tests
        long retSeries = client.seriesCreate("pump7.retention_client", ValueType.FLOAT64);
        client.setRetention(retSeries, Duration.ofDays(30));
        assertEquals(Duration.ofDays(30), client.retentionDuration(retSeries));
        client.setRetention(retSeries, Duration.ZERO);
        assertEquals(Duration.ZERO, client.retentionDuration(retSeries));
    }

    @Test
    void fluentQueriesOnClusterClient() throws Exception {
        try (TsdbClusterClient cluster = TsdbClusterClient.connect("127.0.0.1:" + server.port)) {
            List<TwaBucket> hourly = cluster.timeWeightedAverage(flow)
                    .between(START, END)
                    .every(Duration.ofHours(1))
                    .interpolateLinearly()
                    .ignoreGapsLongerThan(Duration.ofMinutes(10))
                    .execute();
            assertEquals(2, hourly.size());
            assertEquals(20.0, hourly.get(0).average(), 1e-6);
            assertEquals(100.0, hourly.get(1).average(), 1e-6);

            List<SpreadBucket> spread = cluster.spread(flow)
                    .between(START, END)
                    .byCalendar(Group.hours().inTimeZone("UTC"))
                    .execute();
            assertEquals(2, spread.size());

            List<Bucket> agg = cluster.aggregate(flow)
                    .between(START, END)
                    .every(Duration.ofHours(1))
                    .execute();
            assertEquals(2, agg.size());

            ValuePoints ds = cluster.downsample(flow)
                    .between(START, END)
                    .maxPoints(4)
                    .execute();
            assertTrue(ds.size() >= 2 && ds.size() <= 4);

            long retSeries = cluster.seriesCreate("pump7.retention_cluster", ValueType.FLOAT64, null);
            cluster.setRetention(retSeries, Duration.ofDays(7));
            assertEquals(Duration.ofDays(7), cluster.getRetentionDuration(retSeries));
            cluster.setRetention(retSeries, Duration.ZERO);
        }
    }
}
