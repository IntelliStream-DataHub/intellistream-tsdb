// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm.example;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Group;
import ai.intellistream.tsdb.Latest;
import ai.intellistream.tsdb.Points;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.ValueType;
import ai.intellistream.tsdb.ffm.NativeConnectOptions;
import ai.intellistream.tsdb.ffm.NativeTsdbClient;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Quick start for the Java 22+ Panama FFM native client ({@code tsdb-client-native}).
 *
 * <pre>{@code
 * java --enable-native-access=ALL-UNNAMED \
 *   -cp target/tsdb-client-native-0.13.0.jar \
 *   ai.intellistream.tsdb.ffm.example.NativeExample [host] [port] [user] [password-file]
 * }</pre>
 */
public final class NativeExample {
    private NativeExample() {
    }

    /**
     * Runs the native FFM client example.
     *
     * @param args host, port, user, and password file; default 127.0.0.1 7070 admin /tmp/tsdb-demo/password
     * @throws Exception if connecting, authenticating, or querying fails
     */
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : NativeTsdbClient.DEFAULT_PORT;
        String user = args.length > 2 ? args[2] : "admin";
        Path passwordFile = Path.of(args.length > 3 ? args[3] : "/tmp/tsdb-demo/password");

        // Upgrade to RDMA verbs if the server advertises it, else fall back cleanly to TCP.
        // Use NativeConnectOptions.defaults() for plain TCP or rdmaOn().rdmaDev("mlx5_0:1") to require RDMA.
        NativeConnectOptions opts = NativeConnectOptions.rdmaAuto()
                .user(user)
                .passwordFile(passwordFile)
                .requestTimeout(Duration.ofSeconds(10));

        // try-with-resources drains pipelined inserts, closes libtsdbclient, and frees off-heap scratch memory.
        try (NativeTsdbClient client = NativeTsdbClient.connect(host, port, opts)) {
            System.out.printf("Connected over %s (protocol v%d)%n",
                    client.transportName(), client.serverVersion());

            // 1. Regular float32 series (v0.12.0 default: duplicate same-ms timestamps kept in write order).
            long flow = client.series("pump7.flow_m3h");

            // 2. Opt-in last-write-wins unique timestamps (immutable flag set at creation time).
            long setpoint = client.seriesCreate("pump7.setpoint", ValueType.FLOAT32, null, true);
            boolean isUnique = (client.seriesFlags(setpoint) & TsdbClient.SERIES_UNIQUE_TS) != 0;

            // 3. Persistent signed int64 delta counter with fast granule-stats range totals.
            long reqs = client.counterCreate("api.requests");

            // Batch insert one reading per minute for a day.
            Instant start = Instant.parse("2026-06-01T00:00:00Z");
            Instant end = start.plus(Duration.ofDays(1));
            long startMs = start.toEpochMilli();
            int n = 24 * 60;
            long[] ts = new long[n];
            float[] values = new float[n];
            for (int i = 0; i < n; i++) {
                ts[i] = startMs + i * 60_000L;
                values[i] = 40.0f + (i % 60) / 10.0f;
            }
            client.insert(flow, ts, values);

            // UNIQUE_TS overwrites the earlier reading at the same millisecond.
            client.insert(setpoint, new long[] {startMs, startMs}, new float[] {42.0f, 45.0f});

            // Single and batched counter deltas, then range total.
            client.counterAdd(reqs, startMs, 1L);
            client.counterAddBatch(reqs,
                    new long[] {startMs, startMs + 60_000L},
                    new long[] {4L, 10L});
            long totalReqs = client.counterTotal(reqs, startMs, startMs + 120_000L);
            System.out.printf("setpoint unique=%b, api.requests total=%d%n", isUnique, totalReqs);

            // Range query: newest 3 raw points.
            Points newest = client.points(flow).between(start, end).newestFirst().limit(3).execute();
            for (int i = 0; i < newest.size(); i++) {
                System.out.printf("raw %s %.1f%n",
                        Instant.ofEpochMilli(newest.timestamp(i)), newest.value(i));
            }

            // Fixed-interval aggregates (6-hour buckets) and calendar days in Oslo.
            List<Bucket> sixHour = client.aggregate(flow)
                    .between(start, end).every(Duration.ofHours(6)).execute();
            for (Bucket b : sixHour) {
                System.out.printf("6h  %s count=%d avg=%.2f min=%.1f max=%.1f%n",
                        b.windowStart(), b.sampleCount(), b.average(), b.min(), b.max());
            }
            Group osloDays = Group.days().inTimeZone("Europe/Oslo");
            for (Bucket b : client.aggregate(flow).between(start, end).byCalendar(osloDays).execute()) {
                System.out.printf("day %s count=%d%n", b.windowStart(), b.sampleCount());
            }

            // Latest value lookup (zero off-heap allocation).
            Latest latest = client.queryLatest(flow);
            if (latest.kind() == Latest.Kind.VALUE) {
                System.out.printf("latest %s %.1f%n",
                        Instant.ofEpochMilli(latest.ts()), latest.asDouble());
            }
        }
    }
}
