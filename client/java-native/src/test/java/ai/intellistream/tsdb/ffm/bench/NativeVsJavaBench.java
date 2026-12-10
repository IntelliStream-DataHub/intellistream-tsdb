// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm.bench;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Order;
import ai.intellistream.tsdb.Points;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.ffm.NativeConnectOptions;
import ai.intellistream.tsdb.ffm.NativeTsdbClient;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Head-to-head benchmark comparing pure-Java {@link TsdbClient} against Java 22+ Panama FFM
 * {@link NativeTsdbClient} on the same {@code tsdbd --io epoll} instance.
 *
 * <pre>
 *   NativeVsJavaBench [--host 127.0.0.1] [--port 0] [--tsdbd ../../build/tsdbd]
 *                     [--warmup-ms 1500] [--measure-ms 3000] [--pipe 16] [--compression -1|0]
 * </pre>
 *
 * <p>When {@code --port 0} (the default), spawns an isolated temporary {@code tsdbd --io epoll --no-fsync --no-auth}
 * and tears it down cleanly on exit.
 */
public final class NativeVsJavaBench {
    private static final long T0 = 1_704_067_200_000L;

    private NativeVsJavaBench() {
    }

    @FunctionalInterface
    private interface Op {
        void run(long iter) throws Exception;
    }

    private record Result(long ops, double secs, double p50Us, double p99Us) {
        double opsPerSec() {
            return ops / secs;
        }
    }

    /**
     * Entry point.
     *
     * @param args CLI flags
     * @throws Exception if server or client fails
     */
    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 0;
        String tsdbdPath = System.getProperty("tsdbd", "../../build/tsdbd");
        long warmupMs = 1_500;
        long measureMs = 3_000;
        int pipe = 16;
        int compression = -1;
        NativeConnectOptions.RdmaMode rdmaMode = NativeConnectOptions.RdmaMode.OFF;
        String rdmaDev = null;
        int rdmaPollUs = 0;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host" -> host = args[++i];
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--tsdbd" -> tsdbdPath = args[++i];
                case "--warmup-ms" -> warmupMs = Long.parseLong(args[++i]);
                case "--measure-ms" -> measureMs = Long.parseLong(args[++i]);
                case "--pipe" -> pipe = Integer.parseInt(args[++i]);
                case "--compression" -> compression = Integer.parseInt(args[++i]);
                case "--rdma" -> {
                    String m = args[++i].toLowerCase(Locale.ROOT);
                    rdmaMode = switch (m) {
                        case "off" -> NativeConnectOptions.RdmaMode.OFF;
                        case "auto" -> NativeConnectOptions.RdmaMode.AUTO;
                        case "on" -> NativeConnectOptions.RdmaMode.ON;
                        default -> throw new IllegalArgumentException("unknown --rdma mode: " + m);
                    };
                }
                case "--rdma-dev" -> rdmaDev = args[++i];
                case "--rdma-poll-us" -> rdmaPollUs = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("unknown arg: " + args[i]);
            }
        }

        Path tmpDir = null;
        Process server = null;
        try {
            if (port == 0) {
                tmpDir = Files.createTempDirectory("tsdb-ffm-bench-");
                Path dbDir = tmpDir.resolve("db");
                Files.createDirectories(dbDir);
                Path portFile = tmpDir.resolve("tsdbd.port");
                Path logFile = tmpDir.resolve("tsdbd.log");
                server = new ProcessBuilder(
                        Paths.get(tsdbdPath).toAbsolutePath().toString(),
                        "--dir", dbDir.toString(),
                        "--io", "epoll",
                        "--port", "0",
                        "--port-file", portFile.toString(),
                        "--no-fsync",
                        "--workers", "2",
                        "--no-auth",
                        "--exit-with-parent=" + ProcessHandle.current().pid())
                        .redirectErrorStream(true)
                        .redirectOutput(logFile.toFile())
                        .start();
                for (int i = 0; i < 1500 && server.isAlive() && port == 0; i++) {
                    if (Files.exists(portFile)) {
                        String s = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                        if (!s.isEmpty())
                            port = Integer.parseInt(s.split("\\s+")[0]);
                    } else {
                        Thread.sleep(20);
                    }
                }
                if (port == 0)
                    throw new IOException("tsdbd failed to start: " + Files.readString(logFile));
            }

            runAll(host, port, warmupMs, measureMs, pipe, compression, rdmaMode, rdmaDev, rdmaPollUs);
        } finally {
            if (server != null) {
                server.destroy();
                if (!server.waitFor(5, TimeUnit.SECONDS))
                    server.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
            if (tmpDir != null)
                deleteTree(tmpDir);
        }
    }

    private static void runAll(String host, int port, long warmupMs, long measureMs, int pipe, int compression,
            NativeConnectOptions.RdmaMode rdmaMode, String rdmaDev, int rdmaPollUs)
            throws Exception {
        // Seed deterministic query dataset (100,000 points at 1s spacing)
        long qSeries;
        final int seedN = 100_000;
        try (NativeTsdbClient setup = NativeTsdbClient.connect(host, port)) {
            qSeries = setup.series("bench.query");
            long[] ts = new long[seedN];
            float[] v = new float[seedN];
            for (int i = 0; i < seedN; i++) {
                ts[i] = T0 + i * 1_000L;
                v[i] = (float) (50.0 + Math.sin(i * 0.01) * 25.0);
            }
            setup.insert(qSeries, ts, v);
            setup.flush();
        }

        NativeConnectOptions natOpts = NativeConnectOptions.defaults()
                .compressionLevel(compression)
                .rdmaMode(rdmaMode)
                .rdmaDev(rdmaDev)
                .rdmaPollUs(rdmaPollUs);
        try (TsdbClient javaClient = TsdbClient.connect(host, port);
             NativeTsdbClient natClient = NativeTsdbClient.connect(host, port, natOpts)) {
            javaClient.setCompression(compression);

            long wJava10 = javaClient.series("bench.ins.j10");
            long wNat10 = natClient.series("bench.ins.n10");
            long wJava100 = javaClient.series("bench.ins.j100");
            long wNat100 = natClient.series("bench.ins.n100");
            long wJava10k = javaClient.series("bench.ins.j10k");
            long wNat10k = natClient.series("bench.ins.n10k");

            long[] ts10 = seqTs(10);
            float[] v10 = seqVals(10);
            long[] ts100 = seqTs(100);
            float[] v100 = seqVals(100);
            long[] ts10k = seqTs(10_000);
            float[] v10k = seqVals(10_000);

            long[] singleId = {qSeries};
            long qWinStart = T0 + 50_000L * 1_000L;
            long qWinEnd100 = qWinStart + 100L * 1_000L;
            long qAggStart = T0;
            long qAggEnd = T0 + seedN * 1_000L;

            System.out.printf(Locale.ROOT,
                    "%n=== Head-to-Head Benchmark: Pure-Java TsdbClient vs Java FFM NativeTsdbClient ===%n");
            System.out.printf(Locale.ROOT,
                    "JVM=%s, transport=%s, compression=%d, pipe=%d, warmup=%dms, measure=%dms%n%n",
                    System.getProperty("java.version"), natClient.transportName(), compression, pipe, warmupMs,
                    measureMs);
            System.out.println("| Workload | Pure-Java TsdbClient | Java FFM NativeTsdbClient | Speedup |");
            System.out.println("|---|---:|---:|---:|");

            // 1. queryLatest (single-flight)
            runPair("queryLatest (1 series)", warmupMs, measureMs, 1,
                    i -> {
                        var r = javaClient.latest(singleId);
                        if (r.size() != 1)
                            throw new AssertionError();
                    },
                    i -> {
                        var r = natClient.queryLatest(qSeries);
                        if (r == null)
                            throw new AssertionError();
                    });

            // 2. queryPoints (100-pt window)
            runPair("queryPoints (100 pts)", warmupMs, measureMs, 1,
                    i -> {
                        Points p = javaClient.queryPoints(qSeries, qWinStart, qWinEnd100, Order.ASC, 0);
                        if (p.size() != 100)
                            throw new AssertionError("got " + p.size());
                    },
                    i -> {
                        Points p = natClient.queryPoints(qSeries, qWinStart, qWinEnd100, Order.ASC, 0);
                        if (p.size() != 100)
                            throw new AssertionError("got " + p.size());
                    });

            // 3. queryAgg (100k pts -> 100 buckets of 1000s)
            runPair("queryAgg (100k->100 bkts)", warmupMs, measureMs, 1,
                    i -> {
                        List<Bucket> b = javaClient.queryAgg(qSeries, qAggStart, qAggEnd, 1_000_000L);
                        if (b.isEmpty())
                            throw new AssertionError();
                    },
                    i -> {
                        List<Bucket> b = natClient.queryAgg(qSeries, qAggStart, qAggEnd, 1_000_000L);
                        if (b.isEmpty())
                            throw new AssertionError();
                    });

            // 4. insert 10 pts sync
            runPair("insert 10 pts (sync)", warmupMs, measureMs, 1,
                    i -> javaClient.insert(wJava10, ts10, v10),
                    i -> natClient.insert(wNat10, ts10, v10));

            // 5. insert 10 pts pipelined
            runPair("insert 10 pts (pipe=" + pipe + ")", warmupMs, measureMs, pipe,
                    i -> {
                        for (int k = 0; k < pipe; k++)
                            javaClient.insertAsync(wJava10, ts10, v10);
                        javaClient.await();
                    },
                    i -> {
                        for (int k = 0; k < pipe; k++)
                            natClient.insertAsync(wNat10, ts10, v10);
                        natClient.await();
                    });

            // 6. insert 100 pts sync
            runPair("insert 100 pts (sync)", warmupMs, measureMs, 1,
                    i -> javaClient.insert(wJava100, ts100, v100),
                    i -> natClient.insert(wNat100, ts100, v100));

            // 7. insert 100 pts pipelined
            runPair("insert 100 pts (pipe=" + pipe + ")", warmupMs, measureMs, pipe,
                    i -> {
                        for (int k = 0; k < pipe; k++)
                            javaClient.insertAsync(wJava100, ts100, v100);
                        javaClient.await();
                    },
                    i -> {
                        for (int k = 0; k < pipe; k++)
                            natClient.insertAsync(wNat100, ts100, v100);
                        natClient.await();
                    });

            // 8. insert 10,000 pts sync
            runPair("insert 10,000 pts (sync)", warmupMs, measureMs, 1,
                    i -> javaClient.insert(wJava10k, ts10k, v10k),
                    i -> natClient.insert(wNat10k, ts10k, v10k));

            // 9. insert 10,000 pts pipelined (pipe=8)
            int bulkPipe = Math.min(pipe, 8);
            runPair("insert 10,000 pts (pipe=" + bulkPipe + ")", warmupMs, measureMs, bulkPipe,
                    i -> {
                        for (int k = 0; k < bulkPipe; k++)
                            javaClient.insertAsync(wJava10k, ts10k, v10k);
                        javaClient.await();
                    },
                    i -> {
                        for (int k = 0; k < bulkPipe; k++)
                            natClient.insertAsync(wNat10k, ts10k, v10k);
                        natClient.await();
                    });
        }
    }

    private static void runPair(String name, long warmupMs, long measureMs, int opsPerCall, Op javaOp, Op natOp)
            throws Exception {
        Result j = measure(warmupMs, measureMs, opsPerCall, javaOp);
        Result n = measure(warmupMs, measureMs, opsPerCall, natOp);
        double speedup = n.opsPerSec() / j.opsPerSec();
        System.out.printf(Locale.ROOT,
                "| **%s** | %,.0f ops/s (%.1f / %.1f µs) | **%,.0f ops/s** (%.1f / %.1f µs) | **%.2f×** |%n",
                name, j.opsPerSec(), j.p50Us(), j.p99Us(), n.opsPerSec(), n.p50Us(), n.p99Us(), speedup);
    }

    private static Result measure(long warmupMs, long measureMs, int opsPerCall, Op op) throws Exception {
        long warmEnd = System.nanoTime() + warmupMs * 1_000_000L;
        long w = 0;
        while (System.nanoTime() < warmEnd)
            op.run(w++);

        int cap = 262_144;
        long[] lats = new long[cap];
        int samples = 0;
        long calls = 0;
        long start = System.nanoTime();
        long end = start + measureMs * 1_000_000L;
        long now = start;
        while (now < end) {
            long t0 = now;
            op.run(calls);
            now = System.nanoTime();
            if (samples < cap)
                lats[samples++] = now - t0;
            calls++;
        }
        double secs = (now - start) / 1e9;
        Arrays.sort(lats, 0, samples);
        double p50Us = samples > 0 ? lats[(int) (samples * 0.50)] / 1_000.0 : 0.0;
        double p99Us = samples > 0 ? lats[Math.min(samples - 1, (int) (samples * 0.99))] / 1_000.0 : 0.0;
        return new Result(calls * opsPerCall, secs, p50Us, p99Us);
    }

    private static long[] seqTs(int n) {
        long[] a = new long[n];
        for (int i = 0; i < n; i++)
            a[i] = T0 + i * 1_000L;
        return a;
    }

    private static float[] seqVals(int n) {
        float[] a = new float[n];
        for (int i = 0; i < n; i++)
            a[i] = (float) (i * 0.25 + 1.5);
        return a;
    }

    private static void deleteTree(Path root) {
        try (var stream = Files.walk(root)) {
            stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
