// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.QueryOptions;
import ai.intellistream.tsdb.QueryStats;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.SummaryPolicy;
import ai.intellistream.tsdb.SummaryRule;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end FFM tests for Phase D summary policies, rules, approximate queries, and stats. */
class NativeSummaryTest {
    private static final long T_OLD = 1_704_067_200_000L; /* 2024-01-01T00:00:00Z */
    private static final long IV = 300_000L; /* 5 minutes */

    @TempDir
    Path tmp;

    private static Path tsdbdBin() {
        Path p = Paths.get(System.getProperty("tsdbd", "../../build/tsdbd"));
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

    private Server startServer(Path dir) throws Exception {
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
                "--no-auth",
                "--workers", "2",
                "--exit-with-parent=" + ProcessHandle.current().pid()));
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
    void policyRulesApproxAndSummarizedError() throws Exception {
        try (Server srv = startServer(tmp.resolve("db"));
             NativeTsdbClient c = NativeTsdbClient.connect("127.0.0.1", srv.port())) {
            long s = c.seriesCreate("sum.ffm", ValueType.FLOAT64);
            long[] ts = new long[10];
            double[] vals = new double[10];
            for (int i = 0; i < 10; i++) {
                ts[i] = T_OLD + i * 60_000L;
                vals[i] = 30.0 + i;
            }
            c.insertSeriesValues(s, ts, Column.ofDoubles(vals));

            assertEquals(SummaryPolicy.disabled(), c.seriesSummary(s));

            SummaryPolicy pol = SummaryPolicy.of(SummaryPolicy.MIN_HORIZON_MS, IV);
            c.seriesSetSummary(s, pol);
            assertEquals(pol, c.seriesSummary(s));

            // Write below summary horizon returns TSDB_ERR_SUMMARIZED (-20)
            TsdbException sumEx = assertThrows(TsdbException.class, () ->
                    c.insertSeriesValues(s, new long[] {T_OLD + 123_000L}, Column.ofDoubles(new double[] {99.0})));
            assertEquals(Status.ERR_SUMMARIZED, sumEx.status());

            // Aligned query succeeds and populates summary stats
            List<Bucket> aligned = c.queryAgg(s, T_OLD, T_OLD + 2 * IV, IV);
            assertEquals(2, aligned.size());
            assertEquals(5, aligned.get(0).count());
            assertEquals(5, aligned.get(1).count());
            QueryStats qs = c.lastQueryStats();
            assertTrue((qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY) != 0);
            assertEquals(0, qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY_APPROX);
            assertEquals(10L, qs.rowsFromSummary());
            assertEquals(2L, qs.granulesFromSummary());

            // Finer query refused without approximate, succeeds with approximate
            assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                    c.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L)).status());
            QueryOptions approx = QueryOptions.defaults().allowApproximate();
            assertTrue(c.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L, approx).size() >= 2);
            QueryStats aqs = c.lastQueryStats();
            assertEquals(QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX,
                    aqs.lossyFlags() & (QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX));
            assertEquals(10L, aqs.rowsFromSummary());

            // Rules: add, list, auto-apply, drop
            long rid = c.summaryRuleAdd(0, SummaryRule.SEL_PREFIX, "ffm.sum.", pol, 0);
            assertTrue(rid > 0);
            List<SummaryRule> rules = c.summaryRuleList(0);
            assertEquals(1, rules.size());
            assertEquals(rid, rules.get(0).id());
            assertEquals("ffm.sum.", rules.get(0).pattern());
            assertEquals(pol, rules.get(0).policy());
            long sAuto = c.seriesCreate("ffm.sum.x", ValueType.FLOAT64);
            assertEquals(pol, c.seriesSummary(sAuto));
            c.summaryRuleDrop(0, rid);
            assertTrue(c.summaryRuleList(0).isEmpty());

            // Disable
            c.seriesSetSummary(s, SummaryPolicy.disabled());
            assertEquals(SummaryPolicy.disabled(), c.seriesSummary(s));
        }
    }
}
