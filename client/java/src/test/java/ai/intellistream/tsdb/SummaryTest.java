// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** End-to-end tests for Phase D age-based summary policy ops, rules, and {@link QueryOptions#approximate()}. */
class SummaryTest {
    private static final long T_OLD = 1_704_067_200_000L; /* 2024-01-01T00:00:00Z, well below 3d horizon */
    private static final long IV = 300_000L; /* 5 minutes */

    @TempDir
    Path tmp;

    @Test
    void policyRulesApproxAndSummarizedError() throws Exception {
        try (TsdbServer srv = TsdbServer.start(tmp.resolve("db"));
             TsdbClient c = TsdbClient.connect("127.0.0.1", srv.port)) {
            long s = c.seriesCreate("sum.java", ValueType.FLOAT64);
            long[] ts = new long[10];
            double[] vals = new double[10];
            for (int i = 0; i < 10; i++) {
                ts[i] = T_OLD + i * 60_000L;
                vals[i] = 10.0 + i;
            }
            c.insertSeriesValues(s, ts, Column.ofDoubles(vals));

            // Default disabled policy
            assertEquals(SummaryPolicy.disabled(), c.seriesSummary(s));
            assertFalse(c.seriesSummary(s).isEnabled());

            // SERIES_SUMMARY_SET / GET
            SummaryPolicy pol = SummaryPolicy.of(SummaryPolicy.MIN_HORIZON_MS, IV);
            assertTrue(pol.isEnabled());
            c.seriesSetSummary(s, pol);
            assertEquals(pol, c.seriesSummary(s));

            // Write below summary horizon -> ERR_SUMMARIZED (-20)
            TsdbException sumEx = assertThrows(TsdbException.class, () ->
                    c.insertSeriesValues(s, new long[] {T_OLD + 123_000L}, Column.ofDoubles(new double[] {99.0})));
            assertEquals(Status.ERR_SUMMARIZED, sumEx.status());

            // Aligned QUERY_BUCKETS succeeds and populates summary counters in LAST_STATS
            List<Bucket> aligned = c.queryAgg(s, T_OLD, T_OLD + 2 * IV, IV);
            assertEquals(2, aligned.size());
            assertEquals(5, aligned.get(0).count());
            assertEquals(5, aligned.get(1).count());
            QueryStats qs = c.lastQueryStats();
            assertTrue((qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY) != 0);
            assertEquals(0, qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY_APPROX);
            assertEquals(10L, qs.rowsFromSummary());
            assertEquals(2L, qs.granulesFromSummary());

            // Finer QUERY_BUCKETS refused without approximate
            TsdbException invAgg = assertThrows(TsdbException.class, () ->
                    c.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L));
            assertEquals(Status.ERR_INVALID, invAgg.status());

            // Finer QUERY_BUCKETS succeeds WITH approximate and sets both flags
            QueryOptions approx = QueryOptions.defaults().allowApproximate();
            assertTrue(approx.approximate());
            assertEquals(QueryOptions.QOPT_APPROXIMATE, approx.flags());
            List<Bucket> approxBuckets = c.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L, approx);
            assertTrue(approxBuckets.size() >= 2);
            QueryStats aqs = c.lastQueryStats();
            assertEquals(QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX,
                    aqs.lossyFlags() & (QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX));
            assertEquals(10L, aqs.rowsFromSummary());

            // QUERY_BOUNDS: refused unaligned, succeeds with approximate
            long[] bounds = {T_OLD, T_OLD + 60_000L, T_OLD + 240_000L};
            assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                    c.queryBounds(s, T_OLD, T_OLD + IV, bounds)).status());
            assertFalse(c.queryBounds(s, T_OLD, T_OLD + IV, bounds, approx).isEmpty());

            // QUERY_SPREAD: refused finer without approximate, succeeds with approximate
            assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                    c.querySpread(s, T_OLD, T_OLD + 2 * IV, 60_000L)).status());
            assertFalse(c.querySpread(s, T_OLD, T_OLD + 2 * IV, 60_000L, approx).isEmpty());

            // QUERY_TWA: refused finer without approximate, succeeds with approximate
            TwaOptions twStrict = TwaOptions.step();
            TwaOptions twApprox = TwaOptions.step().allowApproximate();
            assertFalse(twStrict.approximate());
            assertTrue(twApprox.approximate());
            assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                    c.queryTwa(s, T_OLD, T_OLD + 2 * IV, 60_000L, twStrict)).status());
            assertFalse(c.queryTwa(s, T_OLD, T_OLD + 2 * IV, 60_000L, twApprox).isEmpty());
            assertTrue((c.lastQueryStats().lossyFlags() & QueryStats.LOSSY_F_SUMMARY_APPROX) != 0);

            // QUERY_MULTI: buckets, spread, TWA with approximate
            List<SeriesResult<List<Bucket>>> mr = c.queryBucketsMulti(
                    new long[] {s}, T_OLD, T_OLD + 2 * IV, Buckets.every(60_000L), approx, MultiOptions.defaults());
            assertEquals(1, mr.size());
            assertEquals(0, mr.get(0).status());
            assertFalse(mr.get(0).get().isEmpty());

            List<SeriesResult<List<SpreadBucket>>> smr = c.querySpreadMulti(
                    new long[] {s}, T_OLD, T_OLD + 2 * IV, Buckets.every(60_000L), approx, MultiOptions.defaults());
            assertEquals(1, smr.size());
            assertEquals(0, smr.get(0).status());

            List<SeriesResult<List<TwaBucket>>> tmr = c.queryTwaMulti(
                    new long[] {s}, T_OLD, T_OLD + 2 * IV, Buckets.every(60_000L), twApprox, MultiOptions.defaults());
            assertEquals(1, tmr.size());
            assertEquals(0, tmr.get(0).status());

            // SUMMARY_RULE_ADD / LIST / auto-apply / DROP
            long rid = c.summaryRuleAdd(0, SummaryRule.SEL_PREFIX, "auto.sum.", pol, 0);
            assertTrue(rid > 0);
            List<SummaryRule> rules = c.summaryRuleList(0);
            assertEquals(1, rules.size());
            assertEquals(rid, rules.get(0).id());
            assertEquals(0, rules.get(0).volume());
            assertEquals(SummaryRule.SEL_PREFIX, rules.get(0).selKind());
            assertEquals("auto.sum.", rules.get(0).pattern());
            assertEquals("prefix:auto.sum.", rules.get(0).selector());
            assertEquals(pol, rules.get(0).policy());
            assertFalse(rules.get(0).existing());

            long sAuto = c.seriesCreate("auto.sum.temp", ValueType.FLOAT64);
            assertEquals(pol, c.seriesSummary(sAuto));

            c.summaryRuleDrop(0, rid);
            assertTrue(c.summaryRuleList(0).isEmpty());

            // Disable policy on s
            c.seriesSetSummary(s, SummaryPolicy.disabled());
            assertEquals(SummaryPolicy.disabled(), c.seriesSummary(s));
        }
    }
}
