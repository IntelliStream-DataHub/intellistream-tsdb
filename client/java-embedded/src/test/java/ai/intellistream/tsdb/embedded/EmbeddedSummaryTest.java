// SPDX-License-Identifier: AGPL-3.0-only
package ai.intellistream.tsdb.embedded;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Buckets;
import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.MultiOptions;
import ai.intellistream.tsdb.QueryOptions;
import ai.intellistream.tsdb.QueryStats;
import ai.intellistream.tsdb.SeriesResult;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.SummaryPolicy;
import ai.intellistream.tsdb.SummaryRule;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.TwaOptions;
import ai.intellistream.tsdb.ValueType;

import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Embedded binding tests for Phase D summary policies, rules, {@code TSDB_QOPT_APPROXIMATE}, and stats. */
class EmbeddedSummaryTest {
    private static final long T_OLD = 1_704_067_200_000L; /* 2024-01-01T00:00:00Z */
    private static final long IV = 300_000L; /* 5 minutes */

    @TempDir
    Path tmp;
    EmbeddedDb db;

    @BeforeEach
    void open() throws TsdbException {
        db = EmbeddedDb.open(tmp.resolve("db").toString(), new EmbeddedOptions().fsync(false).walSyncMs(-1));
    }

    @AfterEach
    void close() throws TsdbException {
        db.close();
        assertEquals(0, Native.OUTSTANDING.get(), "every array the library returned is freed");
    }

    @Test
    void policyRulesApproxAndSummarizedError() throws TsdbException {
        long s = db.seriesCreate("sum.emb", ValueType.FLOAT64);
        long[] ts = new long[10];
        double[] vals = new double[10];
        for (int i = 0; i < 10; i++) {
            ts[i] = T_OLD + i * 60_000L;
            vals[i] = 20.0 + i;
        }
        db.insertSeriesValues(s, ts, Column.ofDoubles(vals));

        assertEquals(SummaryPolicy.disabled(), db.seriesSummary(s));

        SummaryPolicy pol = SummaryPolicy.of(SummaryPolicy.MIN_HORIZON_MS, IV);
        db.seriesSetSummary(s, pol);
        assertEquals(pol, db.seriesSummary(s));

        // Write below summary horizon returns TSDB_ERR_SUMMARIZED (-20)
        TsdbException sumEx = assertThrows(TsdbException.class, () ->
                db.insertSeriesValues(s, new long[] {T_OLD + 123_000L}, Column.ofDoubles(new double[] {99.0})));
        assertEquals(Status.ERR_SUMMARIZED, sumEx.status());

        // Aligned query succeeds and populates summary stats
        List<Bucket> aligned = db.queryAgg(s, T_OLD, T_OLD + 2 * IV, IV);
        assertEquals(2, aligned.size());
        assertEquals(5, aligned.get(0).count());
        assertEquals(5, aligned.get(1).count());
        QueryStats qs = db.lastQueryStats();
        assertTrue((qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY) != 0);
        assertEquals(0, qs.lossyFlags() & QueryStats.LOSSY_F_SUMMARY_APPROX);
        assertEquals(10L, qs.rowsFromSummary());
        assertEquals(2L, qs.granulesFromSummary());

        // Finer query refused without approximate, succeeds with approximate
        assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                db.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L)).status());
        QueryOptions approx = QueryOptions.defaults().allowApproximate();
        assertTrue(db.queryAgg(s, T_OLD, T_OLD + 2 * IV, 60_000L, approx).size() >= 2);
        QueryStats aqs = db.lastQueryStats();
        assertEquals(QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX,
                aqs.lossyFlags() & (QueryStats.LOSSY_F_SUMMARY | QueryStats.LOSSY_F_SUMMARY_APPROX));
        assertEquals(10L, aqs.rowsFromSummary());

        // Bounds and spread
        long[] bounds = {T_OLD, T_OLD + 60_000L, T_OLD + 240_000L};
        assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                db.queryBounds(s, T_OLD, T_OLD + IV, bounds)).status());
        assertFalse(db.queryBounds(s, T_OLD, T_OLD + IV, bounds, approx).isEmpty());
        assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                db.querySpread(s, T_OLD, T_OLD + 2 * IV, 60_000L)).status());
        assertFalse(db.querySpread(s, T_OLD, T_OLD + 2 * IV, 60_000L, approx).isEmpty());

        // TWA
        assertEquals(Status.ERR_INVALID, assertThrows(TsdbException.class, () ->
                db.queryTwa(s, T_OLD, T_OLD + 2 * IV, 60_000L, TwaOptions.step())).status());
        assertFalse(db.queryTwa(s, T_OLD, T_OLD + 2 * IV, 60_000L, TwaOptions.step().allowApproximate()).isEmpty());
        assertTrue((db.lastQueryStats().lossyFlags() & QueryStats.LOSSY_F_SUMMARY_APPROX) != 0);

        // Multi buckets with approximate
        List<SeriesResult<List<Bucket>>> mr = db.queryBucketsMulti(
                new long[] {s}, T_OLD, T_OLD + 2 * IV, Buckets.every(60_000L), approx, MultiOptions.defaults());
        assertEquals(1, mr.size());
        assertEquals(0, mr.get(0).status());

        // Rules: add, list, auto-apply, drop
        long rid = db.summaryRuleAdd(0, SummaryRule.SEL_PREFIX, "emb.sum.", pol, 0);
        assertTrue(rid > 0);
        List<SummaryRule> rules = db.summaryRuleList(0);
        assertEquals(1, rules.size());
        assertEquals(rid, rules.get(0).id());
        assertEquals("emb.sum.", rules.get(0).pattern());
        assertEquals(pol, rules.get(0).policy());
        long sAuto = db.seriesCreate("emb.sum.v", ValueType.FLOAT64);
        assertEquals(pol, db.seriesSummary(sAuto));
        db.summaryRuleDrop(0, rid);
        assertTrue(db.summaryRuleList(0).isEmpty());

        // Disable
        db.seriesSetSummary(s, SummaryPolicy.disabled());
        assertEquals(SummaryPolicy.disabled(), db.seriesSummary(s));
    }
}
