// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * What the server did for a query ({@code tsdb_query_stats}), from {@link TsdbClient#lastQueryStats()}. Every
 * count is an unsigned 64-bit integer on the wire.
 *
 * @param elapsedS how long the query ran on the server, in seconds
 * @param rows rows covered: {@code rowsDecoded + rowsFromStats + memtableRows}
 * @param rowsDecoded rows decompressed (whole granules)
 * @param rowsFromStats rows answered from granule statistics, without decoding
 * @param memtableRows rows read from memtables (not yet in parts)
 * @param bytes uncompressed size of the rows covered (timestamp and value)
 * @param bytesRead compressed bytes of the granules decoded
 * @param parts parts with rows of the series in the range
 * @param granules their granules in the range
 * @param granulesFromStats granules answered from their index entry
 * @param resultRows rows, or buckets, returned
 * @param maxAbsError upper bound on absolute error across any absolute-error lossy rows in the answer (0.0 if none)
 * @param maxRelError upper bound on relative error across any relative-error lossy rows in the answer (0.0 if none)
 * @param lossyFlags bitmask of {@link LossyConfig#F_ABS}, {@link LossyConfig#F_REL},
 *     {@link LossyConfig#F_DEADBAND}, {@link LossyConfig#F_SWINGDOOR}, {@link #LOSSY_F_SUMMARY}, and
 *     {@link #LOSSY_F_SUMMARY_APPROX} (0 when exact)
 * @param rowsFromSummary rows represented by summary granules (canonical or physical {@code GT_SUMMARY})
 * @param granulesFromSummary summary granules read (canonical or physical {@code GT_SUMMARY})
 */
public record QueryStats(double elapsedS, long rows, long rowsDecoded, long rowsFromStats, long memtableRows,
                         long bytes, long bytesRead, long parts, long granules, long granulesFromStats,
                         long resultRows, double maxAbsError, double maxRelError, int lossyFlags,
                         long rowsFromSummary, long granulesFromSummary) {
    /** {@code lossyFlags} bit set when the query read canonical or physical {@code GT_SUMMARY} data. */
    public static final int LOSSY_F_SUMMARY = LossyConfig.F_SUMMARY;
    /** {@code lossyFlags} bit set when {@link QueryOptions#approximate()} counted a summary interval whole. */
    public static final int LOSSY_F_SUMMARY_APPROX = LossyConfig.F_SUMMARY_APPROX;

    /** Convenience constructor for exact (lossless) query statistics. */
    public QueryStats(double elapsedS, long rows, long rowsDecoded, long rowsFromStats, long memtableRows,
                      long bytes, long bytesRead, long parts, long granules, long granulesFromStats,
                      long resultRows) {
        this(elapsedS, rows, rowsDecoded, rowsFromStats, memtableRows, bytes, bytesRead, parts, granules,
                granulesFromStats, resultRows, 0.0, 0.0, 0, 0L, 0L);
    }

    /** Convenience constructor omitting summary counters. */
    public QueryStats(double elapsedS, long rows, long rowsDecoded, long rowsFromStats, long memtableRows,
                      long bytes, long bytesRead, long parts, long granules, long granulesFromStats,
                      long resultRows, double maxAbsError, double maxRelError, int lossyFlags) {
        this(elapsedS, rows, rowsDecoded, rowsFromStats, memtableRows, bytes, bytesRead, parts, granules,
                granulesFromStats, resultRows, maxAbsError, maxRelError, lossyFlags, 0L, 0L);
    }

    /** True if any lossy series contributed approximate values to the query answer. */
    public boolean isLossy() {
        return lossyFlags != 0;
    }

    /**
     * Returns a plain-language warning when the query span covers a declared deadband or swinging-door filter,
     * advising callers to use TWA instead of counts, sums, or plain means; {@code null} otherwise.
     *
     * @return warning text, or {@code null} if no declared filter applies
     */
    public String lossyWarning() {
        boolean db = (lossyFlags & LossyConfig.F_DEADBAND) != 0;
        boolean sd = (lossyFlags & LossyConfig.F_SWINGDOOR) != 0;
        if (!db && !sd)
            return null;
        String kind = db && sd ? "deadband/swinging door" : (db ? "deadband" : "swinging door");
        return "rows filtered (" + kind + " ±" + maxAbsError
                + "): counts, sums and plain means count kept rows only; use the TWA";
    }
}
