// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Per-series age-based summary policy ({@code tsdb_summary_policy}).
 *
 * <p>Rows older than {@code now - summarizeAfterMs} are rolled up into canonical summary granules at
 * {@code intervalMs} granularity. Both fields are {@code 0} when summarization is disabled.
 *
 * @param summarizeAfterMs horizon age in ms ({@code 0} = disabled; else {@code >= MIN_HORIZON_MS} and
 *     {@code >= intervalMs})
 * @param intervalMs rollup interval in ms ({@code 0} when disabled; else {@code MIN_INTERVAL_MS..MAX_INTERVAL_MS},
 *     dividing {@code 86_400_000} and the volume's {@code partition_ms})
 */
public record SummaryPolicy(long summarizeAfterMs, long intervalMs) {
    /** Minimum allowed summarization horizon in ms (3 days). */
    public static final long MIN_HORIZON_MS = 3L * 86_400_000L;
    /** Minimum allowed summary interval in ms (1 minute). */
    public static final long MIN_INTERVAL_MS = 60_000L;
    /** Maximum allowed summary interval in ms (1 day UTC). */
    public static final long MAX_INTERVAL_MS = 86_400_000L;

    private static final SummaryPolicy DISABLED = new SummaryPolicy(0L, 0L);

    /**
     * Returns a policy that disables summarization.
     *
     * @return {@code SummaryPolicy(0, 0)}
     */
    public static SummaryPolicy disabled() {
        return DISABLED;
    }

    /**
     * Creates a summary policy with the given horizon and interval in milliseconds.
     *
     * @param summarizeAfterMs age in ms after which rows are summarized
     * @param intervalMs rollup bucket width in ms
     * @return the summary policy
     */
    public static SummaryPolicy of(long summarizeAfterMs, long intervalMs) {
        return new SummaryPolicy(summarizeAfterMs, intervalMs);
    }

    /**
     * Returns whether summarization is enabled.
     *
     * @return {@code true} if either field is non-zero
     */
    public boolean isEnabled() {
        return summarizeAfterMs != 0L || intervalMs != 0L;
    }
}
