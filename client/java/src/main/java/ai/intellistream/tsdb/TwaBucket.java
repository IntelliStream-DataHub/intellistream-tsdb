// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.time.Instant;

/**
 * One bucket of a time-weighted average ({@link TsdbClient#timeWeightedAverage} / {@link TsdbClient#queryTwa}):
 * every reading weighted by how long it held.
 *
 * @param start the bucket's start in ms since the epoch; for a single bucket, the query's start
 * @param twa {@code area / coveredMs}, NaN when nothing is covered
 * @param area the integral of the value over time, in value x ms
 * @param coveredMs the time covered by segments, in ms
 * @param count the known readings in the bucket (and in the query's range)
 */
public record TwaBucket(long start, double twa, double area, long coveredMs, long count) {
    /**
     * The start of this time window as an {@link Instant}.
     *
     * @return bucket start instant
     */
    public Instant windowStart() {
        return Instant.ofEpochMilli(start);
    }

    /**
     * The time-weighted average value ({@link Double#NaN} when no time in this window was covered).
     *
     * @return time-weighted average
     */
    public double average() {
        return twa;
    }

    /**
     * How much of this time window was covered by valid non-stale segments.
     *
     * @return covered duration
     */
    public Duration coveredDuration() {
        return Duration.ofMillis(coveredMs);
    }

    /**
     * Number of known (non-null) samples contributing to this window.
     *
     * @return sample count
     */
    public long sampleCount() {
        return count;
    }

    /**
     * Whether this window has a finite covered time-weighted average.
     *
     * @return {@code true} if covered duration is positive and average is not NaN
     */
    public boolean hasData() {
        return coveredMs > 0 && !Double.isNaN(twa);
    }
}
