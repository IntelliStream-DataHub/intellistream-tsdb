// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.util.Objects;

/**
 * Options of the time-weighted average queries: the method, the longest gap a segment may span, the order and the
 * most buckets to return. Immutable; each method returns a changed copy.
 *
 * <pre>{@code
 * TwaOptions o = TwaOptions.linear()
 *         .ignoreGapsLongerThan(Duration.ofMinutes(10))
 *         .newestFirst()
 *         .limit(10);
 * }</pre>
 *
 * @param method step or linear
 * @param maxGapMs a segment longer than this covers nothing (the value is stale); 0 for no limit
 * @param order oldest or newest bucket first
 * @param limit the most buckets to return; 0 for all
 * @param approximate allow finer or unaligned buckets over summarized ranges by counting whole summary intervals
 *     ({@code TSDB_QOPT_APPROXIMATE})
 */
public record TwaOptions(TwaMethod method, long maxGapMs, Order order, long limit, boolean approximate) {
    /** Convenience constructor with {@code approximate = false}. */
    public TwaOptions(TwaMethod method, long maxGapMs, Order order, long limit) {
        this(method, maxGapMs, order, limit, false);
    }
    /**
     * Checks the options.
     *
     * @throws IllegalArgumentException for a negative gap or limit
     */
    public TwaOptions {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(order, "order");
        if (maxGapMs < 0)
            throw new IllegalArgumentException("negative maxGapMs");
        if (limit < 0)
            throw new IllegalArgumentException("negative limit");
    }

    /**
     * Step: each value holds until the next reading.
     *
     * @return step, no gap limit, oldest first, every bucket
     */
    public static TwaOptions step() {
        return new TwaOptions(TwaMethod.STEP, 0, Order.ASC, 0, false);
    }

    /**
     * Linear: the value runs on a straight line from one reading to the next.
     *
     * @return linear, no gap limit, oldest first, every bucket
     */
    public static TwaOptions linear() {
        return new TwaOptions(TwaMethod.LINEAR, 0, Order.ASC, 0, false);
    }

    /**
     * Limits the gap a segment may span; a longer segment covers nothing (the value is stale).
     *
     * @param ms the longest gap between readings a segment may span; 0 for no limit
     * @return these options with that gap
     */
    public TwaOptions maxGap(long ms) {
        return new TwaOptions(method, ms, order, limit, approximate);
    }

    /**
     * Limits the gap a segment may span using a {@link Duration}; {@link Duration#ZERO} means no limit.
     *
     * @param maxGap the longest gap between readings a segment may span
     * @return these options with that gap
     */
    public TwaOptions maxGap(Duration maxGap) {
        Objects.requireNonNull(maxGap, "maxGap");
        if (maxGap.isNegative())
            throw new IllegalArgumentException("negative maxGap");
        long ms = maxGap.isZero() ? 0L : Math.max(1L, maxGap.toMillis());
        return new TwaOptions(method, ms, order, limit, approximate);
    }

    /**
     * Readable alias for {@link #maxGap(Duration)}: gaps longer than {@code maxGap} are treated as stale and
     * excluded from the average.
     *
     * @param maxGap maximum allowed gap between consecutive readings
     * @return these options with that gap
     */
    public TwaOptions ignoreGapsLongerThan(Duration maxGap) {
        return maxGap(maxGap);
    }

    /**
     * Returns the configured maximum gap as a {@link Duration} ({@link Duration#ZERO} means no limit).
     *
     * @return configured maximum gap
     */
    public Duration maxGapDuration() {
        return Duration.ofMillis(maxGapMs);
    }

    /**
     * The order of the buckets.
     *
     * @param o oldest or newest bucket first
     * @return these options in that order
     */
    public TwaOptions order(Order o) {
        return new TwaOptions(method, maxGapMs, o, limit, approximate);
    }

    /**
     * Return buckets oldest first ({@link Order#ASC}).
     *
     * @return these options ordered oldest first
     */
    public TwaOptions oldestFirst() {
        return order(Order.ASC);
    }

    /**
     * Return buckets newest first ({@link Order#DESC}).
     *
     * @return these options ordered newest first
     */
    public TwaOptions newestFirst() {
        return order(Order.DESC);
    }

    /**
     * Limits the number of buckets returned, counted in {@link #order(Order) order}.
     *
     * @param n the most buckets to return; 0 for all
     * @return these options with that limit
     */
    public TwaOptions limit(long n) {
        return new TwaOptions(method, maxGapMs, order, n, approximate);
    }

    /**
     * Allow finer or unaligned buckets over summarized ranges by counting whole summary intervals.
     *
     * @return these options with {@code approximate = true}
     */
    public TwaOptions allowApproximate() {
        return new TwaOptions(method, maxGapMs, order, limit, true);
    }

    /**
     * Sets whether finer or unaligned buckets are allowed over summarized ranges.
     *
     * @param allow whether to allow approximate summarized buckets
     * @return these options with that flag
     */
    public TwaOptions approximate(boolean allow) {
        return new TwaOptions(method, maxGapMs, order, limit, allow);
    }
}
