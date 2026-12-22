// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.util.Objects;

/**
 * Options of {@link TsdbClient#queryResample}. Immutable; each fluent method returns a modified copy.
 *
 * @param method how a value is made from the readings around its time
 * @param maxGapMs readings further apart than this are not joined: the times between them are null (for
 *     {@link ResampleMethod#PREVIOUS} and {@link ResampleMethod#NEAREST} the distance from the time to its reading);
 *     0: any distance
 * @param order oldest or newest time first
 * @param limit the most times to return, nulls included; 0 for all
 * @param approximate whether the first and last rows of summarized intervals may stand for their readings
 */
public record ResampleOptions(ResampleMethod method, long maxGapMs, Order order, long limit, boolean approximate) {
    /**
     * Checks the options.
     *
     * @throws NullPointerException if {@code method} or {@code order} is null
     * @throws IllegalArgumentException if {@code maxGapMs} or {@code limit} is negative
     */
    public ResampleOptions {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(order, "order");
        if (maxGapMs < 0)
            throw new IllegalArgumentException("negative maxGapMs");
        if (limit < 0)
            throw new IllegalArgumentException("negative limit");
    }

    /**
     * Options with the given method: any gap, oldest first, no limit.
     *
     * @param method how a value is made
     * @return the options
     */
    public static ResampleOptions of(ResampleMethod method) {
        return new ResampleOptions(method, 0, Order.ASC, 0, false);
    }

    /**
     * The last reading holds until the next one.
     *
     * @return the options
     */
    public static ResampleOptions previous() {
        return of(ResampleMethod.PREVIOUS);
    }

    /**
     * Straight lines between the readings.
     *
     * @return the options
     */
    public static ResampleOptions linear() {
        return of(ResampleMethod.LINEAR);
    }

    /**
     * These options with another longest gap.
     *
     * @param ms the longest gap in ms; 0: any distance
     * @return modified copy
     */
    public ResampleOptions maxGapMs(long ms) {
        return new ResampleOptions(method, ms, order, limit, approximate);
    }

    /**
     * These options with another longest gap.
     *
     * @param gap the longest gap; {@link Duration#ZERO}: any distance
     * @return modified copy
     */
    public ResampleOptions maxGap(Duration gap) {
        return maxGapMs(gap.isZero() ? 0 : gap.isNegative() ? -1 : Math.max(1, gap.toMillis()));
    }

    /**
     * These options in another order.
     *
     * @param o oldest or newest time first
     * @return modified copy
     */
    public ResampleOptions order(Order o) {
        return new ResampleOptions(method, maxGapMs, o, limit, approximate);
    }

    /**
     * These options with another limit.
     *
     * @param n the most times to return; 0 for all
     * @return modified copy
     */
    public ResampleOptions limit(long n) {
        return new ResampleOptions(method, maxGapMs, order, n, approximate);
    }

    /**
     * These options with the given {@code approximate} flag.
     *
     * @param allow whether summarized intervals may be read
     * @return modified copy
     */
    public ResampleOptions approximate(boolean allow) {
        return new ResampleOptions(method, maxGapMs, order, limit, allow);
    }
}
