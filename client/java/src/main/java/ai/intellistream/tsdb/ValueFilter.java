// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * A filter on the value: only the rows whose value lies in the range take part in a query, as if the others were not
 * in its range. A raw query returns the matching rows, an aggregate is that of the matching rows, and a bucket without
 * one is not returned. Both ends are inclusive; nulls and NaN values never match. Protocol version 18.
 *
 * <p>bool and state series can only be compared for equality: {@link #equalTo(long)} with 0 or 1 for a bool, or with a
 * state's code. A NaN end, or a range whose lower end lies above the upper one, is {@link Status#ERR_INVALID}.
 *
 * <pre>{@code
 * client.queryValues(id, start, end, QueryOptions.defaults().filter(ValueFilter.atLeast(80)));
 * }</pre>
 *
 * @param exact whether the ends are the longs {@code imin} and {@code imax} (past 2^53 a double cannot tell
 *     neighbouring longs apart), not the doubles {@code min} and {@code max}
 * @param min the smallest value that matches; negative infinity: no lower end
 * @param max the largest value that matches; positive infinity: no upper end
 * @param imin as {@code min} for an exact filter; {@link Long#MIN_VALUE}: no lower end
 * @param imax as {@code max} for an exact filter; {@link Long#MAX_VALUE}: no upper end
 */
public record ValueFilter(boolean exact, double min, double max, long imin, long imax) {
    /**
     * The values from {@code min} to {@code max}.
     *
     * @param min the smallest value that matches
     * @param max the largest value that matches
     * @return the filter
     */
    public static ValueFilter between(double min, double max) {
        return new ValueFilter(false, min, max, 0, 0);
    }

    /**
     * The values from {@code min} on.
     *
     * @param min the smallest value that matches
     * @return the filter
     */
    public static ValueFilter atLeast(double min) {
        return between(min, Double.POSITIVE_INFINITY);
    }

    /**
     * The values up to {@code max}.
     *
     * @param max the largest value that matches
     * @return the filter
     */
    public static ValueFilter atMost(double max) {
        return between(Double.NEGATIVE_INFINITY, max);
    }

    /**
     * The values from {@code min} to {@code max}, compared as longs.
     *
     * @param min the smallest value that matches
     * @param max the largest value that matches
     * @return the filter
     */
    public static ValueFilter betweenExact(long min, long max) {
        return new ValueFilter(true, 0, 0, min, max);
    }

    /**
     * One value, compared as a long: a counter's reading, 0 or 1 of a bool, the code of a state.
     *
     * @param value the value
     * @return the filter
     */
    public static ValueFilter equalTo(long value) {
        return betweenExact(value, value);
    }
}
