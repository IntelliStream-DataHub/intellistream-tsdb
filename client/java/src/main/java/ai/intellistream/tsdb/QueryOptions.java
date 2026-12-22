// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Objects;

/**
 * Options for row, LTTB, bucketed aggregate, calendar group, bounds, spread and first/last queries
 * ({@code tsdb_query_opts}).
 *
 * <p>Immutable; each fluent method returns a modified copy.
 *
 * @param order oldest or newest bucket first
 * @param limit maximum number of buckets to return; {@code 0} for all
 * @param approximate allow finer or unaligned buckets over summarized ranges by counting whole summary intervals
 *     ({@code TSDB_QOPT_APPROXIMATE}); row and LTTB queries ignore it
 * @param filter only the rows whose value it matches take part (protocol version 18), or {@code null} for every row
 */
public record QueryOptions(Order order, long limit, boolean approximate, ValueFilter filter) {
    /** Bit flag matching {@code TSDB_QOPT_APPROXIMATE} in {@code include/tsdb.h}. */
    public static final int QOPT_APPROXIMATE = 1;

    private static final QueryOptions DEFAULTS = new QueryOptions(Order.ASC, 0L, false, null);

    /**
     * Checks the options.
     *
     * @throws NullPointerException if {@code order} is null
     * @throws IllegalArgumentException if {@code limit} is negative
     */
    public QueryOptions {
        Objects.requireNonNull(order, "order");
        if (limit < 0)
            throw new IllegalArgumentException("negative limit");
    }

    /** Convenience constructor with {@code approximate = false} and no filter. */
    public QueryOptions(Order order, long limit) {
        this(order, limit, false, null);
    }

    /** Convenience constructor without a filter. */
    public QueryOptions(Order order, long limit, boolean approximate) {
        this(order, limit, approximate, null);
    }

    /**
     * Default query options: ascending order, no limit, exact alignment required.
     *
     * @return the default options
     */
    public static QueryOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Returns these options with the given sort order.
     *
     * @param o oldest or newest bucket first
     * @return modified copy
     */
    public QueryOptions order(Order o) {
        return new QueryOptions(o, limit, approximate, filter);
    }

    /**
     * Returns these options with ascending order ({@link Order#ASC}).
     *
     * @return modified copy
     */
    public QueryOptions oldestFirst() {
        return order(Order.ASC);
    }

    /**
     * Returns these options with descending order ({@link Order#DESC}).
     *
     * @return modified copy
     */
    public QueryOptions newestFirst() {
        return order(Order.DESC);
    }

    /**
     * Returns these options with the given bucket limit ({@code 0} for all).
     *
     * @param n maximum buckets to return
     * @return modified copy
     */
    public QueryOptions limit(long n) {
        return new QueryOptions(order, n, approximate, filter);
    }

    /**
     * Returns these options with {@code approximate} set to {@code true}.
     *
     * @return modified copy allowing approximate summarized buckets
     */
    public QueryOptions allowApproximate() {
        return new QueryOptions(order, limit, true, filter);
    }

    /**
     * Returns these options with the given {@code approximate} flag.
     *
     * @param allow whether to allow finer or unaligned buckets over summarized ranges
     * @return modified copy
     */
    public QueryOptions approximate(boolean allow) {
        return new QueryOptions(order, limit, allow, filter);
    }

    /**
     * Returns these options with the given filter on the value.
     *
     * @param f the filter, or {@code null} for every row
     * @return modified copy
     */
    public QueryOptions filter(ValueFilter f) {
        return new QueryOptions(order, limit, approximate, f);
    }

    /**
     * Returns the C {@code tsdb_query_opts.flags} bitmask ({@link #QOPT_APPROXIMATE} or {@code 0}).
     *
     * @return flags bitmask
     */
    public int flags() {
        return approximate ? QOPT_APPROXIMATE : 0;
    }
}
