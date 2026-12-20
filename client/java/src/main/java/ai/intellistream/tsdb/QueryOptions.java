// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Objects;

/**
 * Options for bucketed aggregate, calendar group, bounds, and spread queries ({@code tsdb_query_opts}).
 *
 * <p>Immutable; each fluent method returns a modified copy.
 *
 * @param order oldest or newest bucket first
 * @param limit maximum number of buckets to return; {@code 0} for all
 * @param approximate allow finer or unaligned buckets over summarized ranges by counting whole summary intervals
 *     ({@code TSDB_QOPT_APPROXIMATE})
 */
public record QueryOptions(Order order, long limit, boolean approximate) {
    /** Bit flag matching {@code TSDB_QOPT_APPROXIMATE} in {@code include/tsdb.h}. */
    public static final int QOPT_APPROXIMATE = 1;

    private static final QueryOptions DEFAULTS = new QueryOptions(Order.ASC, 0L, false);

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

    /** Convenience constructor with {@code approximate = false}. */
    public QueryOptions(Order order, long limit) {
        this(order, limit, false);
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
        return new QueryOptions(o, limit, approximate);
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
        return new QueryOptions(order, n, approximate);
    }

    /**
     * Returns these options with {@code approximate} set to {@code true}.
     *
     * @return modified copy allowing approximate summarized buckets
     */
    public QueryOptions allowApproximate() {
        return new QueryOptions(order, limit, true);
    }

    /**
     * Returns these options with the given {@code approximate} flag.
     *
     * @param allow whether to allow finer or unaligned buckets over summarized ranges
     * @return modified copy
     */
    public QueryOptions approximate(boolean allow) {
        return new QueryOptions(order, limit, allow);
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
