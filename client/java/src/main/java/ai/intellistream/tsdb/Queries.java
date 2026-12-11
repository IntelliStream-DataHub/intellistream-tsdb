// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Self-describing fluent query builders for {@link TsdbClient} and {@link TsdbClusterClient}.
 *
 * <pre>{@code
 * List<TwaBucket> hourly = client.timeWeightedAverage(flow)
 *         .between(start, end)
 *         .every(Duration.ofHours(1))
 *         .interpolateLinearly()
 *         .ignoreGapsLongerThan(Duration.ofMinutes(10))
 *         .execute();
 * for (TwaBucket b : hourly) {
 *     System.out.printf("%s avg=%.2f covered=%s samples=%d%n",
 *             b.windowStart(), b.average(), b.coveredDuration(), b.sampleCount());
 * }
 * }</pre>
 */
public final class Queries {
    private Queries() {
    }

    private enum WindowKind {
        FIXED_INTERVAL,
        CALENDAR_GROUP,
        EXPLICIT_BOUNDS
    }

    private static long requireNonNegativeMillis(Duration d, String name) {
        Objects.requireNonNull(d, name);
        if (d.isNegative())
            throw new IllegalArgumentException(name + " must not be negative");
        if (d.isZero())
            return 0L;
        long ms = d.toMillis();
        return ms == 0L ? 1L : ms;
    }

    private static long[] toEpochMillis(Instant[] bounds) {
        Objects.requireNonNull(bounds, "bounds");
        long[] ms = new long[bounds.length];
        for (int i = 0; i < bounds.length; i++) {
            Objects.requireNonNull(bounds[i], "bounds[" + i + "]");
            ms[i] = bounds[i].toEpochMilli();
        }
        return ms;
    }

    /** Fluent builder for time-weighted average (TWA) queries. */
    public static final class TimeWeightedAverageQuery {
        private final TsdbClient client;
        private final TsdbClusterClient cluster;
        private final long series;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private WindowKind windowKind = WindowKind.FIXED_INTERVAL;
        private long intervalMs = 0;
        private Group calendarGroup;
        private long[] explicitBounds;
        private TwaMethod method = TwaMethod.STEP;
        private long maxGapMs = 0;
        private Order order = Order.ASC;
        private long limit = 0;

        TimeWeightedAverageQuery(TsdbClient client, long series) {
            this.client = Objects.requireNonNull(client, "client");
            this.cluster = null;
            this.series = series;
        }

        TimeWeightedAverageQuery(TsdbClusterClient cluster, long series) {
            this.client = null;
            this.cluster = Objects.requireNonNull(cluster, "cluster");
            this.series = series;
        }

        /**
         * Query samples in the half-open time range {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public TimeWeightedAverageQuery between(Instant start, Instant end) {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            this.startMs = start.toEpochMilli();
            this.endMs = end.toEpochMilli();
            return this;
        }

        /**
         * Query samples in the half-open time range {@code [startMs, endMs)} (epoch ms).
         *
         * @param startMs inclusive start ms
         * @param endMs exclusive end ms
         * @return this builder
         */
        public TimeWeightedAverageQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history of the series.
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Compute one bucket per fixed {@code interval}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public TimeWeightedAverageQuery every(Duration interval) {
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = requireNonNegativeMillis(interval, "interval");
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Readable alias for {@link #every(Duration)}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public TimeWeightedAverageQuery window(Duration interval) {
            return every(interval);
        }

        /**
         * Compute one bucket per fixed {@code intervalMs} milliseconds ({@code 0} for a single bucket).
         *
         * @param intervalMs bucket width in ms
         * @return this builder
         */
        public TimeWeightedAverageQuery everyMs(long intervalMs) {
            if (intervalMs < 0)
                throw new IllegalArgumentException("intervalMs must not be negative");
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = intervalMs;
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Compute a single bucket across the entire time range.
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery singleBucket() {
            return everyMs(0);
        }

        /**
         * Bucket by calendar periods.
         *
         * @param group calendar grouping
         * @return this builder
         */
        public TimeWeightedAverageQuery byCalendar(Group group) {
            this.windowKind = WindowKind.CALENDAR_GROUP;
            this.calendarGroup = Objects.requireNonNull(group, "group");
            this.intervalMs = 0;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
         *
         * @param bounds bucket start timestamps
         * @return this builder
         */
        public TimeWeightedAverageQuery atBounds(long... bounds) {
            this.windowKind = WindowKind.EXPLICIT_BOUNDS;
            this.explicitBounds = Objects.requireNonNull(bounds, "bounds");
            this.calendarGroup = null;
            this.intervalMs = 0;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing {@link Instant} boundaries.
         *
         * @param bounds bucket start instants
         * @return this builder
         */
        public TimeWeightedAverageQuery atBounds(Instant... bounds) {
            return atBounds(toEpochMillis(bounds));
        }

        /**
         * Use linear interpolation between consecutive readings.
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery interpolateLinearly() {
            this.method = TwaMethod.LINEAR;
            return this;
        }

        /**
         * Hold each reading constant until the next reading (step / zero-order hold).
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery stepForward() {
            this.method = TwaMethod.STEP;
            return this;
        }

        /**
         * Ignore gaps between consecutive readings longer than {@code maxGap}.
         *
         * @param maxGap maximum allowed gap
         * @return this builder
         */
        public TimeWeightedAverageQuery ignoreGapsLongerThan(Duration maxGap) {
            this.maxGapMs = requireNonNegativeMillis(maxGap, "maxGap");
            return this;
        }

        /**
         * Alias for {@link #ignoreGapsLongerThan(Duration)}.
         *
         * @param maxGap maximum allowed gap
         * @return this builder
         */
        public TimeWeightedAverageQuery maxGap(Duration maxGap) {
            return ignoreGapsLongerThan(maxGap);
        }

        /**
         * Allow segments of any length without marking gaps stale.
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery noGapLimit() {
            this.maxGapMs = 0;
            return this;
        }

        /**
         * Return buckets oldest first ({@link Order#ASC}).
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return buckets newest first ({@link Order#DESC}).
         *
         * @return this builder
         */
        public TimeWeightedAverageQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Explicit bucket ordering.
         *
         * @param order sort order
         * @return this builder
         */
        public TimeWeightedAverageQuery order(Order order) {
            this.order = Objects.requireNonNull(order, "order");
            return this;
        }

        /**
         * Limit the number of buckets returned ({@code 0} for all).
         *
         * @param maxBuckets maximum buckets
         * @return this builder
         */
        public TimeWeightedAverageQuery limit(long maxBuckets) {
            if (maxBuckets < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxBuckets;
            return this;
        }

        /**
         * Execute the time-weighted average query.
         *
         * @return list of time-weighted average buckets
         * @throws TsdbException on server or transport error
         */
        public List<TwaBucket> execute() throws TsdbException {
            TwaOptions opts = new TwaOptions(method, maxGapMs, order, limit);
            return switch (windowKind) {
                case FIXED_INTERVAL -> client != null
                        ? client.queryTwa(series, startMs, endMs, intervalMs, opts)
                        : cluster.queryTwa(series, startMs, endMs, intervalMs, opts);
                case CALENDAR_GROUP -> client != null
                        ? client.queryTwaGroup(series, startMs, endMs, calendarGroup, opts)
                        : cluster.queryTwaGroup(series, startMs, endMs, calendarGroup, opts);
                case EXPLICIT_BOUNDS -> client != null
                        ? client.queryTwaBounds(series, startMs, endMs, explicitBounds, opts)
                        : cluster.queryTwaBounds(series, startMs, endMs, explicitBounds, opts);
            };
        }
    }

    /** Fluent builder for aggregate (count/sum/min/max/average) queries. */
    public static final class AggregateQuery {
        private final TsdbClient client;
        private final TsdbClusterClient cluster;
        private final long series;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private WindowKind windowKind = WindowKind.FIXED_INTERVAL;
        private long intervalMs = 0;
        private Group calendarGroup;
        private long[] explicitBounds;
        private Order order = Order.ASC;
        private long limit = 0;

        AggregateQuery(TsdbClient client, long series) {
            this.client = Objects.requireNonNull(client, "client");
            this.cluster = null;
            this.series = series;
        }

        AggregateQuery(TsdbClusterClient cluster, long series) {
            this.client = null;
            this.cluster = Objects.requireNonNull(cluster, "cluster");
            this.series = series;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public AggregateQuery between(Instant start, Instant end) {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            this.startMs = start.toEpochMilli();
            this.endMs = end.toEpochMilli();
            return this;
        }

        /**
         * Query samples in {@code [startMs, endMs)} (epoch ms).
         *
         * @param startMs inclusive start ms
         * @param endMs exclusive end ms
         * @return this builder
         */
        public AggregateQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history of the series.
         *
         * @return this builder
         */
        public AggregateQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Compute one bucket per fixed {@code interval}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public AggregateQuery every(Duration interval) {
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = requireNonNegativeMillis(interval, "interval");
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Readable alias for {@link #every(Duration)}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public AggregateQuery window(Duration interval) {
            return every(interval);
        }

        /**
         * Compute one bucket per fixed {@code intervalMs} milliseconds ({@code 0} for one bucket).
         *
         * @param intervalMs bucket width in ms
         * @return this builder
         */
        public AggregateQuery everyMs(long intervalMs) {
            if (intervalMs < 0)
                throw new IllegalArgumentException("intervalMs must not be negative");
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = intervalMs;
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Compute a single bucket across the entire time range.
         *
         * @return this builder
         */
        public AggregateQuery singleBucket() {
            return everyMs(0);
        }

        /**
         * Bucket by calendar periods.
         *
         * @param group calendar grouping
         * @return this builder
         */
        public AggregateQuery byCalendar(Group group) {
            this.windowKind = WindowKind.CALENDAR_GROUP;
            this.calendarGroup = Objects.requireNonNull(group, "group");
            this.intervalMs = 0;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
         *
         * @param bounds bucket start timestamps
         * @return this builder
         */
        public AggregateQuery atBounds(long... bounds) {
            this.windowKind = WindowKind.EXPLICIT_BOUNDS;
            this.explicitBounds = Objects.requireNonNull(bounds, "bounds");
            this.calendarGroup = null;
            this.intervalMs = 0;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing {@link Instant} boundaries.
         *
         * @param bounds bucket start instants
         * @return this builder
         */
        public AggregateQuery atBounds(Instant... bounds) {
            return atBounds(toEpochMillis(bounds));
        }

        /**
         * Return buckets oldest first ({@link Order#ASC}).
         *
         * @return this builder
         */
        public AggregateQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return buckets newest first ({@link Order#DESC}).
         *
         * @return this builder
         */
        public AggregateQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Explicit bucket ordering.
         *
         * @param order sort order
         * @return this builder
         */
        public AggregateQuery order(Order order) {
            this.order = Objects.requireNonNull(order, "order");
            return this;
        }

        /**
         * Limit the number of buckets returned ({@code 0} for all).
         *
         * @param maxBuckets maximum buckets
         * @return this builder
         */
        public AggregateQuery limit(long maxBuckets) {
            if (maxBuckets < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxBuckets;
            return this;
        }

        /**
         * Execute the aggregate query.
         *
         * @return list of aggregate buckets
         * @throws TsdbException on server or transport error
         */
        public List<Bucket> execute() throws TsdbException {
            return switch (windowKind) {
                case FIXED_INTERVAL -> client != null
                        ? client.queryAgg(series, startMs, endMs, intervalMs, order, limit)
                        : cluster.queryAgg(series, startMs, endMs, intervalMs, order, limit);
                case CALENDAR_GROUP -> client != null
                        ? client.queryGroup(series, startMs, endMs, calendarGroup, order, limit)
                        : cluster.queryGroup(series, startMs, endMs, calendarGroup, order, limit);
                case EXPLICIT_BOUNDS -> client != null
                        ? client.queryBounds(series, startMs, endMs, explicitBounds, order, limit)
                        : cluster.queryBounds(series, startMs, endMs, explicitBounds, order, limit);
            };
        }
    }

    /** Fluent builder for spread (variance, standard deviation, range) queries. */
    public static final class SpreadQuery {
        private final TsdbClient client;
        private final TsdbClusterClient cluster;
        private final long series;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private WindowKind windowKind = WindowKind.FIXED_INTERVAL;
        private long intervalMs = 0;
        private Group calendarGroup;
        private long[] explicitBounds;
        private Order order = Order.ASC;
        private long limit = 0;

        SpreadQuery(TsdbClient client, long series) {
            this.client = Objects.requireNonNull(client, "client");
            this.cluster = null;
            this.series = series;
        }

        SpreadQuery(TsdbClusterClient cluster, long series) {
            this.client = null;
            this.cluster = Objects.requireNonNull(cluster, "cluster");
            this.series = series;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public SpreadQuery between(Instant start, Instant end) {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            this.startMs = start.toEpochMilli();
            this.endMs = end.toEpochMilli();
            return this;
        }

        /**
         * Query samples in {@code [startMs, endMs)} (epoch ms).
         *
         * @param startMs inclusive start ms
         * @param endMs exclusive end ms
         * @return this builder
         */
        public SpreadQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history of the series.
         *
         * @return this builder
         */
        public SpreadQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Compute one bucket per fixed {@code interval}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public SpreadQuery every(Duration interval) {
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = requireNonNegativeMillis(interval, "interval");
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Readable alias for {@link #every(Duration)}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public SpreadQuery window(Duration interval) {
            return every(interval);
        }

        /**
         * Compute one bucket per fixed {@code intervalMs} milliseconds ({@code 0} for one bucket).
         *
         * @param intervalMs bucket width in ms
         * @return this builder
         */
        public SpreadQuery everyMs(long intervalMs) {
            if (intervalMs < 0)
                throw new IllegalArgumentException("intervalMs must not be negative");
            this.windowKind = WindowKind.FIXED_INTERVAL;
            this.intervalMs = intervalMs;
            this.calendarGroup = null;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Compute a single bucket across the entire time range.
         *
         * @return this builder
         */
        public SpreadQuery singleBucket() {
            return everyMs(0);
        }

        /**
         * Bucket by calendar periods.
         *
         * @param group calendar grouping
         * @return this builder
         */
        public SpreadQuery byCalendar(Group group) {
            this.windowKind = WindowKind.CALENDAR_GROUP;
            this.calendarGroup = Objects.requireNonNull(group, "group");
            this.intervalMs = 0;
            this.explicitBounds = null;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing UTC boundary timestamps (epoch ms).
         *
         * @param bounds bucket start timestamps
         * @return this builder
         */
        public SpreadQuery atBounds(long... bounds) {
            this.windowKind = WindowKind.EXPLICIT_BOUNDS;
            this.explicitBounds = Objects.requireNonNull(bounds, "bounds");
            this.calendarGroup = null;
            this.intervalMs = 0;
            return this;
        }

        /**
         * Bucket at explicit strictly-increasing {@link Instant} boundaries.
         *
         * @param bounds bucket start instants
         * @return this builder
         */
        public SpreadQuery atBounds(Instant... bounds) {
            return atBounds(toEpochMillis(bounds));
        }

        /**
         * Return buckets oldest first ({@link Order#ASC}).
         *
         * @return this builder
         */
        public SpreadQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return buckets newest first ({@link Order#DESC}).
         *
         * @return this builder
         */
        public SpreadQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Explicit bucket ordering.
         *
         * @param order sort order
         * @return this builder
         */
        public SpreadQuery order(Order order) {
            this.order = Objects.requireNonNull(order, "order");
            return this;
        }

        /**
         * Limit the number of buckets returned ({@code 0} for all).
         *
         * @param maxBuckets maximum buckets
         * @return this builder
         */
        public SpreadQuery limit(long maxBuckets) {
            if (maxBuckets < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxBuckets;
            return this;
        }

        /**
         * Execute the spread query.
         *
         * @return list of spread buckets
         * @throws TsdbException on server or transport error
         */
        public List<SpreadBucket> execute() throws TsdbException {
            return switch (windowKind) {
                case FIXED_INTERVAL -> client != null
                        ? client.querySpread(series, startMs, endMs, intervalMs, order, limit)
                        : cluster.querySpread(series, startMs, endMs, intervalMs, order, limit);
                case CALENDAR_GROUP -> client != null
                        ? client.querySpreadGroup(series, startMs, endMs, calendarGroup, order, limit)
                        : cluster.querySpreadGroup(series, startMs, endMs, calendarGroup, order, limit);
                case EXPLICIT_BOUNDS -> client != null
                        ? client.querySpreadBounds(series, startMs, endMs, explicitBounds, order, limit)
                        : cluster.querySpreadBounds(series, startMs, endMs, explicitBounds, order, limit);
            };
        }
    }

    /** Fluent builder for visually-preserving LTTB downsampling queries. */
    public static final class DownsampleQuery {
        private final TsdbClient client;
        private final TsdbClusterClient cluster;
        private final long series;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private long maxPoints = 1000;
        private Order order = Order.ASC;
        private long limit = 0;

        DownsampleQuery(TsdbClient client, long series) {
            this.client = Objects.requireNonNull(client, "client");
            this.cluster = null;
            this.series = series;
        }

        DownsampleQuery(TsdbClusterClient cluster, long series) {
            this.client = null;
            this.cluster = Objects.requireNonNull(cluster, "cluster");
            this.series = series;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public DownsampleQuery between(Instant start, Instant end) {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            this.startMs = start.toEpochMilli();
            this.endMs = end.toEpochMilli();
            return this;
        }

        /**
         * Query samples in {@code [startMs, endMs)} (epoch ms).
         *
         * @param startMs inclusive start ms
         * @param endMs exclusive end ms
         * @return this builder
         */
        public DownsampleQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history of the series.
         *
         * @return this builder
         */
        public DownsampleQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Maximum number of points to preserve via LTTB (default 1000).
         *
         * @param maxPoints target point count
         * @return this builder
         */
        public DownsampleQuery maxPoints(long maxPoints) {
            if (maxPoints <= 0)
                throw new IllegalArgumentException("maxPoints must be positive");
            this.maxPoints = maxPoints;
            return this;
        }

        /**
         * Return points oldest first ({@link Order#ASC}).
         *
         * @return this builder
         */
        public DownsampleQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return points newest first ({@link Order#DESC}).
         *
         * @return this builder
         */
        public DownsampleQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Explicit point ordering.
         *
         * @param order sort order
         * @return this builder
         */
        public DownsampleQuery order(Order order) {
            this.order = Objects.requireNonNull(order, "order");
            return this;
        }

        /**
         * Limit the number of points returned ({@code 0} for all).
         *
         * @param maxReturned maximum returned points
         * @return this builder
         */
        public DownsampleQuery limit(long maxReturned) {
            if (maxReturned < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxReturned;
            return this;
        }

        /**
         * Execute the LTTB downsampling query.
         *
         * @return downsampled typed points
         * @throws TsdbException on server or transport error
         */
        public ValuePoints execute() throws TsdbException {
            return client != null
                    ? client.queryLttb(series, startMs, endMs, maxPoints, order, limit)
                    : cluster.queryLttb(series, startMs, endMs, maxPoints, order, limit);
        }
    }

    /** Fluent builder for raw points queries. */
    public static final class PointsQuery {
        private final TsdbClient client;
        private final TsdbClusterClient cluster;
        private final long series;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private Order order = Order.ASC;
        private long limit = 0;

        PointsQuery(TsdbClient client, long series) {
            this.client = Objects.requireNonNull(client, "client");
            this.cluster = null;
            this.series = series;
        }

        PointsQuery(TsdbClusterClient cluster, long series) {
            this.client = null;
            this.cluster = Objects.requireNonNull(cluster, "cluster");
            this.series = series;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public PointsQuery between(Instant start, Instant end) {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            this.startMs = start.toEpochMilli();
            this.endMs = end.toEpochMilli();
            return this;
        }

        /**
         * Query samples in {@code [startMs, endMs)} (epoch ms).
         *
         * @param startMs inclusive start ms
         * @param endMs exclusive end ms
         * @return this builder
         */
        public PointsQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history of the series.
         *
         * @return this builder
         */
        public PointsQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Return points oldest first ({@link Order#ASC}).
         *
         * @return this builder
         */
        public PointsQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return points newest first ({@link Order#DESC}).
         *
         * @return this builder
         */
        public PointsQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Explicit point ordering.
         *
         * @param order sort order
         * @return this builder
         */
        public PointsQuery order(Order order) {
            this.order = Objects.requireNonNull(order, "order");
            return this;
        }

        /**
         * Limit the number of points returned ({@code 0} for all).
         *
         * @param maxPoints maximum points
         * @return this builder
         */
        public PointsQuery limit(long maxPoints) {
            if (maxPoints < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxPoints;
            return this;
        }

        /**
         * Fetch float32 points.
         *
         * @return float32 points
         * @throws TsdbException on server or transport error
         */
        public Points execute() throws TsdbException {
            return client != null
                    ? client.queryPoints(series, startMs, endMs, order, limit)
                    : cluster.queryPoints(series, startMs, endMs, order, limit);
        }

        /**
         * Fetch typed points (float32, float64, int64, bool, state, nullable).
         *
         * @return typed points
         * @throws TsdbException on server or transport error
         */
        public ValuePoints executeValues() throws TsdbException {
            return client != null
                    ? client.queryValues(series, startMs, endMs, order, limit)
                    : cluster.queryValues(series, startMs, endMs, order, limit);
        }
    }
}
