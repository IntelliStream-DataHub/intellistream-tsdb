// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Instant;

/**
 * One bucket of {@link TsdbClient#queryFirstLast}: a plain aggregate with its first and its last known value in time
 * order. Open, high, low and close of a candle are {@link #first()}, {@link #max()}, {@link #min()} and
 * {@link #last()}; the change of a meter over the bucket is {@link #delta()}. Nulls are skipped, NaN values are not.
 *
 * <p>A bucket without known values has {@code first} and {@code last} NaN and the rest 0. State series: the codes are
 * in {@code firstExact} and {@code lastExact}, {@code first} and {@code last} are NaN. Over a summarized interval that
 * began with a null the first value is unknown: {@code first} is NaN and {@code firstTs} {@link Long#MIN_VALUE}.
 *
 * @param bucket count, sum, min and max, as from the plain queries
 * @param firstTs when the first value was read, ms since the epoch
 * @param lastTs when the last value was read, ms since the epoch
 * @param first the first value
 * @param last the last value
 * @param firstExact the first value of an int64, counter, bool or state series, exactly
 * @param lastExact the last value of an int64, counter, bool or state series, exactly
 */
public record FirstLastBucket(Bucket bucket, long firstTs, long lastTs, double first, double last, long firstExact,
                              long lastExact) {
    /**
     * The start of this bucket window as an {@link Instant}.
     *
     * @return bucket start instant
     */
    public Instant windowStart() {
        return bucket.windowStart();
    }

    /**
     * The bucket start in epoch milliseconds.
     *
     * @return bucket start in ms
     */
    public long start() {
        return bucket.start();
    }

    /**
     * Number of known (non-null) samples in this bucket.
     *
     * @return sample count
     */
    public long sampleCount() {
        return bucket.count();
    }

    /**
     * Minimum value in this bucket (the low of a candle).
     *
     * @return minimum value
     */
    public double min() {
        return bucket.min();
    }

    /**
     * Maximum value in this bucket (the high of a candle).
     *
     * @return maximum value
     */
    public double max() {
        return bucket.max();
    }

    /**
     * The change over the bucket, {@code last - first}.
     *
     * @return the change
     */
    public double delta() {
        return last - first;
    }

    /**
     * The change over the bucket of an int64, counter or bool series, exactly (it wraps past the range of a long).
     *
     * @return the change
     */
    public long exactDelta() {
        return lastExact - firstExact;
    }
}
