// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Instant;

/**
 * One bucket of a spread query ({@link TsdbClient#spread} / {@link TsdbClient#querySpread}): the count, sum,
 * minimum and maximum of a plain aggregate, and how far the values spread. Variances are NaN for a bucket of nulls
 * only, the sample ones also for a single value.
 *
 * @param bucket count, sum, min and max, as from the plain queries
 * @param range {@code max - min}
 * @param varPop the population variance
 * @param varSamp the sample variance
 * @param stddevPop the population standard deviation
 * @param stddevSamp the sample standard deviation
 */
public record SpreadBucket(Bucket bucket, double range, double varPop, double varSamp, double stddevPop,
                           double stddevSamp) {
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
     * Sum of values in this bucket.
     *
     * @return sum
     */
    public double sum() {
        return bucket.sum();
    }

    /**
     * Minimum value in this bucket.
     *
     * @return minimum value
     */
    public double min() {
        return bucket.min();
    }

    /**
     * Maximum value in this bucket.
     *
     * @return maximum value
     */
    public double max() {
        return bucket.max();
    }

    /**
     * Arithmetic mean of values in this bucket.
     *
     * @return mean value
     */
    public double average() {
        return bucket.average();
    }

    /**
     * Population variance.
     *
     * @return population variance
     */
    public double populationVariance() {
        return varPop;
    }

    /**
     * Sample variance ({@link Double#NaN} for fewer than 2 samples).
     *
     * @return sample variance
     */
    public double sampleVariance() {
        return varSamp;
    }

    /**
     * Population standard deviation.
     *
     * @return population standard deviation
     */
    public double populationStdDev() {
        return stddevPop;
    }

    /**
     * Sample standard deviation ({@link Double#NaN} for fewer than 2 samples).
     *
     * @return sample standard deviation
     */
    public double sampleStdDev() {
        return stddevSamp;
    }
}
