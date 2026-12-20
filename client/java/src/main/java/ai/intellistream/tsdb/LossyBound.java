// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Conservative upper error bound over a query range ({@code tsdb_series_lossy_bound}).
 *
 * @param maxAbsError upper bound on absolute error across absolute-error lossy segments (0.0 if none)
 * @param maxRelError upper bound on relative error across mantissa lossy segments (0.0 if none)
 * @param flags       bitmask of {@link LossyConfig#F_ABS} and {@link LossyConfig#F_REL} (0 when exact)
 */
public record LossyBound(double maxAbsError, double maxRelError, int flags) {
    public boolean isLossy() {
        return flags != 0;
    }
}
