// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Per-series opt-in error-bounded lossy compression configuration ({@code tsdb_lossy}).
 *
 * @param mode     quantization or declared filter mode ({@link LossyMode#NONE} for exact lossless)
 * @param exp      exponent for {@code STEP10} / {@code STEP2} / {@code MANTISSA}; 0 otherwise
 * @param band     error bound ({@code > 0} for {@code BOUND}; {@code >= 0} for {@code DEADBAND}/{@code SWINGDOOR})
 * @param fromTs   inclusive effective timestamp ({@link #TS_ALL} / {@link #TS_NOW} = {@link Long#MIN_VALUE})
 * @param maxGapMs forced-write max gap in ms for declared filters ({@code >= 0}, {@code 0} = unbounded); 0 otherwise
 */
public record LossyConfig(LossyMode mode, int exp, double band, long fromTs, long maxGapMs) {
    public static final int HISTORY_MAX = 64;
    public static final int MULTI_MAX = 65536;
    public static final long TS_NOW = Long.MIN_VALUE;
    public static final long TS_ALL = Long.MIN_VALUE;
    public static final int F_ABS = 1 << 0;
    public static final int F_REL = 1 << 1;
    public static final int F_DEADBAND = 1 << 2;
    public static final int F_SWINGDOOR = 1 << 3;
    public static final int F_SUMMARY = 1 << 4;
    public static final int F_SUMMARY_APPROX = 1 << 5;
    public static final int WRITE_EXACT = 1 << 0;

    public LossyConfig(LossyMode mode, int exp, double band, long fromTs) {
        this(mode, exp, band, fromTs, 0L);
    }

    public LossyConfig {
        if (mode == null)
            throw new IllegalArgumentException("lossy mode must not be null");
    }

    public static LossyConfig lossless() {
        return new LossyConfig(LossyMode.NONE, 0, 0.0, TS_ALL, 0L);
    }

    public static LossyConfig step10(int exp) {
        return new LossyConfig(LossyMode.STEP10, exp, 0.0, TS_ALL, 0L);
    }

    public static LossyConfig step2(int exp) {
        return new LossyConfig(LossyMode.STEP2, exp, 0.0, TS_ALL, 0L);
    }

    public static LossyConfig mantissa(int bits) {
        return new LossyConfig(LossyMode.MANTISSA, bits, 0.0, TS_ALL, 0L);
    }

    public static LossyConfig bound(double band) {
        return new LossyConfig(LossyMode.BOUND, 0, band, TS_ALL, 0L);
    }

    public static LossyConfig deadband(double band, long maxGapMs) {
        return new LossyConfig(LossyMode.DEADBAND, 0, band, TS_ALL, maxGapMs);
    }

    public static LossyConfig swingdoor(double band, long maxGapMs) {
        return new LossyConfig(LossyMode.SWINGDOOR, 0, band, TS_ALL, maxGapMs);
    }

    public LossyConfig withFromTs(long fromTs) {
        return new LossyConfig(mode, exp, band, fromTs, maxGapMs);
    }

    public LossyConfig withMaxGapMs(long maxGapMs) {
        return new LossyConfig(mode, exp, band, fromTs, maxGapMs);
    }
}
