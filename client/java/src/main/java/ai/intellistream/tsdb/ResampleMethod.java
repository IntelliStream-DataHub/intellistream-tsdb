// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/** How {@link TsdbClient#queryResample} makes a value for a time from the readings around it. */
public enum ResampleMethod {
    /** The last reading at or before the time: it holds until the next one. Any series type. */
    PREVIOUS(0),
    /** The reading nearest in time, the earlier of two equally near. Any series type. */
    NEAREST(1),
    /** On the straight line between the readings on either side. Numeric series. */
    LINEAR(2),
    /** A smooth curve that never leaves the range of the two readings around it. Numeric series. */
    PCHIP(3),
    /** A smooth curve that follows bends more closely and may overshoot. Numeric series. */
    AKIMA(4);

    final int code;

    ResampleMethod(int code) {
        this.code = code;
    }

    /**
     * Whether the method computes values (float64) rather than returning readings of the series' own type.
     *
     * @return true for {@link #LINEAR}, {@link #PCHIP} and {@link #AKIMA}
     */
    public boolean computes() {
        return this != PREVIOUS && this != NEAREST;
    }
}
