// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/** Opt-in per-series error-bounded lossy compression mode ({@code tsdb_lossy_mode}). */
public enum LossyMode {
    /** Default: 100% exact lossless storage. */
    NONE(0),
    /** Decimal step {@code 10^-exp}, max absolute error {@code step / 2}. */
    STEP10(1),
    /** Binary step {@code 2^-exp}, max absolute error {@code step / 2}. */
    STEP2(2),
    /** Mantissa truncation keeping {@code exp} stored bits, max relative error {@code 2^-(exp + 1)}. */
    MANTISSA(3),
    /** Arbitrary absolute error bound {@code ±band > 0} (adaptive quantization + integer-slope PLA). */
    BOUND(4),
    /** Declared client-side deadband / store-on-change filter ({@code band >= 0, max_gap_ms >= 0}). */
    DEADBAND(5),
    /** Declared client-side swinging door filter ({@code band >= 0, max_gap_ms >= 0}). */
    SWINGDOOR(6);

    public final int code;

    LossyMode(int code) {
        this.code = code;
    }

    public static LossyMode fromCode(int code) {
        return switch (code) {
            case 0 -> NONE;
            case 1 -> STEP10;
            case 2 -> STEP2;
            case 3 -> MANTISSA;
            case 4 -> BOUND;
            case 5 -> DEADBAND;
            case 6 -> SWINGDOOR;
            default -> throw new IllegalArgumentException("unknown lossy mode: " + code);
        };
    }
}
