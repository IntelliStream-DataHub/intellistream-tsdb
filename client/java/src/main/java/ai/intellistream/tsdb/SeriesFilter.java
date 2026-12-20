// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Objects;

/**
 * Client-side deadband (including store-on-change) and swinging-door filter for float time series.
 *
 * <p>Instances hold per-series streaming state and are not thread-safe. Pair with
 * {@link TsdbClient#createSeriesFiltered}, {@link TsdbClient#declareFilter}, and
 * {@link TsdbClient#insertSeriesFiltered} so the server records the declared filter metadata and warns on queries
 * that return kept rows only (counts, sums, and plain means count kept rows; use TWA for filtered series).
 */
public final class SeriesFilter {
    /** Receives kept points emitted by streaming {@link #push}, {@link #pushNull}, and {@link #flush} calls. */
    @FunctionalInterface
    public interface PointConsumer {
        /**
         * Called for each kept point in emission order.
         *
         * @param ts timestamp in ms since the epoch
         * @param value finite float64 value when {@code isNull} is {@code false}, or non-finite/ignored when
         *     {@code isNull} is {@code true}
         * @param isNull {@code true} when the emitted point is null
         */
        void accept(long ts, double value, boolean isNull);
    }

    /**
     * Filtered float64 batch.
     *
     * @param timestamps kept timestamps in ms since the epoch
     * @param values kept float64 values
     * @param nulls bitset of null positions, or {@code null} when every emitted point is non-null
     */
    public record FilteredDoubles(long[] timestamps, double[] values, BitSet nulls) {
        /**
         * Number of emitted points.
         *
         * @return kept point count
         */
        public int size() {
            return timestamps.length;
        }
    }

    /**
     * Filtered float32 batch.
     *
     * @param timestamps kept timestamps in ms since the epoch
     * @param values kept float32 values
     * @param nulls bitset of null positions, or {@code null} when every emitted point is non-null
     */
    public record FilteredFloats(long[] timestamps, float[] values, BitSet nulls) {
        /**
         * Number of emitted points.
         *
         * @return kept point count
         */
        public int size() {
            return timestamps.length;
        }
    }

    /**
     * Filtered typed column batch ({@link ValueType#FLOAT32} or {@link ValueType#FLOAT64}).
     *
     * @param timestamps kept timestamps in ms since the epoch
     * @param values kept float32 or float64 column
     */
    public record FilteredColumn(long[] timestamps, Column values) {
        /**
         * Number of emitted points.
         *
         * @return kept point count
         */
        public int size() {
            return timestamps.length;
        }
    }

    private final LossyConfig config;
    private final LossyMode mode;
    private final double band;
    private final long maxGapMs;

    private boolean hasAnchor;
    private long aTs;
    private double aVal;
    private long lastTs;

    private boolean hasPend;
    private long pTs;
    private double pVal;
    private boolean pIsFloat;
    private float pFloatVal;
    private double slopeHi = Double.POSITIVE_INFINITY;
    private double slopeLo = Double.NEGATIVE_INFINITY;

    private long inputCount;
    private long keptCount;

    private SeriesFilter(LossyConfig config) {
        this.config = config;
        this.mode = config.mode();
        this.band = config.band();
        this.maxGapMs = config.maxGapMs();
    }

    /**
     * Creates a store-on-change filter (deadband with {@code band = 0.0}).
     *
     * @param maxGapMs forced-write maximum gap in ms ({@code >= 0}, {@code 0} = unbounded)
     * @return a new filter instance
     */
    public static SeriesFilter storeOnChange(long maxGapMs) {
        return deadband(0.0, maxGapMs);
    }

    /**
     * Creates a deadband filter keeping points that differ from the last anchor by strictly more than {@code band},
     * or arrive at least {@code maxGapMs} after the anchor.
     *
     * @param band deadband half-width ({@code >= 0.0}, finite, not {@code -0.0})
     * @param maxGapMs forced-write maximum gap in ms ({@code >= 0}, {@code 0} = unbounded)
     * @return a new filter instance
     */
    public static SeriesFilter deadband(double band, long maxGapMs) {
        return of(LossyConfig.deadband(band, maxGapMs));
    }

    /**
     * Creates a swinging-door filter keeping corner points when a new sample closes the slope corridor of
     * {@code ±band} around the anchor, or reaches {@code maxGapMs}.
     *
     * @param band corridor half-width ({@code >= 0.0}, finite, not {@code -0.0})
     * @param maxGapMs forced-write maximum gap in ms ({@code >= 0}, {@code 0} = unbounded)
     * @return a new filter instance
     */
    public static SeriesFilter swingDoor(double band, long maxGapMs) {
        return of(LossyConfig.swingdoor(band, maxGapMs));
    }

    /**
     * Creates a filter from a declared {@link LossyConfig}.
     *
     * @param config must have mode {@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR}, {@code exp == 0},
     *     finite {@code band >= 0.0} (not {@code -0.0}), and {@code maxGapMs >= 0}
     * @return a new filter instance
     */
    public static SeriesFilter of(LossyConfig config) {
        validateConfig(config);
        return new SeriesFilter(config);
    }

    /** Validates that {@code config} is a legal declared filter configuration. */
    static void validateConfig(LossyConfig config) {
        if (config == null)
            throw new IllegalArgumentException("filter config must not be null");
        if (config.mode() != LossyMode.DEADBAND && config.mode() != LossyMode.SWINGDOOR)
            throw new IllegalArgumentException("filter mode must be DEADBAND or SWINGDOOR, got " + config.mode());
        if (config.exp() != 0)
            throw new IllegalArgumentException("filter exp must be 0, got " + config.exp());
        double b = config.band();
        if (!Double.isFinite(b) || b < 0.0 || (b == 0.0 && Double.doubleToRawLongBits(b) != 0L))
            throw new IllegalArgumentException("filter band must be finite and >= 0.0 (not -0.0), got " + b);
        if (config.maxGapMs() < 0L)
            throw new IllegalArgumentException("filter maxGapMs must be >= 0, got " + config.maxGapMs());
    }

    /**
     * Returns the declared {@link LossyConfig} for this filter.
     *
     * @return declared filter config
     */
    public LossyConfig config() {
        return config;
    }

    /**
     * Returns the total number of input points pushed since creation or the last {@link #reset()}.
     *
     * @return input point count
     */
    public long inputCount() {
        return inputCount;
    }

    /**
     * Returns the total number of points emitted (including via {@link #flush(PointConsumer)}) since creation or
     * reset.
     *
     * @return emitted point count
     */
    public long keptCount() {
        return keptCount;
    }

    /**
     * Returns the number of points definitely dropped so far (excluding any swinging-door point currently held as
     * pending).
     *
     * @return dropped point count
     */
    public long droppedCount() {
        return inputCount - keptCount - (hasPend ? 1L : 0L);
    }

    /**
     * Returns {@code true} if a swinging-door point is currently held pending.
     *
     * @return {@code true} if pending
     */
    public boolean hasPending() {
        return hasPend;
    }

    /**
     * Immutable snapshot of a filter's streaming state and counters, returned by {@link #snapshot()} and passed to
     * {@link #restore(State)} to roll back after a failed insert.
     */
    public static final class State {
        private final boolean hasAnchor;
        private final long aTs;
        private final double aVal;
        private final long lastTs;
        private final boolean hasPend;
        private final long pTs;
        private final double pVal;
        private final boolean pIsFloat;
        private final float pFloatVal;
        private final double slopeHi;
        private final double slopeLo;
        private final long inputCount;
        private final long keptCount;

        private State(SeriesFilter f) {
            this.hasAnchor = f.hasAnchor;
            this.aTs = f.aTs;
            this.aVal = f.aVal;
            this.lastTs = f.lastTs;
            this.hasPend = f.hasPend;
            this.pTs = f.pTs;
            this.pVal = f.pVal;
            this.pIsFloat = f.pIsFloat;
            this.pFloatVal = f.pFloatVal;
            this.slopeHi = f.slopeHi;
            this.slopeLo = f.slopeLo;
            this.inputCount = f.inputCount;
            this.keptCount = f.keptCount;
        }
    }

    /**
     * Returns a copy of this filter with identical configuration, streaming state, and counters.
     *
     * @return independent copy
     */
    public SeriesFilter copy() {
        SeriesFilter c = new SeriesFilter(config);
        c.restore(snapshot());
        return c;
    }

    /**
     * Captures the current streaming state and counters so a caller can roll back with {@link #restore(State)} if
     * sending the kept points fails.
     *
     * @return immutable state snapshot
     */
    public State snapshot() {
        return new State(this);
    }

    /**
     * Restores streaming state and counters to a snapshot returned by {@link #snapshot()}.
     *
     * @param state snapshot to restore
     */
    public void restore(State state) {
        Objects.requireNonNull(state, "state");
        this.hasAnchor = state.hasAnchor;
        this.aTs = state.aTs;
        this.aVal = state.aVal;
        this.lastTs = state.lastTs;
        this.hasPend = state.hasPend;
        this.pTs = state.pTs;
        this.pVal = state.pVal;
        this.pIsFloat = state.pIsFloat;
        this.pFloatVal = state.pFloatVal;
        this.slopeHi = state.slopeHi;
        this.slopeLo = state.slopeLo;
        this.inputCount = state.inputCount;
        this.keptCount = state.keptCount;
    }

    /** Clears all streaming state and counters. */
    public void reset() {
        hasAnchor = false;
        aTs = 0L;
        aVal = 0.0;
        lastTs = 0L;
        hasPend = false;
        pTs = 0L;
        pVal = 0.0;
        pIsFloat = false;
        pFloatVal = 0.0f;
        slopeHi = Double.POSITIVE_INFINITY;
        slopeLo = Double.NEGATIVE_INFINITY;
        inputCount = 0L;
        keptCount = 0L;
    }

    private void resetSlopes() {
        slopeHi = Double.POSITIVE_INFINITY;
        slopeLo = Double.NEGATIVE_INFINITY;
    }

    private boolean gapReached(long ts, long anchorTs) {
        if (maxGapMs <= 0L)
            return false;
        long d = ts - anchorTs;
        return d < 0L || d >= maxGapMs;
    }

    private static double safeDt(long ts, long anchorTs) {
        long d = ts - anchorTs;
        return d > 0L ? (double) d : ((double) ts - (double) anchorTs);
    }

    /**
     * Pushes a single float64 value into the filter, emitting 0, 1, or 2 kept points to {@code out}. Non-finite
     * values ({@code NaN}, {@code ±Infinity}) are emitted immediately and reset the anchor.
     *
     * @param ts timestamp in ms since the epoch
     * @param val sample value
     * @param out consumer receiving emitted points
     * @return number of points emitted
     */
    public int push(long ts, double val, PointConsumer out) {
        Objects.requireNonNull(out, "out");
        return pushInternal(ts, val, false, out);
    }

    /**
     * Pushes a null sample into the filter. Emits any pending swinging-door point first, then emits the null, and
     * clears the anchor.
     *
     * @param ts timestamp in ms since the epoch
     * @param out consumer receiving emitted points
     * @return number of points emitted
     */
    public int pushNull(long ts, PointConsumer out) {
        Objects.requireNonNull(out, "out");
        return pushInternal(ts, Double.NaN, true, out);
    }

    /**
     * Flushes any pending swinging-door point, turning it into the new anchor and clearing slopes. No-op for
     * deadband or when nothing is pending.
     *
     * @param out consumer receiving the flushed point, if any
     * @return {@code 1} if a pending point was emitted, {@code 0} otherwise
     */
    public int flush(PointConsumer out) {
        Objects.requireNonNull(out, "out");
        if (mode == LossyMode.SWINGDOOR && hasPend) {
            keptCount++;
            out.accept(pTs, pVal, false);
            aTs = pTs;
            aVal = pVal;
            hasPend = false;
            pIsFloat = false;
            resetSlopes();
            return 1;
        }
        return 0;
    }

    private int pushInternal(long ts, double val, boolean isNull, PointConsumer out) {
        inputCount++;
        if (mode == LossyMode.DEADBAND) {
            if (isNull || !Double.isFinite(val)) {
                hasAnchor = false;
                keptCount++;
                out.accept(ts, val, isNull);
                return 1;
            }
            if (!hasAnchor || ts <= lastTs) {
                hasAnchor = true;
                aTs = ts;
                aVal = val;
                lastTs = ts;
                keptCount++;
                out.accept(ts, val, false);
                return 1;
            }
            lastTs = ts;
            if (Math.abs(val - aVal) > band || gapReached(ts, aTs)) {
                aTs = ts;
                aVal = val;
                keptCount++;
                out.accept(ts, val, false);
                return 1;
            }
            return 0;
        }

        // Swinging door
        int emitted = 0;
        if (isNull || !Double.isFinite(val)) {
            if (hasPend) {
                keptCount++;
                out.accept(pTs, pVal, false);
                hasPend = false;
                pIsFloat = false;
                emitted++;
            }
            keptCount++;
            out.accept(ts, val, isNull);
            hasAnchor = false;
            resetSlopes();
            return emitted + 1;
        }
        if (!hasAnchor) {
            keptCount++;
            out.accept(ts, val, false);
            aTs = ts;
            aVal = val;
            hasAnchor = true;
            hasPend = false;
            pIsFloat = false;
            resetSlopes();
            return 1;
        }
        long prevTs = hasPend ? pTs : aTs;
        if (ts <= prevTs) {
            if (hasPend) {
                keptCount++;
                out.accept(pTs, pVal, false);
                hasPend = false;
                pIsFloat = false;
                emitted++;
            }
            keptCount++;
            out.accept(ts, val, false);
            aTs = ts;
            aVal = val;
            resetSlopes();
            return emitted + 1;
        }
        double dt = safeDt(ts, aTs);
        double s = (val - aVal) / dt;
        double sHi = ((val + band) - aVal) / dt;
        double sLo = ((val - band) - aVal) / dt;
        if (s >= slopeLo && s <= slopeHi) {
            slopeHi = Math.min(slopeHi, sHi);
            slopeLo = Math.max(slopeLo, sLo);
            if (gapReached(ts, aTs)) {
                keptCount++;
                out.accept(ts, val, false);
                aTs = ts;
                aVal = val;
                hasPend = false;
                pIsFloat = false;
                resetSlopes();
                return 1;
            }
            pTs = ts;
            pVal = val;
            pIsFloat = false;
            hasPend = true;
            return 0;
        }
        // Door closed: emit pending point as new anchor, then re-evaluate current point from it.
        if (hasPend) {
            keptCount++;
            out.accept(pTs, pVal, false);
            aTs = pTs;
            aVal = pVal;
            hasPend = false;
            pIsFloat = false;
            emitted++;
        }
        if (gapReached(ts, aTs)) {
            keptCount++;
            out.accept(ts, val, false);
            aTs = ts;
            aVal = val;
            resetSlopes();
            return emitted + 1;
        }
        double dt2 = safeDt(ts, aTs);
        slopeHi = ((val + band) - aVal) / dt2;
        slopeLo = ((val - band) - aVal) / dt2;
        pTs = ts;
        pVal = val;
        pIsFloat = false;
        hasPend = true;
        return emitted;
    }

    /**
     * Filters a batch of non-null float64 samples.
     *
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float64 values matching {@code timestamps.length}
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return filtered float64 batch
     */
    public FilteredDoubles filterDoubles(long[] timestamps, double[] values, boolean flush) {
        return filterDoubles(timestamps, values, null, flush);
    }

    /**
     * Filters a batch of float64 samples with optional nulls.
     *
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float64 values matching {@code timestamps.length}
     * @param nulls optional null bitset, or {@code null} when all samples are non-null
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return filtered float64 batch
     */
    public FilteredDoubles filterDoubles(long[] timestamps, double[] values, BitSet nulls, boolean flush) {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (timestamps.length != values.length)
            throw new IllegalArgumentException("timestamps length " + timestamps.length + " != values length " + values.length);
        int cap = timestamps.length + 1;
        DoubleAcc acc = new DoubleAcc(cap);
        for (int i = 0; i < timestamps.length; i++) {
            boolean isNull = nulls != null && nulls.get(i);
            pushInternal(timestamps[i], isNull ? 0.0 : values[i], isNull, acc);
        }
        if (flush)
            flush(acc);
        return acc.build();
    }

    /**
     * Filters a batch of non-null float32 samples, preserving exact float bit patterns on kept points.
     *
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float32 values matching {@code timestamps.length}
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return filtered float32 batch
     */
    public FilteredFloats filterFloats(long[] timestamps, float[] values, boolean flush) {
        return filterFloats(timestamps, values, null, flush);
    }

    /**
     * Filters a batch of float32 samples with optional nulls, preserving exact float bit patterns on kept points.
     *
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float32 values matching {@code timestamps.length}
     * @param nulls optional null bitset, or {@code null} when all samples are non-null
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return filtered float32 batch
     */
    public FilteredFloats filterFloats(long[] timestamps, float[] values, BitSet nulls, boolean flush) {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (timestamps.length != values.length)
            throw new IllegalArgumentException("timestamps length " + timestamps.length + " != values length " + values.length);
        FloatAcc acc = new FloatAcc(timestamps.length + 1);
        for (int i = 0; i < timestamps.length; i++) {
            boolean isNull = nulls != null && nulls.get(i);
            pushFloatInternal(timestamps[i], isNull ? 0.0f : values[i], isNull, acc);
        }
        if (flush)
            flushFloat(acc);
        return acc.build();
    }

    private void pushFloatInternal(long ts, float fval, boolean isNull, FloatAcc out) {
        double val = isNull ? Double.NaN : fval;
        inputCount++;
        if (mode == LossyMode.DEADBAND) {
            if (isNull || !Double.isFinite(val)) {
                hasAnchor = false;
                keptCount++;
                out.add(ts, fval, isNull);
                return;
            }
            if (!hasAnchor || ts <= lastTs) {
                hasAnchor = true;
                aTs = ts;
                aVal = val;
                lastTs = ts;
                keptCount++;
                out.add(ts, fval, false);
                return;
            }
            lastTs = ts;
            if (Math.abs(val - aVal) > band || gapReached(ts, aTs)) {
                aTs = ts;
                aVal = val;
                keptCount++;
                out.add(ts, fval, false);
            }
            return;
        }

        if (isNull || !Double.isFinite(val)) {
            if (hasPend) {
                keptCount++;
                out.add(pTs, pIsFloat ? pFloatVal : (float) pVal, false);
                hasPend = false;
                pIsFloat = false;
            }
            keptCount++;
            out.add(ts, fval, isNull);
            hasAnchor = false;
            resetSlopes();
            return;
        }
        if (!hasAnchor) {
            keptCount++;
            out.add(ts, fval, false);
            aTs = ts;
            aVal = val;
            hasAnchor = true;
            hasPend = false;
            pIsFloat = false;
            resetSlopes();
            return;
        }
        long prevTs = hasPend ? pTs : aTs;
        if (ts <= prevTs) {
            if (hasPend) {
                keptCount++;
                out.add(pTs, pIsFloat ? pFloatVal : (float) pVal, false);
                hasPend = false;
                pIsFloat = false;
            }
            keptCount++;
            out.add(ts, fval, false);
            aTs = ts;
            aVal = val;
            resetSlopes();
            return;
        }
        double dt = safeDt(ts, aTs);
        double s = (val - aVal) / dt;
        double sHi = ((val + band) - aVal) / dt;
        double sLo = ((val - band) - aVal) / dt;
        if (s >= slopeLo && s <= slopeHi) {
            slopeHi = Math.min(slopeHi, sHi);
            slopeLo = Math.max(slopeLo, sLo);
            if (gapReached(ts, aTs)) {
                keptCount++;
                out.add(ts, fval, false);
                aTs = ts;
                aVal = val;
                hasPend = false;
                pIsFloat = false;
                resetSlopes();
                return;
            }
            pTs = ts;
            pVal = val;
            pFloatVal = fval;
            pIsFloat = true;
            hasPend = true;
            return;
        }
        if (hasPend) {
            keptCount++;
            out.add(pTs, pIsFloat ? pFloatVal : (float) pVal, false);
            aTs = pTs;
            aVal = pVal;
            hasPend = false;
            pIsFloat = false;
        }
        if (gapReached(ts, aTs)) {
            keptCount++;
            out.add(ts, fval, false);
            aTs = ts;
            aVal = val;
            resetSlopes();
            return;
        }
        double dt2 = safeDt(ts, aTs);
        slopeHi = ((val + band) - aVal) / dt2;
        slopeLo = ((val - band) - aVal) / dt2;
        pTs = ts;
        pVal = val;
        pFloatVal = fval;
        pIsFloat = true;
        hasPend = true;
    }

    private void flushFloat(FloatAcc out) {
        if (mode == LossyMode.SWINGDOOR && hasPend) {
            keptCount++;
            out.add(pTs, pIsFloat ? pFloatVal : (float) pVal, false);
            aTs = pTs;
            aVal = pVal;
            hasPend = false;
            pIsFloat = false;
            resetSlopes();
        }
    }

    /**
     * Filters a typed {@link ValueType#FLOAT32} or {@link ValueType#FLOAT64} column.
     *
     * @param timestamps sample timestamps, same length as {@code values.size()}
     * @param values float32 or float64 column
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return filtered timestamps and column
     * @throws IllegalArgumentException if lengths mismatch or {@code values.type()} is not float32/float64
     */
    public FilteredColumn filterColumn(long[] timestamps, Column values, boolean flush) {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (timestamps.length != values.size())
            throw new IllegalArgumentException("timestamps length " + timestamps.length + " != values size " + values.size());
        if (values.type() == ValueType.FLOAT64) {
            double[] src = values.doubles();
            if (src.length != values.size())
                src = Arrays.copyOf(src, values.size());
            BitSet nulls = values.hasNulls() ? values.nulls() : null;
            FilteredDoubles fd = filterDoubles(timestamps, src, nulls, flush);
            Column col = Column.ofDoubles(fd.values());
            if (fd.nulls() != null)
                col = col.withNulls(fd.nulls());
            return new FilteredColumn(fd.timestamps(), col);
        }
        if (values.type() == ValueType.FLOAT32) {
            float[] src = values.floats();
            if (src.length != values.size())
                src = Arrays.copyOf(src, values.size());
            BitSet nulls = values.hasNulls() ? values.nulls() : null;
            FilteredFloats ff = filterFloats(timestamps, src, nulls, flush);
            Column col = Column.ofFloats(ff.values());
            if (ff.nulls() != null)
                col = col.withNulls(ff.nulls());
            return new FilteredColumn(ff.timestamps(), col);
        }
        throw new IllegalArgumentException("SeriesFilter only supports FLOAT32 and FLOAT64 columns, got " + values.type());
    }

    private static final class DoubleAcc implements PointConsumer {
        long[] ts;
        double[] vals;
        BitSet nulls;
        int n;

        DoubleAcc(int cap) {
            ts = new long[Math.max(1, cap)];
            vals = new double[Math.max(1, cap)];
        }

        @Override
        public void accept(long t, double v, boolean isNull) {
            if (n == ts.length) {
                ts = Arrays.copyOf(ts, ts.length * 2);
                vals = Arrays.copyOf(vals, vals.length * 2);
            }
            ts[n] = t;
            vals[n] = isNull ? 0.0 : v;
            if (isNull) {
                if (nulls == null)
                    nulls = new BitSet();
                nulls.set(n);
            }
            n++;
        }

        FilteredDoubles build() {
            return new FilteredDoubles(Arrays.copyOf(ts, n), Arrays.copyOf(vals, n), nulls);
        }
    }

    private static final class FloatAcc {
        long[] ts;
        float[] vals;
        BitSet nulls;
        int n;

        FloatAcc(int cap) {
            ts = new long[Math.max(1, cap)];
            vals = new float[Math.max(1, cap)];
        }

        void add(long t, float v, boolean isNull) {
            if (n == ts.length) {
                ts = Arrays.copyOf(ts, ts.length * 2);
                vals = Arrays.copyOf(vals, vals.length * 2);
            }
            ts[n] = t;
            vals[n] = isNull ? 0.0f : v;
            if (isNull) {
                if (nulls == null)
                    nulls = new BitSet();
                nulls.set(n);
            }
            n++;
        }

        FilteredFloats build() {
            return new FilteredFloats(Arrays.copyOf(ts, n), Arrays.copyOf(vals, n), nulls);
        }
    }
}
