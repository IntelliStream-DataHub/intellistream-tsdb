// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Configuration for {@link TsdbSpool#open(String, SpoolOptions)}. Immutable: each setter returns new options.
 *
 * <pre>{@code
 * SpoolOptions opts = SpoolOptions.of(Path.of("/var/spool/tsdb"))
 *     .maxBytes(64L * 1024 * 1024)
 *     .fullPolicy(SpoolPolicy.DROP_OLDEST)
 *     .connect(ConnectOptions.defaults().user("ingest").password("secret"));
 * try (TsdbSpool spool = TsdbSpool.open("tsdb1:7070,tsdb2:7070", opts)) { ... }
 * }</pre>
 */
public final class SpoolOptions {
    /** Default maximum total queued bytes (memory + disk): 64 MiB. */
    public static final long DEFAULT_MAX_BYTES = 64L << 20;
    /** Default maximum in-memory ring bytes before spilling to disk: 4 MiB. */
    public static final long DEFAULT_MEM_BYTES = 4L << 20;
    /** Default initial reconnect/retry backoff: 100 ms. */
    public static final Duration DEFAULT_INITIAL_BACKOFF = Duration.ofMillis(100);
    /** Default maximum reconnect/retry backoff: 10 s. */
    public static final Duration DEFAULT_MAX_BACKOFF = Duration.ofSeconds(10);
    /** Default per-request retry budget on the drainer connection: 2 s. */
    public static final Duration DEFAULT_RETRY_BUDGET = Duration.ofSeconds(2);

    private final Path spoolDir;
    private final long maxBytes;
    private final Long memBytes;
    private final Long segmentBytes;
    private final SpoolPolicy fullPolicy;
    private final boolean fsync;
    private final Duration initialBackoff;
    private final Duration maxBackoff;
    private final Duration retryBudget;
    private final int compression;
    private final ConnectOptions connect;
    private final Map<String, LossyConfig> filters;

    private SpoolOptions(Path spoolDir, long maxBytes, Long memBytes, Long segmentBytes, SpoolPolicy fullPolicy,
            boolean fsync, Duration initialBackoff, Duration maxBackoff, Duration retryBudget, int compression,
            ConnectOptions connect) {
        this(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff, maxBackoff, retryBudget,
                compression, connect, Map.of());
    }

    private SpoolOptions(Path spoolDir, long maxBytes, Long memBytes, Long segmentBytes, SpoolPolicy fullPolicy,
            boolean fsync, Duration initialBackoff, Duration maxBackoff, Duration retryBudget, int compression,
            ConnectOptions connect, Map<String, LossyConfig> filters) {
        this.spoolDir = spoolDir;
        this.maxBytes = maxBytes;
        this.memBytes = memBytes;
        this.segmentBytes = segmentBytes;
        this.fullPolicy = fullPolicy;
        this.fsync = fsync;
        this.initialBackoff = initialBackoff;
        this.maxBackoff = maxBackoff;
        this.retryBudget = retryBudget;
        this.compression = compression;
        this.connect = connect;
        this.filters = filters.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(filters));
    }

    /**
     * Creates spool options storing spilled segments in {@code spoolDir} with default limits: 64 MiB max bytes,
     * 4 MiB in-memory ring, {@link SpoolPolicy#DROP_OLDEST}, and 100 ms to 10 s reconnect backoff.
     *
     * @param spoolDir local directory for CRC32C-framed spool segments (created if missing)
     * @return the options
     */
    public static SpoolOptions of(Path spoolDir) {
        Objects.requireNonNull(spoolDir, "spoolDir");
        return new SpoolOptions(spoolDir, DEFAULT_MAX_BYTES, null, null, SpoolPolicy.DROP_OLDEST, false,
                DEFAULT_INITIAL_BACKOFF, DEFAULT_MAX_BACKOFF, DEFAULT_RETRY_BUDGET, -1, ConnectOptions.defaults());
    }

    /**
     * Sets the maximum total queued bytes across the in-memory ring and on-disk segments.
     *
     * @param maxBytes positive byte limit
     * @return updated options
     */
    public SpoolOptions maxBytes(long maxBytes) {
        if (maxBytes <= 0)
            throw new IllegalArgumentException("maxBytes must be > 0: " + maxBytes);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, connect, filters);
    }

    /**
     * Sets the maximum in-memory ring bytes before spilling to disk (0 spills every write directly to disk).
     *
     * @param memBytes non-negative byte limit
     * @return updated options
     */
    public SpoolOptions memBytes(long memBytes) {
        if (memBytes < 0)
            throw new IllegalArgumentException("memBytes must be >= 0: " + memBytes);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, connect, filters);
    }

    /**
     * Sets the target size per on-disk segment file before rotating.
     *
     * @param segmentBytes positive byte limit
     * @return updated options
     */
    public SpoolOptions segmentBytes(long segmentBytes) {
        if (segmentBytes <= 0)
            throw new IllegalArgumentException("segmentBytes must be > 0: " + segmentBytes);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, connect, filters);
    }

    /**
     * Sets the overflow policy when total queued bytes would exceed {@link #maxBytes()}.
     *
     * @param policy overflow policy
     * @return updated options
     */
    public SpoolOptions fullPolicy(SpoolPolicy policy) {
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, Objects.requireNonNull(policy, "policy"),
                fsync, initialBackoff, maxBackoff, retryBudget, compression, connect, filters);
    }

    /**
     * Controls whether every disk append calls {@code fsync} (default {@code false}; combine with
     * {@link #memBytes(long) memBytes(0)} for per-write crash durability, otherwise writes stay in the in-memory
     * ring until spilled or {@link TsdbSpool#close()}). When a {@link LossyMode#SWINGDOOR} filter is set via
     * {@link TsdbSpool#setFilter(String, LossyConfig)}, its latest pending point remains in memory until the next
     * corner, {@code maxGapMs}, {@link TsdbSpool#flush()}, or {@link TsdbSpool#close()}. Segment rotation, cursor
     * checkpoints, and {@link TsdbSpool#close()} always {@code fsync}.
     *
     * @param fsync {@code true} to fsync every disk append
     * @return updated options
     */
    public SpoolOptions fsync(boolean fsync) {
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, connect, filters);
    }

    /**
     * Sets the initial delay before reconnecting or retrying after a transient failure.
     *
     * @param backoff positive duration
     * @return updated options
     */
    public SpoolOptions initialBackoff(Duration backoff) {
        Objects.requireNonNull(backoff, "backoff");
        if (backoff.isNegative() || backoff.isZero())
            throw new IllegalArgumentException("initialBackoff must be positive: " + backoff);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, backoff, maxBackoff,
                retryBudget, compression, connect);
    }

    /**
     * Sets the maximum delay cap for exponential reconnect backoff.
     *
     * @param backoff positive duration
     * @return updated options
     */
    public SpoolOptions maxBackoff(Duration backoff) {
        Objects.requireNonNull(backoff, "backoff");
        if (backoff.isNegative() || backoff.isZero())
            throw new IllegalArgumentException("maxBackoff must be positive: " + backoff);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff, backoff,
                retryBudget, compression, connect);
    }

    /**
     * Sets the per-request retry budget ({@code UNAVAILABLE}/{@code MOVED}) on the drainer connection.
     *
     * @param budget non-negative duration (zero disables inner retries)
     * @return updated options
     */
    public SpoolOptions retryBudget(Duration budget) {
        Objects.requireNonNull(budget, "budget");
        if (budget.isNegative())
            throw new IllegalArgumentException("retryBudget must be non-negative: " + budget);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, budget, compression, connect);
    }

    /**
     * Sets the zstd compression level for on-disk spool frames/batches and drained inserts (default {@code -1};
     * {@code 0} disables compression on disk and on the wire).
     *
     * @param level zstd compression level
     * @return updated options
     */
    public SpoolOptions compression(int level) {
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, level, connect, filters);
    }

    /**
     * Sets connection options (authentication, TLS/mTLS/SNI, timeouts) used by the background drainer.
     *
     * @param connect connection options
     * @return updated options
     */
    public SpoolOptions connect(ConnectOptions connect) {
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, Objects.requireNonNull(connect, "connect"), filters);
    }

    /**
     * Pre-registers a client-side deadband or swinging-door filter before the spool's drainer thread starts, ensuring
     * recovered frames are always declared on the server when drained.
     *
     * @param series series name
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR})
     * @return updated options
     */
    public SpoolOptions filter(String series, LossyConfig filterCfg) {
        Objects.requireNonNull(series, "series");
        SeriesFilter.of(filterCfg);
        Map<String, LossyConfig> next = new LinkedHashMap<>(filters);
        next.put(series, filterCfg);
        return new SpoolOptions(spoolDir, maxBytes, memBytes, segmentBytes, fullPolicy, fsync, initialBackoff,
                maxBackoff, retryBudget, compression, connect, next);
    }

    /**
     * Returns the pre-registered client-side filters configured via {@link #filter(String, LossyConfig)}.
     *
     * @return unmodifiable map of series name to declared filter config
     */
    public Map<String, LossyConfig> filters() {
        return filters;
    }

    /**
     * Returns the spool directory path.
     *
     * @return spool directory
     */
    public Path spoolDir() {
        return spoolDir;
    }

    /**
     * Returns the maximum total queued bytes.
     *
     * @return max bytes
     */
    public long maxBytes() {
        return maxBytes;
    }

    /**
     * Returns the configured in-memory ring byte limit, or {@code null} for the default.
     *
     * @return memory byte limit or {@code null}
     */
    public Long memBytes() {
        return memBytes;
    }

    /**
     * Returns the configured target segment size, or {@code null} for automatic sizing.
     *
     * @return segment byte size or {@code null}
     */
    public Long segmentBytes() {
        return segmentBytes;
    }

    /**
     * Returns the configured overflow policy.
     *
     * @return overflow policy
     */
    public SpoolPolicy fullPolicy() {
        return fullPolicy;
    }

    /**
     * Returns whether every disk append calls {@code fsync}.
     *
     * @return {@code true} if per-append fsync is enabled
     */
    public boolean fsync() {
        return fsync;
    }

    /**
     * Returns the initial reconnect backoff.
     *
     * @return initial backoff
     */
    public Duration initialBackoff() {
        return initialBackoff;
    }

    /**
     * Returns the maximum reconnect backoff.
     *
     * @return max backoff
     */
    public Duration maxBackoff() {
        return maxBackoff;
    }

    /**
     * Returns the per-request retry budget on the drainer connection.
     *
     * @return retry budget
     */
    public Duration retryBudget() {
        return retryBudget;
    }

    /**
     * Returns the zstd compression level for drained inserts.
     *
     * @return compression level
     */
    public int compression() {
        return compression;
    }

    /**
     * Returns the connection options used by the background drainer.
     *
     * @return connection options
     */
    public ConnectOptions connectOptions() {
        return connect;
    }
}
