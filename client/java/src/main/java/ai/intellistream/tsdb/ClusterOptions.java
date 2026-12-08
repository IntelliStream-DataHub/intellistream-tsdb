// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for {@link TsdbClusterClient#connect(String, ClusterOptions)}. Immutable: each setter returns a new
 * instance.
 */
public final class ClusterOptions {
    /** Default periodic background topology refresh interval (30 seconds). */
    public static final Duration DEFAULT_TOPOLOGY_REFRESH = Duration.ofSeconds(30);
    /** Default pooled idle connections kept per cluster node. */
    public static final int DEFAULT_CONNECTIONS_PER_NODE = 4;

    private static final ClusterOptions DEFAULTS = new ClusterOptions(
            ConnectOptions.defaults().reconnect(ReconnectOptions.enabled()),
            DEFAULT_TOPOLOGY_REFRESH,
            DEFAULT_CONNECTIONS_PER_NODE,
            -1,
            Duration.ofSeconds(30));

    private final ConnectOptions connectOptions;
    private final Duration topologyRefresh;
    private final int connectionsPerNode;
    private final int compression;
    private final Duration retry;

    private ClusterOptions(ConnectOptions connectOptions, Duration topologyRefresh, int connectionsPerNode,
            int compression, Duration retry) {
        this.connectOptions = connectOptions;
        this.topologyRefresh = topologyRefresh;
        this.connectionsPerNode = connectionsPerNode;
        this.compression = compression;
        this.retry = retry;
    }

    /**
     * Default cluster options: 30 s periodic topology refresh, 4 pooled connections per node, zstd compression level -1,
     * 30 s retry budget, automatic reconnect enabled.
     *
     * @return default cluster options
     */
    public static ClusterOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Sets the underlying connection options (login credentials, timeouts, TLS/mTLS/SNI, reconnect backoff).
     *
     * @param options connection options
     * @return updated cluster options
     */
    public ClusterOptions connectOptions(ConnectOptions options) {
        return new ClusterOptions(Objects.requireNonNull(options, "options"), topologyRefresh, connectionsPerNode,
                compression, retry);
    }

    /**
     * Sets the periodic background topology refresh interval. {@link Duration#ZERO} disables periodic polling while
     * keeping reactive refresh on {@code MOVED}, {@code UNAVAILABLE}, or disconnect.
     *
     * @param interval non-negative refresh interval
     * @return updated cluster options
     */
    public ClusterOptions topologyRefresh(Duration interval) {
        if (Objects.requireNonNull(interval, "interval").isNegative())
            throw new IllegalArgumentException("negative topologyRefresh " + interval);
        return new ClusterOptions(connectOptions, interval, connectionsPerNode, compression, retry);
    }

    /**
     * Sets the maximum number of idle connections pooled per cluster node.
     *
     * @param n at least 1
     * @return updated cluster options
     */
    public ClusterOptions connectionsPerNode(int n) {
        if (n < 1)
            throw new IllegalArgumentException("connectionsPerNode must be at least 1");
        return new ClusterOptions(connectOptions, topologyRefresh, n, compression, retry);
    }

    /**
     * Sets the zstd compression level for inserts ({@code 0} disables packing).
     *
     * @param level compression level
     * @return updated cluster options
     */
    public ClusterOptions compression(int level) {
        if (level < Compressor.MIN_LEVEL || level > Compressor.MAX_LEVEL)
            throw new IllegalArgumentException("zstd level " + level + " out of range");
        return new ClusterOptions(connectOptions, topologyRefresh, connectionsPerNode, level, retry);
    }

    /**
     * Sets the retry budget for {@code MOVED} and {@code UNAVAILABLE} replies ({@link Duration#ZERO} disables retries).
     *
     * @param budget non-negative retry budget
     * @return updated cluster options
     */
    public ClusterOptions retry(Duration budget) {
        if (Objects.requireNonNull(budget, "budget").isNegative())
            throw new IllegalArgumentException("negative retry " + budget);
        return new ClusterOptions(connectOptions, topologyRefresh, connectionsPerNode, compression, budget);
    }

    /**
     * Returns the connection options.
     *
     * @return connection options
     */
    public ConnectOptions connectOptions() {
        return connectOptions;
    }

    /**
     * Returns the periodic background topology refresh interval.
     *
     * @return topology refresh interval
     */
    public Duration topologyRefresh() {
        return topologyRefresh;
    }

    /**
     * Returns the maximum idle connections per node.
     *
     * @return connections per node
     */
    public int connectionsPerNode() {
        return connectionsPerNode;
    }

    /**
     * Returns the insert compression level.
     *
     * @return zstd compression level
     */
    public int compression() {
        return compression;
    }

    /**
     * Returns the retry budget.
     *
     * @return retry budget
     */
    public Duration retry() {
        return retry;
    }
}
