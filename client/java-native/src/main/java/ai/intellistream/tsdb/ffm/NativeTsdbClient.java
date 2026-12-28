// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import ai.intellistream.tsdb.Bucket;
import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.Group;
import ai.intellistream.tsdb.Latest;
import ai.intellistream.tsdb.LatestOptions;
import ai.intellistream.tsdb.LossyBound;
import ai.intellistream.tsdb.LossyConfig;
import ai.intellistream.tsdb.LossyMode;
import ai.intellistream.tsdb.SeriesFilter;
import ai.intellistream.tsdb.Order;
import ai.intellistream.tsdb.Points;
import ai.intellistream.tsdb.QueryOptions;
import ai.intellistream.tsdb.QueryStats;
import ai.intellistream.tsdb.SeriesResult;
import ai.intellistream.tsdb.Stats;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.SummaryPolicy;
import ai.intellistream.tsdb.SummaryRule;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueFilter;
import ai.intellistream.tsdb.ValuePoints;
import ai.intellistream.tsdb.ValueType;
import ai.intellistream.tsdb.ValuesConsumer;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static ai.intellistream.tsdb.ffm.NativeClientLib.BUCKET;
import static ai.intellistream.tsdb.ffm.NativeClientLib.GROUP;
import static ai.intellistream.tsdb.ffm.NativeClientLib.LATEST;
import static ai.intellistream.tsdb.ffm.NativeClientLib.LATEST_OPTS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LATEST_KIND;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LATEST_STATUS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LATEST_TS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LATEST_TYPE;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LATEST_V;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LOPTS_END;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LOPTS_ENDS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LOPTS_THREADS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_LOPTS_WITH_NULLS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_CONNECT_MS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_PASSWORD;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_PASSWORD_FILE;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_RDMA;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_RDMA_DEV;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_RDMA_POLL_US;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_REQUIRE_AUTH;
import static ai.intellistream.tsdb.ffm.NativeClientLib.OFF_OPTS_USER;
import static ai.intellistream.tsdb.ffm.NativeClientLib.POINTS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.PTR;
import static ai.intellistream.tsdb.ffm.NativeClientLib.QUERY_OPTS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.QUERY_STATS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.SIZE_T;
import static ai.intellistream.tsdb.ffm.NativeClientLib.STATS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.TSDBC_OPTIONS;
import static ai.intellistream.tsdb.ffm.NativeClientLib.VALUES;
import static ai.intellistream.tsdb.ffm.NativeClientLib.rethrow;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;
import static java.lang.foreign.ValueLayout.JAVA_FLOAT;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Java 22+ Panama FFM network client for {@code tsdbd}, backed by the Apache-2.0 native C library
 * {@code libtsdbclient.so}.
 *
 * <p>Shares all public value types ({@link Points}, {@link Column}, {@link Bucket}, {@link Group}, {@link Latest},
 * {@link ValuePoints}, {@link TsdbException}, {@link Status}) with the pure-Java {@link TsdbClient}, while adding
 * InfiniBand/RoCE RDMA verbs transport ({@link NativeConnectOptions.RdmaMode}) and offloading wire framing,
 * delta-varint packing, and zstd compression directly to native C without per-call off-heap allocation churn.
 *
 * <p>Like {@code tsdbc} and {@link TsdbClient}, one instance represents one connection and must be used by one
 * thread at a time (open one per thread or borrow from a pool).
 */
public final class NativeTsdbClient implements AutoCloseable {
    /** Default port of {@code tsdbd}. */
    public static final int DEFAULT_PORT = TsdbClient.DEFAULT_PORT;
    /** Chunk size handed to a {@link ValuesConsumer}. */
    public static final int CHUNK = 16384;

    private static final int NAME_BUF_SIZE = 4096;
    private static final int MAX_LATEST_IDS = 1 << 20;

    private final Object closeMu = new Object();
    private volatile MemorySegment handle; /* tsdbc *; null once destroyed */
    private volatile boolean closing;
    private int inUse;
    private boolean destroyed;
    private Arena fixedArena;
    private Scratch scratch;

    /* Pre-allocated off-heap scratch slots (zero per-call Arena/malloc overhead) */
    private MemorySegment outId;
    private MemorySegment outInt;
    private MemorySegment outPtr;
    private MemorySegment outSize;
    private MemorySegment queryOpts;
    private MemorySegment pointsSlot;
    private MemorySegment valuesSlot;
    private MemorySegment latestOpts;
    private MemorySegment latestSingleId;
    private MemorySegment latestSingleOut;
    private MemorySegment queryStatsSlot;
    private MemorySegment statsSlot;
    private MemorySegment groupSlot;
    private MemorySegment nameBuf;

    private NativeTsdbClient(MemorySegment handle) {
        Arena a = Arena.ofShared();
        Scratch sc = null;
        try {
            this.outId = a.allocate(JAVA_LONG);
            this.outInt = a.allocate(JAVA_INT);
            this.outPtr = a.allocate(PTR);
            this.outSize = a.allocate(SIZE_T);
            this.queryOpts = a.allocate(QUERY_OPTS);
            this.pointsSlot = a.allocate(POINTS);
            this.valuesSlot = a.allocate(VALUES);
            this.latestOpts = a.allocate(LATEST_OPTS);
            this.latestSingleId = a.allocate(JAVA_LONG);
            this.latestSingleOut = a.allocate(LATEST);
            this.queryStatsSlot = a.allocate(QUERY_STATS);
            this.statsSlot = a.allocate(STATS);
            this.groupSlot = a.allocate(GROUP);
            this.nameBuf = a.allocate(NAME_BUF_SIZE);
            sc = new Scratch();
        } catch (Throwable t) {
            if (sc != null)
                sc.close();
            a.close();
            closeRaw(handle);
            throw t;
        }
        this.handle = handle;
        this.fixedArena = a;
        this.scratch = sc;
    }

    // ------------------------------------------------------------------------------------------------ connecting

    /**
     * Connects to {@code tsdbd} at {@code host:port} with default options (plain TCP, no login).
     *
     * @param host host name or IP address
     * @param port TCP port
     * @return the connected client
     * @throws TsdbException if the connection or handshake fails
     */
    public static NativeTsdbClient connect(String host, int port) throws TsdbException {
        return connect(host, port, NativeConnectOptions.defaults());
    }

    /**
     * Connects to {@code tsdbd} at {@code host:port} with explicit options (RDMA mode, auth, timeouts, compression).
     *
     * @param host host name or IP address
     * @param port TCP port
     * @param options connection options, or {@code null} for defaults
     * @return the connected client
     * @throws TsdbException if the connection, login, or RDMA upgrade fails
     */
    public static NativeTsdbClient connect(String host, int port, NativeConnectOptions options) throws TsdbException {
        Objects.requireNonNull(host, "host");
        checkCString(host, "host");
        if (port <= 0 || port > 65535)
            throw new IllegalArgumentException("invalid port: " + port);
        NativeConnectOptions opts = options == null ? NativeConnectOptions.defaults() : options;
        opts.validate();
        NativeClientLib.ensureAvailable();

        MemorySegment h;
        int rc;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment cOpts = encodeOptions(a, opts);
            MemorySegment out = a.allocate(PTR);
            try {
                rc = (int) NativeClientLib.CONNECT_OPTS.invokeExact(a.allocateFrom(host), port, cOpts, out);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            h = out.get(PTR, 0);
        }
        if (rc != 0)
            throw new TsdbException(rc, host + ":" + port, null);
        return finishConnect(h, opts);
    }

    /**
     * Connects to a comma-separated list of cluster nodes ({@code "host:port,host:port,..."}).
     *
     * @param nodes comma-separated endpoints
     * @return the connected client
     * @throws TsdbException if no node answers or login fails
     */
    public static NativeTsdbClient connectNodes(String nodes) throws TsdbException {
        return connectNodes(nodes, NativeConnectOptions.defaults());
    }

    /**
     * Connects to a comma-separated list of cluster nodes with explicit options.
     *
     * @param nodes comma-separated endpoints
     * @param options connection options, or {@code null} for defaults
     * @return the connected client
     * @throws TsdbException if no node answers or login fails
     */
    public static NativeTsdbClient connectNodes(String nodes, NativeConnectOptions options) throws TsdbException {
        Objects.requireNonNull(nodes, "nodes");
        checkCString(nodes, "nodes");
        NativeConnectOptions opts = options == null ? NativeConnectOptions.defaults() : options;
        opts.validate();
        NativeClientLib.ensureAvailable();

        MemorySegment h;
        int rc;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment cOpts = encodeOptions(a, opts);
            MemorySegment out = a.allocate(PTR);
            try {
                rc = (int) NativeClientLib.CONNECT_NODES.invokeExact(a.allocateFrom(nodes), cOpts, out);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            h = out.get(PTR, 0);
        }
        if (rc != 0)
            throw new TsdbException(rc, nodes, null);
        return finishConnect(h, opts);
    }

    private static NativeTsdbClient finishConnect(MemorySegment h, NativeConnectOptions opts) throws TsdbException {
        NativeTsdbClient client = new NativeTsdbClient(h);
        try {
            if (!opts.requestTimeout().isZero())
                client.setRequestTimeout(opts.requestTimeout());
            if (opts.compressionLevel() != NativeConnectOptions.DEFAULT_COMPRESSION_LEVEL)
                client.setCompression(opts.compressionLevel());
            if (!opts.retryBudget().equals(NativeConnectOptions.DEFAULT_RETRY_BUDGET))
                client.setRetry(opts.retryBudget());
            return client;
        } catch (Throwable t) {
            client.close();
            if (t instanceof TsdbException te)
                throw te;
            throw rethrow(t);
        }
    }

    private static MemorySegment encodeOptions(Arena a, NativeConnectOptions opts) {
        MemorySegment c = a.allocate(TSDBC_OPTIONS).fill((byte) 0);
        if (opts.user() != null)
            c.set(PTR, OFF_OPTS_USER, a.allocateFrom(opts.user()));
        if (opts.passwordInternal() != null)
            c.set(PTR, OFF_OPTS_PASSWORD, a.allocateFrom(opts.passwordInternal()));
        if (opts.passwordFile() != null)
            c.set(PTR, OFF_OPTS_PASSWORD_FILE, a.allocateFrom(opts.passwordFile().toString()));
        long connectMs = opts.connectTimeout().toMillis();
        // tsdb_client.h: 0 = default 10s, <0 = wait as long as kernel does
        int cMs = opts.connectTimeout().isZero() ? -1 : (int) Math.max(1L, Math.min(Integer.MAX_VALUE, connectMs));
        c.set(JAVA_INT, OFF_OPTS_CONNECT_MS, cMs);
        c.set(JAVA_INT, OFF_OPTS_REQUIRE_AUTH, opts.requireAuth() ? 1 : 0);
        c.set(JAVA_INT, OFF_OPTS_RDMA, opts.rdmaMode().code());
        if (opts.rdmaDev() != null)
            c.set(PTR, OFF_OPTS_RDMA_DEV, a.allocateFrom(opts.rdmaDev()));
        c.set(JAVA_INT, OFF_OPTS_RDMA_POLL_US, opts.rdmaPollUs());
        return c;
    }

    // ------------------------------------------------------------------------------------------------ lifecycle

    /**
     * Closes the connection (waiting for any pipelined inserts first) and releases native scratch memory. Idempotent.
     *
     * <p>If another thread (or a re-entrant streaming callback) is currently inside a native call, the actual
     * {@code tsdbc_close} and arena release are deferred until that call returns, preventing native use-after-free.
     */
    @Override
    public void close() {
        boolean doDestroy = false;
        synchronized (closeMu) {
            if (closing)
                return;
            closing = true;
            if (inUse == 0 && !destroyed) {
                destroyed = true;
                doDestroy = true;
            }
        }
        if (doDestroy)
            destroyNative();
    }

    private void destroyNative() {
        MemorySegment h = handle;
        handle = null;
        try {
            closeRaw(h);
        } finally {
            if (scratch != null) {
                scratch.close();
                scratch = null;
            }
            if (fixedArena != null) {
                fixedArena.close();
                fixedArena = null;
            }
        }
    }

    private static void closeRaw(MemorySegment h) {
        if (h == null || h.address() == 0)
            return;
        try {
            NativeClientLib.CLOSE.invokeExact(h);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /**
     * Whether this client is still open.
     *
     * @return {@code false} after {@link #close()}
     */
    public boolean isOpen() {
        return !closing && handle != null;
    }

    /**
     * Whether this connection is currently running over RDMA verbs.
     *
     * @return {@code true} for RDMA verbs, {@code false} for TCP
     * @throws TsdbException if the client is closed
     */
    public boolean isRdma() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            try {
                return ((int) NativeClientLib.IS_RDMA.invokeExact(h)) != 0;
            } catch (Throwable t) {
                throw rethrow(t);
            }
        } finally {
            leaveHandle();
        }
    }

    /**
     * Active transport name: {@code "rdma"} or {@code "tcp"}.
     *
     * @return {@code "rdma"} if upgraded to RDMA verbs, else {@code "tcp"}
     * @throws TsdbException if the client is closed
     */
    public String transportName() throws TsdbException {
        return isRdma() ? "rdma" : "tcp";
    }

    /**
     * Negotiated wire protocol version from HELLO.
     *
     * @return protocol version (0 if the connection failed)
     * @throws TsdbException if the client is closed
     */
    public int serverVersion() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            try {
                return (int) NativeClientLib.SERVER_VERSION.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
        } finally {
            leaveHandle();
        }
    }

    /**
     * Total bytes written to the server on this connection, frame headers included.
     *
     * @return wire bytes sent
     * @throws TsdbException if the client is closed
     */
    public long bytesSent() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            try {
                return (long) NativeClientLib.BYTES_SENT.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets zstd wire compression level for inserts ({@code 0} sends plain arrays; {@code -1} is the default).
     *
     * @param level zstd level or {@code 0}
     * @throws TsdbException with {@link Status#ERR_INVALID} for an out-of-range level
     */
    public void setCompression(int level) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SET_COMPRESSION.invokeExact(h, level);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setCompression");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets the per-request send/receive timeout ({@link Duration#ZERO} waits forever).
     *
     * @param timeout non-negative timeout
     * @throws TsdbException on invalid argument or socket error
     */
    public void setRequestTimeout(Duration timeout) throws TsdbException {
        if (Objects.requireNonNull(timeout, "timeout").isNegative())
            throw new IllegalArgumentException("negative timeout: " + timeout);
        MemorySegment h = enterHandle();
        try {
            int ms = timeout.isZero() ? 0 : (int) Math.max(1L, Math.min(Integer.MAX_VALUE, timeout.toMillis()));
            int rc;
            try {
                rc = (int) NativeClientLib.SET_TIMEOUT.invokeExact(h, ms);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setRequestTimeout");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets the retry budget for cluster {@code MOVED}/{@code UNAVAILABLE} replies ({@link Duration#ZERO} disables).
     *
     * @param budget non-negative budget
     * @throws TsdbException with {@link Status#ERR_INVALID} if requests are in flight when disabling retries
     */
    public void setRetry(Duration budget) throws TsdbException {
        if (Objects.requireNonNull(budget, "budget").isNegative())
            throw new IllegalArgumentException("negative budget: " + budget);
        MemorySegment h = enterHandle();
        try {
            int ms = budget.isZero() ? 0 : (int) Math.max(1L, Math.min(Integer.MAX_VALUE, budget.toMillis()));
            int rc;
            try {
                rc = (int) NativeClientLib.SET_RETRY.invokeExact(h, ms);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setRetry");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Lightweight round-trip liveness check against the server (works for any authenticated user and {@code --no-auth},
     * with zero off-heap allocation).
     *
     * @throws TsdbException if the connection is closed or the server does not answer
     */
    public void ping() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.LAST_QUERY_STATS.invokeExact(h, queryStatsSlot);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "ping");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Server-side statistics of the previous query on this connection.
     *
     * @return query statistics
     * @throws TsdbException on transport error
     */
    public QueryStats lastQueryStats() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.LAST_QUERY_STATS.invokeExact(h, queryStatsSlot);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "lastQueryStats");
            return new QueryStats(
                    queryStatsSlot.get(JAVA_DOUBLE, 0),
                    queryStatsSlot.get(JAVA_LONG, 8),
                    queryStatsSlot.get(JAVA_LONG, 16),
                    queryStatsSlot.get(JAVA_LONG, 24),
                    queryStatsSlot.get(JAVA_LONG, 32),
                    queryStatsSlot.get(JAVA_LONG, 40),
                    queryStatsSlot.get(JAVA_LONG, 48),
                    queryStatsSlot.get(JAVA_LONG, 56),
                    queryStatsSlot.get(JAVA_LONG, 64),
                    queryStatsSlot.get(JAVA_LONG, 72),
                    queryStatsSlot.get(JAVA_LONG, 80),
                    queryStatsSlot.get(JAVA_DOUBLE, 88),
                    queryStatsSlot.get(JAVA_DOUBLE, 96),
                    queryStatsSlot.get(JAVA_INT, 104),
                    queryStatsSlot.get(JAVA_LONG, 112),
                    queryStatsSlot.get(JAVA_LONG, 120));
        } finally {
            leaveHandle();
        }
    }

    /**
     * Storage statistics of the server's database.
     *
     * @return storage statistics
     * @throws TsdbException on transport or permission error
     */
    public Stats stats() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.STATS_CALL.invokeExact(h, statsSlot);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "stats");
            return new Stats(
                    statsSlot.get(JAVA_LONG, 0),
                    statsSlot.get(JAVA_LONG, 8),
                    statsSlot.get(JAVA_LONG, 16),
                    statsSlot.get(JAVA_LONG, 24),
                    statsSlot.get(JAVA_LONG, 32),
                    statsSlot.get(JAVA_LONG, 40),
                    statsSlot.get(JAVA_LONG, 48),
                    statsSlot.get(JAVA_LONG, 56));
        } finally {
            leaveHandle();
        }
    }

    /**
     * Commits pending WAL records on the server.
     *
     * @throws TsdbException on server or transport error
     */
    public void commit() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.COMMIT.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "commit");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Flushes memtables to part files on the server.
     *
     * @throws TsdbException on server or transport error
     */
    public void flush() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.FLUSH.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "flush");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Triggers compaction on the server.
     *
     * @throws TsdbException on server or transport error
     */
    public void optimize() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.OPTIMIZE.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "optimize");
        } finally {
            leaveHandle();
        }
    }

    // ------------------------------------------------------------------------------------------------ series

    /**
     * Gets or creates a float32 series.
     *
     * @param name series name
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long series(String name) throws TsdbException {
        return series(name, true);
    }

    /**
     * Looks up a series, creating a float32 one if {@code create} is {@code true}.
     *
     * @param name series name
     * @param create whether to create if missing
     * @return series id
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} if missing and {@code create} is {@code false}
     */
    public long series(String name, boolean create) throws TsdbException {
        checkName(name, "series");
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                MemorySegment cName = cString(scratch, name);
                rc = (int) NativeClientLib.SERIES.invokeExact(h, cName, create ? 1 : 0, outId);
                if (rc == 0)
                    return outId.get(JAVA_LONG, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            throw new TsdbException(rc, name, null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Gets or creates a typed series (convenience alias for {@link #seriesCreate(String, ValueType)}).
     *
     * @param name series name
     * @param type value type
     * @return series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type
     */
    public long series(String name, ValueType type) throws TsdbException {
        return seriesCreate(name, type, null);
    }

    /**
     * Gets or creates a typed series in the default volume.
     *
     * @param name series name
     * @param type value type
     * @return series id
     * @throws TsdbException with {@link Status#ERR_INVALID} if the series exists with another type
     */
    public long seriesCreate(String name, ValueType type) throws TsdbException {
        return seriesCreate(name, type, null);
    }

    /**
     * Gets or creates a typed series in volume {@code path}.
     *
     * @param name series name
     * @param type value type
     * @param path volume directory, or {@code null} for the default volume
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long seriesCreate(String name, ValueType type, String path) throws TsdbException {
        return seriesCreate(name, type, path, false);
    }

    /**
     * Gets or creates a typed series in volume {@code path}, with optional unique timestamps.
     *
     * @param name series name
     * @param type value type
     * @param path volume directory, or {@code null} for the default volume
     * @param uniqueTimestamps if {@code true}, enforce unique timestamps (last-write-wins)
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long seriesCreate(String name, ValueType type, String path, boolean uniqueTimestamps) throws TsdbException {
        return seriesCreateEx(name, type, path, uniqueTimestamps ? ai.intellistream.tsdb.TsdbClient.SERIES_UNIQUE_TS : 0);
    }

    /**
     * Gets or creates a typed series with explicit {@code flags} in volume {@code path}.
     *
     * @param name series name
     * @param type value type
     * @param path volume directory, or {@code null} for the default volume
     * @param flags immutable series flags bitmask (0 or {@link ai.intellistream.tsdb.TsdbClient#SERIES_UNIQUE_TS})
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long seriesCreateEx(String name, ValueType type, String path, int flags) throws TsdbException {
        checkName(name, "series");
        Objects.requireNonNull(type, "type");
        checkCString(path, "volume path");
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                MemorySegment cName = cString(scratch, name);
                MemorySegment cPath = path == null ? MemorySegment.NULL : cString(scratch, path);
                rc = (int) NativeClientLib.SERIES_CREATE_EX.invokeExact(h, cName, type.code(), cPath, flags, outId);
                if (rc == 0)
                    return outId.get(JAVA_LONG, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            throw new TsdbException(rc, name, null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Looks up the immutable series flags bitmask of a series id.
     *
     * @param id series id
     * @return series flags bitmask
     * @throws TsdbException on server or transport error
     */
    public int seriesFlags(long id) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_FLAGS.invokeExact(h, id, outInt);
                if (rc == 0)
                    return outInt.get(JAVA_INT, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "series " + Long.toUnsignedString(id), null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}).
     *
     * @param name series name
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long counterCreate(String name) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, null, 0);
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}) in volume {@code path}.
     *
     * @param name series name
     * @param path volume directory, or {@code null} for the default volume
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long counterCreate(String name, String path) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, path, 0);
    }

    /**
     * Adds {@code delta} to counter {@code series} at timestamp {@code ts} (ms since the epoch).
     *
     * @param series counter series id
     * @param ts timestamp in ms since the epoch
     * @param delta signed delta
     * @throws TsdbException on server or transport error
     */
    public void counterAdd(long series, long ts, long delta) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.COUNTER_ADD.invokeExact(h, series, ts, delta);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "counterAdd");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Increments counter {@code series} by {@code +1} at timestamp {@code ts}.
     *
     * @param series counter series id
     * @param ts timestamp in ms since the epoch
     * @throws TsdbException on server or transport error
     */
    public void counterIncrement(long series, long ts) throws TsdbException {
        counterAdd(series, ts, 1L);
    }

    /**
     * Adds a batch of {@code deltas} to counter {@code series} at {@code timestamps}.
     *
     * @param series counter series id
     * @param timestamps ms since the epoch
     * @param deltas signed deltas (same length as {@code timestamps})
     * @throws IllegalArgumentException if lengths differ
     * @throws TsdbException on server or transport error
     */
    public void counterAddBatch(long series, long[] timestamps, long[] deltas) throws TsdbException {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(deltas, "deltas");
        if (timestamps.length != deltas.length)
            throw new IllegalArgumentException("timestamps and deltas differ in length");
        if (timestamps.length == 0)
            return;
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                MemorySegment tsSeg = copyLongs(scratch, timestamps, 0, timestamps.length);
                MemorySegment dSeg = copyLongs(scratch, deltas, 0, deltas.length);
                rc = (int) NativeClientLib.COUNTER_ADD_BATCH.invokeExact(h, series, tsSeg, dSeg,
                        (long) timestamps.length);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            check(rc, "counterAddBatch");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Returns the clamped {@code long} range total of counter {@code series} in {@code [start, end)}, or {@code 0}
     * if empty.
     *
     * @param series counter series id
     * @param start inclusive start ms (or {@link Long#MIN_VALUE})
     * @param end exclusive end ms (or {@link Long#MAX_VALUE})
     * @return clamped sum over {@code [start, end)}, or {@code 0} if empty
     * @throws TsdbException on server or transport error
     */
    public long counterTotal(long series, long start, long end) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.COUNTER_TOTAL.invokeExact(h, series, start, end, outId);
                if (rc == 0)
                    return outId.get(JAVA_LONG, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "counterTotal", null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Gets or creates a float32 series in volume {@code path}.
     *
     * @param name series name
     * @param path volume directory
     * @return series id
     * @throws TsdbException on server or transport error
     */
    public long seriesAt(String name, String path) throws TsdbException {
        checkName(name, "series");
        Objects.requireNonNull(path, "path");
        checkCString(path, "volume path");
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                MemorySegment cName = cString(scratch, name);
                MemorySegment cPath = cString(scratch, path);
                rc = (int) NativeClientLib.SERIES_AT.invokeExact(h, cName, cPath, outId);
                if (rc == 0)
                    return outId.get(JAVA_LONG, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            throw new TsdbException(rc, name, null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Looks up the name of a series id.
     *
     * @param id series id
     * @return series name
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown id
     */
    public String seriesName(long id) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_NAME.invokeExact(h, id, nameBuf, (long) NAME_BUF_SIZE);
                if (rc == 0)
                    return nameBuf.getString(0);
                if (rc == Status.ERR_INVALID) {
                    MemorySegment big = scratch.allocate(65536);
                    try {
                        rc = (int) NativeClientLib.SERIES_NAME.invokeExact(h, id, big, 65536L);
                        if (rc == 0)
                            return big.getString(0);
                    } finally {
                        scratch.reset();
                    }
                }
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "series " + Long.toUnsignedString(id), null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Looks up the {@link ValueType} of a series id.
     *
     * @param id series id
     * @return its value type
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown id
     */
    public ValueType seriesType(long id) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_TYPE.invokeExact(h, id, outInt);
                if (rc == 0)
                    return typeOf(outInt.get(JAVA_INT, 0));
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "series " + Long.toUnsignedString(id), null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Gets or creates a state code in the dictionary of a state series' volume.
     *
     * @param series state series id
     * @param name state name
     * @return state code
     * @throws TsdbException on server or transport error
     */
    public int state(long series, String name) throws TsdbException {
        return stateCode(series, name, true);
    }

    /**
     * Looks up an existing state code.
     *
     * @param series state series id
     * @param name state name
     * @return state code
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} if missing
     */
    public int stateLookup(long series, String name) throws TsdbException {
        return stateCode(series, name, false);
    }

    private int stateCode(long series, String name, boolean create) throws TsdbException {
        checkName(name, "state");
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                MemorySegment cName = cString(scratch, name);
                rc = create
                        ? (int) NativeClientLib.STATE.invokeExact(h, series, cName, outInt)
                        : (int) NativeClientLib.STATE_LOOKUP.invokeExact(h, series, cName, outInt);
                if (rc == 0)
                    return outInt.get(JAVA_INT, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            throw new TsdbException(rc, name, null);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Looks up the state name for a code.
     *
     * @param series state series id
     * @param code state code
     * @return state name
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} for an unknown code
     */
    public String stateName(long series, int code) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.STATE_NAME.invokeExact(h, series, code, nameBuf, (long) NAME_BUF_SIZE);
                if (rc == 0)
                    return nameBuf.getString(0);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "state " + Integer.toUnsignedString(code), null);
        } finally {
            leaveHandle();
        }
    }

    // ------------------------------------------------------------------------------------------------ inserts

    /**
     * Inserts float32 points into one series and waits for server acknowledgement.
     *
     * @param seriesId series id
     * @param ts timestamps in ms since the epoch
     * @param values float32 values
     * @throws TsdbException on server or transport error
     */
    public void insert(long seriesId, long[] ts, float[] values) throws TsdbException {
        insert(seriesId, ts, values, 0, ts.length);
    }

    /**
     * Inserts a slice of float32 points into one series synchronously.
     *
     * @param seriesId series id
     * @param ts timestamps array
     * @param values values array
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on server or transport error
     */
    public void insert(long seriesId, long[] ts, float[] values, int offset, int length) throws TsdbException {
        insertFloatSeries(seriesId, ts, values, offset, length, false);
    }

    /**
     * Inserts float32 points across multiple series synchronously.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values float32 values per row
     * @throws TsdbException on server or transport error
     */
    public void insert(long[] seriesIds, long[] ts, float[] values) throws TsdbException {
        insert(seriesIds, ts, values, 0, ts.length);
    }

    /**
     * Inserts a slice of float32 points across multiple series synchronously.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values float32 values per row
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on server or transport error
     */
    public void insert(long[] seriesIds, long[] ts, float[] values, int offset, int length) throws TsdbException {
        insertFloatMany(seriesIds, ts, values, offset, length, false);
    }

    /**
     * Pipelines a float32 insert into one series without waiting for acknowledgement; call {@link #await()} to collect
     * acknowledgements and errors.
     *
     * @param seriesId series id
     * @param ts timestamps in ms since the epoch
     * @param values float32 values
     * @throws TsdbException on transport error
     */
    public void insertAsync(long seriesId, long[] ts, float[] values) throws TsdbException {
        insertAsync(seriesId, ts, values, 0, ts.length);
    }

    /**
     * Pipelines a slice of float32 points into one series.
     *
     * @param seriesId series id
     * @param ts timestamps array
     * @param values values array
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on transport error
     */
    public void insertAsync(long seriesId, long[] ts, float[] values, int offset, int length) throws TsdbException {
        insertFloatSeries(seriesId, ts, values, offset, length, true);
    }

    /**
     * Pipelines float32 points across multiple series.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values float32 values per row
     * @throws TsdbException on transport error
     */
    public void insertAsync(long[] seriesIds, long[] ts, float[] values) throws TsdbException {
        insertAsync(seriesIds, ts, values, 0, ts.length);
    }

    /**
     * Pipelines a slice of float32 points across multiple series.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values float32 values per row
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on transport error
     */
    public void insertAsync(long[] seriesIds, long[] ts, float[] values, int offset, int length) throws TsdbException {
        insertFloatMany(seriesIds, ts, values, offset, length, true);
    }

    private void insertFloatSeries(long seriesId, long[] ts, float[] values, int off, int len, boolean async)
            throws TsdbException {
        Objects.checkFromIndexSize(off, len, ts.length);
        Objects.checkFromIndexSize(off, len, values.length);
        MemorySegment h = enterHandle();
        try {
            if (len == 0)
                return;
            int rc;
            try {
                MemorySegment tsSeg = copyLongs(scratch, ts, off, len);
                MemorySegment valSeg = copyFloats(scratch, values, off, len);
                rc = async
                        ? (int) NativeClientLib.INSERT_SERIES_ASYNC.invokeExact(h, seriesId, tsSeg, valSeg, (long) len)
                        : (int) NativeClientLib.INSERT_SERIES.invokeExact(h, seriesId, tsSeg, valSeg, (long) len);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            check(rc, async ? "insertAsync" : "insert");
        } finally {
            leaveHandle();
        }
    }

    private void insertFloatMany(long[] sids, long[] ts, float[] values, int off, int len, boolean async)
            throws TsdbException {
        Objects.checkFromIndexSize(off, len, sids.length);
        Objects.checkFromIndexSize(off, len, ts.length);
        Objects.checkFromIndexSize(off, len, values.length);
        MemorySegment h = enterHandle();
        try {
            if (len == 0)
                return;
            int rc;
            try {
                MemorySegment sSeg = copyLongs(scratch, sids, off, len);
                MemorySegment tsSeg = copyLongs(scratch, ts, off, len);
                MemorySegment valSeg = copyFloats(scratch, values, off, len);
                rc = async
                        ? (int) NativeClientLib.INSERT_ASYNC.invokeExact(h, sSeg, tsSeg, valSeg, (long) len)
                        : (int) NativeClientLib.INSERT.invokeExact(h, sSeg, tsSeg, valSeg, (long) len);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            check(rc, async ? "insertAsync" : "insert");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Waits for all pipelined {@code insertAsync} / {@code insertValuesAsync} acknowledgements and throws the first
     * server or transport error, if any.
     *
     * @throws TsdbException if any pipelined insert failed or the connection is closed
     */
    public void await() throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.WAIT.invokeExact(h);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "await");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Inserts typed values (with optional nulls) into one series synchronously.
     *
     * @param seriesId series id
     * @param ts timestamps
     * @param values column of the series' value type
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long seriesId, long[] ts, Column values) throws TsdbException {
        insertValues(seriesId, ts, values, 0, ts.length);
    }

    /**
     * Inserts a slice of typed values into one series synchronously.
     *
     * @param seriesId series id
     * @param ts timestamps
     * @param values column of the series' value type
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long seriesId, long[] ts, Column values, int offset, int length) throws TsdbException {
        insertColumn(null, seriesId, ts, values, offset, length, false);
    }

    /**
     * Inserts float64 values directly into one series without allocating a {@link Column} wrapper.
     *
     * @param seriesId float64 series id
     * @param ts timestamps
     * @param values float64 values
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long seriesId, long[] ts, double[] values) throws TsdbException {
        insertValues(seriesId, ts, Column.ofDoubles(values));
    }

    /**
     * Inserts int64 values directly into one series without allocating a {@link Column} wrapper.
     *
     * @param seriesId int64 series id
     * @param ts timestamps
     * @param values int64 values
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long seriesId, long[] ts, long[] values) throws TsdbException {
        insertValues(seriesId, ts, Column.ofLongs(values));
    }

    /**
     * Alias for {@link #insertValues(long, long[], Column)} matching {@link TsdbClient#insertSeriesValues}.
     *
     * @param seriesId series id
     * @param ts timestamps
     * @param values column
     * @throws TsdbException on server or transport error
     */
    public void insertSeriesValues(long seriesId, long[] ts, Column values) throws TsdbException {
        insertValues(seriesId, ts, values, 0, ts.length);
    }

    /**
     * Pipelines typed values into one series.
     *
     * @param seriesId series id
     * @param ts timestamps
     * @param values column
     * @throws TsdbException on transport error
     */
    public void insertValuesAsync(long seriesId, long[] ts, Column values) throws TsdbException {
        insertValuesAsync(seriesId, ts, values, 0, ts.length);
    }

    /**
     * Pipelines a slice of typed values into one series.
     *
     * @param seriesId series id
     * @param ts timestamps
     * @param values column
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on transport error
     */
    public void insertValuesAsync(long seriesId, long[] ts, Column values, int offset, int length)
            throws TsdbException {
        insertColumn(null, seriesId, ts, values, offset, length, true);
    }

    /**
     * Inserts typed values across multiple series synchronously.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values column
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long[] seriesIds, long[] ts, Column values) throws TsdbException {
        insertValues(seriesIds, ts, values, 0, ts.length);
    }

    /**
     * Inserts a slice of typed values across multiple series synchronously.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values column
     * @param offset first index
     * @param length number of points
     * @throws TsdbException on server or transport error
     */
    public void insertValues(long[] seriesIds, long[] ts, Column values, int offset, int length) throws TsdbException {
        insertColumn(Objects.requireNonNull(seriesIds, "seriesIds"), 0L, ts, values, offset, length, false);
    }

    /**
     * Pipelines typed values across multiple series.
     *
     * @param seriesIds series id per row
     * @param ts timestamps per row
     * @param values column
     * @throws TsdbException on transport error
     */
    public void insertValuesAsync(long[] seriesIds, long[] ts, Column values) throws TsdbException {
        insertColumn(Objects.requireNonNull(seriesIds, "seriesIds"), 0L, ts, values, 0, ts.length, true);
    }

    private void insertColumn(long[] many, long one, long[] ts, Column col, int off, int n, boolean async)
            throws TsdbException {
        Objects.requireNonNull(col, "values");
        Objects.checkFromIndexSize(off, n, ts.length);
        Objects.checkFromIndexSize(off, n, col.size());
        if (many != null)
            Objects.checkFromIndexSize(off, n, many.length);
        MemorySegment h = enterHandle();
        try {
            if (n == 0)
                return;
            int rc;
            try {
                MemorySegment tsSeg = copyLongs(scratch, ts, off, n);
                valuesSlot.set(JAVA_INT, 0, col.type().code());
                valuesSlot.set(JAVA_INT, 4, 0);
                valuesSlot.set(PTR, 8, copyColumnValues(scratch, col, off, n));
                valuesSlot.set(PTR, 16, encodeValidity(scratch, col, off, n));
                if (many != null) {
                    MemorySegment sSeg = copyLongs(scratch, many, off, n);
                    rc = async
                            ? (int) NativeClientLib.INSERT_VALUES_ASYNC.invokeExact(h, sSeg, tsSeg, valuesSlot, (long) n)
                            : (int) NativeClientLib.INSERT_VALUES.invokeExact(h, sSeg, tsSeg, valuesSlot, (long) n);
                } else {
                    rc = async
                            ? (int) NativeClientLib.INSERT_SERIES_VALUES_ASYNC.invokeExact(
                                    h, one, tsSeg, valuesSlot, (long) n)
                            : (int) NativeClientLib.INSERT_SERIES_VALUES.invokeExact(h, one, tsSeg, valuesSlot, (long) n);
                }
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            check(rc, async ? "insertValuesAsync" : "insertValues");
        } finally {
            leaveHandle();
        }
    }

    private static MemorySegment copyColumnValues(SegmentAllocator a, Column c, int off, int n) {
        return switch (c.type()) {
            case FLOAT32 -> copyFloats(a, c.floats(), off, n);
            case FLOAT64 -> copyDoubles(a, c.doubles(), off, n);
            case INT64, COUNTER -> copyLongs(a, c.longs(), off, n);
            case BOOL -> {
                boolean[] b = c.bools();
                MemorySegment m = a.allocate(n, 1);
                for (int i = 0; i < n; i++)
                    m.set(JAVA_BYTE, i, (byte) (b[off + i] ? 1 : 0));
                yield m;
            }
            case STATE -> copyInts(a, c.states(), off, n);
        };
    }

    private static MemorySegment encodeValidity(SegmentAllocator a, Column c, int off, int n) {
        if (!c.hasNulls())
            return MemorySegment.NULL;
        BitSet nulls = c.nulls();
        int first = nulls.nextSetBit(off);
        if (first < 0 || first >= off + n)
            return MemorySegment.NULL;
        int nb = (n + 7) >>> 3;
        MemorySegment m = a.allocate(nb, 1).fill((byte) 0xff);
        for (int i = first; i >= 0 && i < off + n; i = nulls.nextSetBit(i + 1)) {
            int idx = i - off;
            int byteIdx = idx >>> 3;
            byte cur = m.get(JAVA_BYTE, byteIdx);
            m.set(JAVA_BYTE, byteIdx, (byte) (cur & ~(1 << (idx & 7))));
        }
        return m;
    }

    // ------------------------------------------------------------------------------------------------ queries: latest

    /**
     * Queries the newest non-null row of a single series with zero off-heap allocation.
     *
     * @param seriesId series id
     * @return the newest row, or {@link Latest#none()} if empty
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} / {@link Status#ERR_DENIED} or on transport error
     */
    public Latest queryLatest(long seriesId) throws TsdbException {
        return queryLatest(seriesId, null);
    }

    /**
     * Queries the newest row of a single series with explicit {@link LatestOptions}.
     *
     * @param seriesId series id
     * @param opts options, or {@code null} for defaults
     * @return the newest row, or {@link Latest#none()}
     * @throws TsdbException on per-series error or transport error
     */
    public Latest queryLatest(long seriesId, LatestOptions opts) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            latestSingleId.set(JAVA_LONG, 0, seriesId);
            MemorySegment cOpts;
            if (opts == null) {
                cOpts = MemorySegment.NULL;
            } else {
                if (opts.ends() != null && opts.ends().length != 1)
                    throw new IllegalArgumentException("ends length must be 1 for single-series queryLatest");
                latestOpts.set(JAVA_LONG, OFF_LOPTS_END, opts.ends() != null ? opts.ends()[0] : opts.end());
                latestOpts.set(PTR, OFF_LOPTS_ENDS, MemorySegment.NULL);
                latestOpts.set(JAVA_INT, OFF_LOPTS_WITH_NULLS, opts.withNulls() ? 1 : 0);
                latestOpts.set(JAVA_INT, OFF_LOPTS_THREADS, opts.threads());
                cOpts = latestOpts;
            }
            int rc;
            try {
                rc = (int) NativeClientLib.LATEST_CALL.invokeExact(h, latestSingleId, 1L, cOpts, latestSingleOut);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "queryLatest");
            int st = latestSingleOut.get(JAVA_INT, OFF_LATEST_STATUS);
            if (st != 0)
                throw new TsdbException(st, "series " + Long.toUnsignedString(seriesId), null);
            Latest l = Latest.of(
                    latestSingleOut.get(JAVA_BYTE, OFF_LATEST_KIND) & 0xff,
                    latestSingleOut.get(JAVA_BYTE, OFF_LATEST_TYPE) & 0xff,
                    latestSingleOut.get(JAVA_LONG, OFF_LATEST_TS),
                    latestSingleOut.get(JAVA_LONG, OFF_LATEST_V));
            if (l == null)
                throw new TsdbException(Status.ERR_CORRUPT, "tsdbc_latest returned invalid record", null);
            return l;
        } finally {
            leaveHandle();
        }
    }

    /**
     * Queries the newest non-null row of many series in one round-trip.
     *
     * @param seriesIds series ids
     * @return one {@link SeriesResult} per id, in order
     * @throws TsdbException on transport error
     */
    public List<SeriesResult<Latest>> queryLatest(long[] seriesIds) throws TsdbException {
        return queryLatest(seriesIds, LatestOptions.defaults());
    }

    /**
     * Queries the newest row of many series with explicit {@link LatestOptions}.
     *
     * @param seriesIds series ids
     * @param opts options
     * @return one {@link SeriesResult} per id, in order
     * @throws TsdbException on transport error
     */
    public List<SeriesResult<Latest>> queryLatest(long[] seriesIds, LatestOptions opts) throws TsdbException {
        Objects.requireNonNull(seriesIds, "seriesIds");
        Objects.requireNonNull(opts, "opts");
        int n = seriesIds.length;
        if (n > MAX_LATEST_IDS)
            throw new IllegalArgumentException(n + " series (at most " + MAX_LATEST_IDS + ")");
        if (opts.ends() != null && opts.ends().length != n)
            throw new IllegalArgumentException(opts.ends().length + " ends for " + n + " series");
        MemorySegment h = enterHandle();
        try {
            if (n == 0)
                return List.of();
            long recSize = LATEST.byteSize();
            int rc;
            try {
                MemorySegment idsSeg = copyLongs(scratch, seriesIds, 0, n);
                MemorySegment endsSeg = opts.ends() == null ? MemorySegment.NULL
                        : copyLongs(scratch, opts.ends(), 0, n);
                latestOpts.set(JAVA_LONG, OFF_LOPTS_END, opts.end());
                latestOpts.set(PTR, OFF_LOPTS_ENDS, endsSeg);
                latestOpts.set(JAVA_INT, OFF_LOPTS_WITH_NULLS, opts.withNulls() ? 1 : 0);
                latestOpts.set(JAVA_INT, OFF_LOPTS_THREADS, opts.threads());
                MemorySegment outSeg = scratch.allocate(n * recSize, 8);
                rc = (int) NativeClientLib.LATEST_CALL.invokeExact(h, idsSeg, (long) n, latestOpts, outSeg);
                check(rc, "queryLatest");
                List<SeriesResult<Latest>> list = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    long base = i * recSize;
                    int st = outSeg.get(JAVA_INT, base + OFF_LATEST_STATUS);
                    if (st != 0) {
                        list.add(SeriesResult.failed(st, null));
                        continue;
                    }
                    Latest l = Latest.of(
                            outSeg.get(JAVA_BYTE, base + OFF_LATEST_KIND) & 0xff,
                            outSeg.get(JAVA_BYTE, base + OFF_LATEST_TYPE) & 0xff,
                            outSeg.get(JAVA_LONG, base + OFF_LATEST_TS),
                            outSeg.get(JAVA_LONG, base + OFF_LATEST_V));
                    if (l == null)
                        throw new TsdbException(Status.ERR_CORRUPT, "tsdbc_latest returned invalid record", null);
                    list.add(SeriesResult.of(l));
                }
                return list;
            } catch (TsdbException e) {
                throw e;
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
        } finally {
            leaveHandle();
        }
    }

    /**
     * Alias for {@link #queryLatest(long[])} matching {@link TsdbClient#latest(long...)}.
     *
     * @param ids series ids
     * @return per-series results
     * @throws TsdbException on transport error
     */
    public List<SeriesResult<Latest>> latest(long... ids) throws TsdbException {
        return queryLatest(ids, LatestOptions.defaults());
    }

    /**
     * Alias for {@link #queryLatest(long[], LatestOptions)} matching {@link TsdbClient#latest(long[], LatestOptions)}.
     *
     * @param ids series ids
     * @param opts options
     * @return per-series results
     * @throws TsdbException on transport error
     */
    public List<SeriesResult<Latest>> latest(long[] ids, LatestOptions opts) throws TsdbException {
        return queryLatest(ids, opts);
    }

    // ------------------------------------------------------------------------------------------------ queries: points

    /**
     * Queries raw float32 points in {@code [start, end)}, oldest first.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @return the points
     * @throws TsdbException on server or transport error
     */
    public Points queryPoints(long seriesId, long start, long end) throws TsdbException {
        return queryPoints(seriesId, start, end, Order.ASC, 0L);
    }

    /**
     * Queries raw float32 points in {@code [start, end)} with order and limit.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param order sort order
     * @param limit maximum points to return ({@code 0} for all)
     * @return the points
     * @throws TsdbException on server or transport error
     */
    public Points queryPoints(long seriesId, long start, long end, Order order, long limit) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            MemorySegment cOpts = fillQueryOpts(order, limit);
            pointsSlot.fill((byte) 0);
            int rc;
            try {
                rc = (int) NativeClientLib.QUERY_POINTS_EX.invokeExact(h, seriesId, start, end, cOpts, pointsSlot);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            MemorySegment tsPtr = pointsSlot.get(PTR, 0);
            MemorySegment valPtr = pointsSlot.get(PTR, 8);
            try {
                check(rc, "queryPoints");
                long n = pointsSlot.get(SIZE_T, 16);
                if (n > Integer.MAX_VALUE - 8)
                    throw new TsdbException(Status.ERR_NOMEM, "more points than one array holds", null);
                int len = (int) n;
                long[] ts = new long[len];
                float[] v = new float[len];
                if (len > 0) {
                    MemorySegment.copy(tsPtr.reinterpret(n * 8L), JAVA_LONG, 0, ts, 0, len);
                    MemorySegment.copy(valPtr.reinterpret(n * 4L), JAVA_FLOAT, 0, v, 0, len);
                }
                return new Points(ts, v);
            } finally {
                NativeClientLib.cFree(tsPtr);
                NativeClientLib.cFree(valPtr);
            }
        } finally {
            leaveHandle();
        }
    }

    // ------------------------------------------------------------------------------------------------ queries: agg

    /**
     * Queries fixed-interval aggregate buckets in {@code [start, end)}, oldest first.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param stepMs bucket width in ms ({@code 0} for one bucket over the whole range)
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long stepMs) throws TsdbException {
        return queryAgg(seriesId, start, end, stepMs, Order.ASC, 0L);
    }

    /**
     * Queries fixed-interval aggregate buckets with order and limit.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param stepMs bucket width in ms ({@code 0} for one bucket over the whole range)
     * @param order sort order
     * @param limit maximum buckets ({@code 0} for all)
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long stepMs, Order order, long limit)
            throws TsdbException {
        return queryAgg(seriesId, start, end, stepMs, new QueryOptions(order, limit, false));
    }

    /**
     * Queries fixed-interval aggregate buckets using {@link QueryOptions}.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param stepMs bucket width in ms ({@code 0} for one bucket over the whole range)
     * @param queryOpts order, limit, approximate summary options and a filter on the value
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long stepMs, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(queryOpts, "queryOpts");
        MemorySegment h = enterHandle();
        try {
            MemorySegment cOpts = fillQueryOpts(queryOpts);
            outPtr.set(PTR, 0, MemorySegment.NULL);
            outSize.set(SIZE_T, 0, 0L);
            int rc;
            try {
                rc = (int) NativeClientLib.QUERY_AGG_EX.invokeExact(
                        h, seriesId, start, end, stepMs, cOpts, outPtr, outSize);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            return extractBuckets(rc, "queryAgg");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Queries calendar-grouped aggregate buckets in {@code [start, end)}, oldest first.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param group calendar grouping
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryGroup(long seriesId, long start, long end, Group group) throws TsdbException {
        return queryGroup(seriesId, start, end, group, Order.ASC, 0L);
    }

    /**
     * Queries calendar-grouped aggregate buckets with order and limit.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param group calendar grouping
     * @param order sort order
     * @param limit maximum buckets ({@code 0} for all)
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryGroup(long seriesId, long start, long end, Group group, Order order, long limit)
            throws TsdbException {
        return queryGroup(seriesId, start, end, group, new QueryOptions(order, limit, false));
    }

    /**
     * Queries calendar-grouped aggregate buckets using {@link QueryOptions}.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param group calendar grouping
     * @param queryOpts order, limit, approximate summary options and a filter on the value
     * @return list of buckets
     * @throws TsdbException on server or transport error
     */
    public List<Bucket> queryGroup(long seriesId, long start, long end, Group group, QueryOptions queryOpts)
            throws TsdbException {
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(queryOpts, "queryOpts");
        MemorySegment h = enterHandle();
        try {
            MemorySegment cOpts = fillQueryOpts(queryOpts);
            outPtr.set(PTR, 0, MemorySegment.NULL);
            outSize.set(SIZE_T, 0, 0L);
            int rc;
            try {
                groupSlot.set(JAVA_INT, 0, group.unit().code());
                groupSlot.set(JAVA_INT, 4, group.count());
                MemorySegment tz = group.zone() == null ? MemorySegment.NULL : cString(scratch, group.zone().getId());
                groupSlot.set(PTR, 8, tz);
                rc = (int) NativeClientLib.QUERY_GROUP.invokeExact(
                        h, seriesId, start, end, groupSlot, cOpts, outPtr, outSize);
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                scratch.reset();
            }
            return extractBuckets(rc, "queryGroup");
        } finally {
            leaveHandle();
        }
    }

    private List<Bucket> extractBuckets(int rc, String what) throws TsdbException {
        MemorySegment ptr = outPtr.get(PTR, 0);
        try {
            check(rc, what);
            long n = outSize.get(SIZE_T, 0);
            if (n == 0)
                return List.of();
            if (n > Integer.MAX_VALUE - 8)
                throw new TsdbException(Status.ERR_NOMEM, "more buckets than a list holds", null);
            int len = (int) n;
            long stride = BUCKET.byteSize();
            MemorySegment arr = ptr.reinterpret(n * stride);
            List<Bucket> list = new ArrayList<>(len);
            for (int i = 0; i < len; i++) {
                long b = i * stride;
                list.add(new Bucket(
                        arr.get(JAVA_LONG, b),
                        arr.get(JAVA_LONG, b + 8),
                        arr.get(JAVA_DOUBLE, b + 16),
                        arr.get(JAVA_DOUBLE, b + 24),
                        arr.get(JAVA_DOUBLE, b + 32),
                        arr.get(JAVA_LONG, b + 40),
                        arr.get(JAVA_LONG, b + 48),
                        arr.get(JAVA_LONG, b + 56)));
            }
            return list;
        } finally {
            NativeClientLib.cFree(ptr);
        }
    }

    // ------------------------------------------------------------------------------------------------ queries: values

    private static final ConcurrentHashMap<Long, ValueSink> SINKS = new ConcurrentHashMap<>();
    private static final AtomicLong SINK_IDS = new AtomicLong(1);
    private static final MemorySegment VALUES_STUB = NativeClientLib.upcall(
            MethodHandles.lookup(), "valuesChunk", NativeClientLib.VALUES_FN);

    private static int valuesChunk(MemorySegment ctx, MemorySegment ts, MemorySegment values, long n) {
        ValueSink s = null;
        try {
            s = SINKS.get(ctx.address());
            return s.add(ts, values, (int) n) ? 0 : 1;
        } catch (Throwable t) {
            if (s != null)
                s.error = t;
            return 1;
        }
    }

    /**
     * Queries typed points (any {@link ValueType}, preserving nulls) in {@code [start, end)}, oldest first.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @return typed timestamps and column
     * @throws TsdbException on server or transport error
     */
    public ValuePoints queryValues(long seriesId, long start, long end) throws TsdbException {
        return queryValues(seriesId, start, end, Order.ASC, 0L);
    }

    /**
     * Queries typed points with order and limit.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param order sort order
     * @param limit maximum points ({@code 0} for all)
     * @return typed timestamps and column
     * @throws TsdbException on server or transport error
     */
    public ValuePoints queryValues(long seriesId, long start, long end, Order order, long limit) throws TsdbException {
        ValueSink s = new ValueSink(null);
        streamValues(s, seriesId, start, end, order, limit);
        if (s.type == null) {
            ValueType t = seriesType(seriesId);
            return new ValuePoints(new long[0], emptyColumn(t));
        }
        return new ValuePoints(Arrays.copyOf(s.ts, s.fill), s.buildColumn(s.fill, true));
    }

    /**
     * Streams typed points to a {@link ValuesConsumer}.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @param order sort order
     * @param limit maximum points ({@code 0} for all)
     * @param consumer chunk consumer
     * @return {@code true} if all rows were delivered, {@code false} if the consumer stopped early
     * @throws TsdbException on server or transport error
     */
    public boolean queryValues(long seriesId, long start, long end, Order order, long limit, ValuesConsumer consumer)
            throws TsdbException {
        Objects.requireNonNull(consumer, "consumer");
        ValueSink s = new ValueSink(consumer);
        return streamValues(s, seriesId, start, end, order, limit);
    }

    private boolean streamValues(ValueSink s, long seriesId, long start, long end, Order order, long limit)
            throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            MemorySegment cOpts = fillQueryOpts(order, limit);
            long id = SINK_IDS.getAndIncrement();
            SINKS.put(id, s);
            int rc;
            try {
                rc = (int) NativeClientLib.QUERY_VALUES.invokeExact(
                        h, seriesId, start, end, cOpts, VALUES_STUB, MemorySegment.ofAddress(id));
            } catch (Throwable t) {
                throw rethrow(t);
            } finally {
                SINKS.remove(id);
            }
            if (s.error != null) {
                if (s.error instanceof TsdbException te)
                    throw te;
                throw rethrow(s.error);
            }
            if (rc == Status.ERR_STOPPED && s.stopped)
                return false;
            check(rc, "queryValues");
            if (s.consumer != null && s.fill > 0)
                return s.deliver();
            return true;
        } finally {
            leaveHandle();
        }
    }

    private static final class ValueSink {
        final ValuesConsumer consumer;
        Throwable error;
        boolean stopped;
        ValueType type;
        int fill;
        long[] ts = new long[0];
        float[] f;
        double[] dbl;
        long[] lng;
        boolean[] bool;
        int[] state;
        final BitSet nulls = new BitSet();
        byte[] bits = new byte[0];

        ValueSink(ValuesConsumer consumer) {
            this.consumer = consumer;
        }

        private int room(int k) throws TsdbException {
            boolean collect = consumer == null;
            int want = fill + k;
            int capLimit = collect ? Integer.MAX_VALUE - 8 : CHUNK;
            if (want > ts.length && ts.length < capLimit) {
                long cap = Math.max(want, collect ? Math.max(64L, (long) ts.length * 2)
                        : Math.min(CHUNK, Math.max(64L, (long) ts.length * 2)));
                int c = (int) Math.min(cap, capLimit);
                ts = Arrays.copyOf(ts, c);
                if (type != null) {
                    switch (type) {
                        case FLOAT32 -> f = f == null ? new float[c] : Arrays.copyOf(f, c);
                        case FLOAT64 -> dbl = dbl == null ? new double[c] : Arrays.copyOf(dbl, c);
                        case INT64, COUNTER -> lng = lng == null ? new long[c] : Arrays.copyOf(lng, c);
                        case BOOL -> bool = bool == null ? new boolean[c] : Arrays.copyOf(bool, c);
                        case STATE -> state = state == null ? new int[c] : Arrays.copyOf(state, c);
                    }
                }
            }
            int r = Math.min(k, ts.length - fill);
            if (r == 0 && k > 0 && collect)
                throw new TsdbException(Status.ERR_NOMEM, "more points than one array holds", null);
            return r;
        }

        boolean add(MemorySegment tsp, MemorySegment col, int n) throws TsdbException {
            if (n == 0)
                return true;
            MemorySegment c = col.reinterpret(VALUES.byteSize());
            ValueType t = typeOf(c.get(JAVA_INT, 0));
            if (type == null) {
                type = t;
                ts = new long[0];
                room(Math.min(n, CHUNK));
            } else if (t != type) {
                throw new TsdbException(Status.ERR_CORRUPT, "chunks of different value types", null);
            }
            MemorySegment tsm = tsp.reinterpret(n * 8L);
            int width = (t == ValueType.BOOL) ? 1
                    : (t == ValueType.FLOAT64 || t == ValueType.INT64 || t == ValueType.COUNTER) ? 8 : 4;
            MemorySegment vm = c.get(PTR, 8).reinterpret((long) n * width);
            MemorySegment valid = c.get(PTR, 16);
            if (valid.address() != 0) {
                int nb = (n + 7) >>> 3;
                if (bits.length < nb)
                    bits = new byte[Math.max(nb, bits.length * 2)];
                MemorySegment.copy(valid.reinterpret(nb), JAVA_BYTE, 0, bits, 0, nb);
            }
            int off = 0;
            while (off < n) {
                int k = room(n - off);
                MemorySegment.copy(tsm, JAVA_LONG, off * 8L, ts, fill, k);
                switch (t) {
                    case FLOAT32 -> MemorySegment.copy(vm, JAVA_FLOAT, off * 4L, f, fill, k);
                    case FLOAT64 -> MemorySegment.copy(vm, JAVA_DOUBLE, off * 8L, dbl, fill, k);
                    case INT64, COUNTER -> MemorySegment.copy(vm, JAVA_LONG, off * 8L, lng, fill, k);
                    case BOOL -> {
                        for (int i = 0; i < k; i++)
                            bool[fill + i] = vm.get(JAVA_BYTE, off + i) != 0;
                    }
                    case STATE -> MemorySegment.copy(vm, JAVA_INT, off * 4L, state, fill, k);
                }
                if (valid.address() != 0) {
                    for (int i = 0; i < k; i++) {
                        int idx = off + i;
                        if (((bits[idx >>> 3] >>> (idx & 7)) & 1) == 0)
                            nulls.set(fill + i);
                    }
                }
                fill += k;
                off += k;
                if (consumer != null && fill == CHUNK && !deliver())
                    return false;
            }
            return true;
        }

        boolean deliver() {
            int n = fill;
            fill = 0;
            Column col = buildColumn(n, n != ts.length);
            boolean more = consumer.accept(n == ts.length ? ts : Arrays.copyOf(ts, n), col, n);
            nulls.clear();
            if (!more)
                stopped = true;
            return more;
        }

        Column buildColumn(int n, boolean copy) {
            Column c = switch (type) {
                case FLOAT32 -> Column.ofFloats(copy ? Arrays.copyOf(f, n) : f);
                case FLOAT64 -> Column.ofDoubles(copy ? Arrays.copyOf(dbl, n) : dbl);
                case INT64 -> Column.ofLongs(copy ? Arrays.copyOf(lng, n) : lng);
                case COUNTER -> Column.ofCounters(copy ? Arrays.copyOf(lng, n) : lng);
                case BOOL -> Column.ofBools(copy ? Arrays.copyOf(bool, n) : bool);
                case STATE -> Column.ofStates(copy ? Arrays.copyOf(state, n) : state);
            };
            return nulls.isEmpty() ? c : c.withNulls(nulls);
        }
    }

    // ------------------------------------------------------------------------------------------------ deletes/retention

    /**
     * Deletes all rows of {@code seriesId} in {@code [start, end)}.
     *
     * @param seriesId series id
     * @param start inclusive start timestamp (ms)
     * @param end exclusive end timestamp (ms)
     * @throws TsdbException on server or transport error
     */
    public void deleteRange(long seriesId, long start, long end) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.DELETE_RANGE.invokeExact(h, seriesId, start, end);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "deleteRange");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets the per-series retention limit in milliseconds ({@code 0} clears retention).
     *
     * @param seriesId series id
     * @param limitMs retention window in ms
     * @throws TsdbException on server or transport error
     */
    public void setRetention(long seriesId, long limitMs) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SET_RETENTION.invokeExact(h, seriesId, limitMs);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setRetention");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets a persistent default retention limit in milliseconds for all existing and future series.
     *
     * @param limitMs retention window in ms ({@code 0} clears retention)
     * @throws TsdbException on server or transport error
     */
    public void setRetentionAll(long limitMs) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SET_RETENTION_ALL.invokeExact(h, limitMs);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setRetentionAll");
        } finally {
            leaveHandle();
        }
    }

    /**
     * Sets the retention limit in milliseconds for a list of specified series.
     *
     * @param seriesIds series ids
     * @param limitMs retention window in ms ({@code 0} clears retention)
     * @throws TsdbException on server or transport error
     */
    public void setRetentionMulti(long[] seriesIds, long limitMs) throws TsdbException {
        if (seriesIds == null || limitMs < 0)
            throw new TsdbException(Status.ERR_INVALID, "invalid setRetentionMulti arguments", null);
        if (seriesIds.length == 0)
            return;
        MemorySegment h = enterHandle();
        try {
            MemorySegment ids = scratch.allocate((long) seriesIds.length * 8L, 8L);
            MemorySegment.copy(seriesIds, 0, ids, JAVA_LONG, 0, seriesIds.length);
            int rc;
            try {
                rc = (int) NativeClientLib.SET_RETENTION_MULTI.invokeExact(h, ids, (long) seriesIds.length, limitMs);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setRetentionMulti");
        } finally {
            scratch.reset();
            leaveHandle();
        }
    }

    private static void writeLossy(MemorySegment seg, long off, LossyConfig cfg) {
        seg.set(JAVA_INT, off, cfg.mode().code);
        seg.set(JAVA_INT, off + 4, cfg.exp());
        seg.set(JAVA_DOUBLE, off + 8, cfg.band());
        seg.set(JAVA_LONG, off + 16, cfg.fromTs());
        seg.set(JAVA_LONG, off + 24, cfg.maxGapMs());
    }

    private static LossyConfig readLossy(MemorySegment seg, long off) {
        return new LossyConfig(LossyMode.fromCode(seg.get(JAVA_INT, off)), seg.get(JAVA_INT, off + 4),
                seg.get(JAVA_DOUBLE, off + 8), seg.get(JAVA_LONG, off + 16), seg.get(JAVA_LONG, off + 24));
    }

    /** Creates a series with opt-in lossy compression over the native C client (protocol 17). */
    public long createLossySeries(String name, ValueType type, String path, int flags, LossyConfig lossy)
            throws TsdbException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(lossy, "lossy");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment nm = a.allocateFrom(name);
            MemorySegment pt = path != null ? a.allocateFrom(path) : MemorySegment.NULL;
            MemorySegment lc = a.allocate(NativeClientLib.LOSSY);
            writeLossy(lc, 0, lossy);
            MemorySegment id = a.allocate(JAVA_LONG);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_CREATE_LOSSY.invokeExact(h, nm, type.code(), pt, flags, lc, id);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "createLossySeries");
            return id.get(JAVA_LONG, 0);
        } finally {
            leaveHandle();
        }
    }

    /**
     * Creates a float series with a declared client-side deadband or swinging-door filter over the native C client
     * (protocol 17).
     */
    public long createSeriesFiltered(String name, ValueType type, String path, int flags, LossyConfig filterCfg)
            throws TsdbException {
        validateFilterConfig(filterCfg);
        return createLossySeries(name, type, path, flags, filterCfg);
    }

    /**
     * Declares a client-side deadband or swinging-door filter on an existing float series over the native C client
     * (protocol 17). Returns effective {@code from_ts}.
     */
    public long declareFilter(long seriesId, LossyConfig filterCfg) throws TsdbException {
        validateFilterConfig(filterCfg);
        return setLossy(seriesId, filterCfg);
    }

    /**
     * Filters {@code (timestamps, values)} through {@code filter} and inserts any kept points into {@code seriesId}.
     * Returns the number of kept points sent.
     */
    public int insertSeriesFiltered(long seriesId, SeriesFilter filter, long[] timestamps, Column values, boolean flush)
            throws TsdbException {
        Objects.requireNonNull(filter, "filter");
        SeriesFilter.State snap = filter.snapshot();
        SeriesFilter.FilteredColumn kept = filter.filterColumn(timestamps, values, flush);
        if (kept.size() > 0) {
            try {
                insertSeriesValues(seriesId, kept.timestamps(), kept.values());
            } catch (TsdbException | RuntimeException e) {
                filter.restore(snap);
                throw e;
            }
        }
        return kept.size();
    }

    private static void validateFilterConfig(LossyConfig cfg) throws TsdbException {
        try {
            SeriesFilter.of(cfg);
        } catch (IllegalArgumentException e) {
            throw new TsdbException(Status.ERR_INVALID, e.getMessage(), e);
        }
    }

    /** Creates a series atomically with a full timestamp-ordered lossy history (protocol 17). */
    public long createLossySeriesHistory(String name, ValueType type, String path, int flags, List<LossyConfig> history)
            throws TsdbException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        if (history == null || history.isEmpty() || history.size() > LossyConfig.HISTORY_MAX)
            throw new TsdbException(Status.ERR_INVALID, "invalid lossy history", null);
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment nm = a.allocateFrom(name);
            MemorySegment pt = path != null ? a.allocateFrom(path) : MemorySegment.NULL;
            long stride = NativeClientLib.LOSSY.byteSize();
            MemorySegment arr = a.allocate(stride * history.size(), NativeClientLib.LOSSY.byteAlignment());
            for (int i = 0; i < history.size(); i++)
                writeLossy(arr, i * stride, Objects.requireNonNull(history.get(i), "history entry"));
            MemorySegment id = a.allocate(JAVA_LONG);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_CREATE_LOSSY_HISTORY.invokeExact(
                        h, nm, type.code(), pt, flags, arr, (long) history.size(), id);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "createLossySeriesHistory");
            return id.get(JAVA_LONG, 0);
        } finally {
            leaveHandle();
        }
    }

    /** Inserts typed values into one series bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}, protocol 17). */
    public void insertSeriesValuesExact(long seriesId, long[] timestamps, Column values) throws TsdbException {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (timestamps.length != values.size())
            throw new IllegalArgumentException("timestamps and values length mismatch");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment ts = timestamps.length > 0 ? a.allocateFrom(JAVA_LONG, timestamps) : MemorySegment.NULL;
            MemorySegment col = a.allocate(NativeClientLib.VALUES).fill((byte) 0);
            col.set(JAVA_INT, 0, values.type().code());
            col.set(PTR, 8, timestamps.length > 0 ? copyColumnValues(a, values, 0, timestamps.length) : MemorySegment.NULL);
            col.set(PTR, 16, timestamps.length > 0 ? encodeValidity(a, values, 0, timestamps.length) : MemorySegment.NULL);
            int rc;
            try {
                rc = (int) NativeClientLib.INSERT_SERIES_VALUES_EX.invokeExact(
                        h, seriesId, ts, col, (long) timestamps.length, LossyConfig.WRITE_EXACT);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "insertSeriesValuesExact");
        } finally {
            leaveHandle();
        }
    }

    /** Replaces {@code [start, end)} bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}, protocol 17). */
    public void replaceRangeExact(long seriesId, long start, long end, long[] timestamps, Column values)
            throws TsdbException {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (timestamps.length != values.size())
            throw new IllegalArgumentException("timestamps and values length mismatch");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment ts = timestamps.length > 0 ? a.allocateFrom(JAVA_LONG, timestamps) : MemorySegment.NULL;
            MemorySegment col = a.allocate(NativeClientLib.VALUES).fill((byte) 0);
            col.set(JAVA_INT, 0, values.type().code());
            col.set(PTR, 8, timestamps.length > 0 ? copyColumnValues(a, values, 0, timestamps.length) : MemorySegment.NULL);
            col.set(PTR, 16, timestamps.length > 0 ? encodeValidity(a, values, 0, timestamps.length) : MemorySegment.NULL);
            int rc;
            try {
                rc = (int) NativeClientLib.REPLACE_RANGE_EX.invokeExact(
                        h, seriesId, start, end, ts, col, (long) timestamps.length, LossyConfig.WRITE_EXACT);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "replaceRangeExact");
        } finally {
            leaveHandle();
        }
    }

    /** Changes an existing float series' lossy setting (protocol 17). Returns effective from_ts. */
    public long setLossy(long seriesId, LossyConfig lossy) throws TsdbException {
        Objects.requireNonNull(lossy, "lossy");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment lc = a.allocate(NativeClientLib.LOSSY);
            writeLossy(lc, 0, lossy);
            MemorySegment eff = a.allocate(JAVA_LONG);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_SET_LOSSY.invokeExact(h, seriesId, lc, eff);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setLossy");
            return eff.get(JAVA_LONG, 0);
        } finally {
            leaveHandle();
        }
    }

    /** Changes the lossy setting of multiple series (protocol 17, W14). */
    public long[] setLossyMulti(long[] seriesIds, LossyConfig lossy) throws TsdbException {
        if (seriesIds == null || lossy == null)
            throw new TsdbException(Status.ERR_INVALID, "invalid setLossyMulti arguments", null);
        if (seriesIds.length == 0)
            return new long[0];
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment ids = a.allocateFrom(JAVA_LONG, seriesIds);
            MemorySegment lc = a.allocate(NativeClientLib.LOSSY);
            writeLossy(lc, 0, lossy);
            MemorySegment effs = a.allocate(JAVA_LONG, seriesIds.length);
            MemorySegment done = a.allocate(JAVA_LONG);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_SET_LOSSY_MULTI.invokeExact(
                        h, ids, (long) seriesIds.length, lc, effs, done);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "setLossyMulti");
            long[] out = new long[seriesIds.length];
            MemorySegment.copy(effs, JAVA_LONG, 0, out, 0, seriesIds.length);
            return out;
        } finally {
            leaveHandle();
        }
    }

    /** Sets or disables the age-based summary policy of {@code seriesId} (protocol 17). */
    public void seriesSetSummary(long seriesId, SummaryPolicy policy) throws TsdbException {
        Objects.requireNonNull(policy, "policy");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(NativeClientLib.SUMMARY_POLICY);
            p.set(JAVA_LONG, 0, policy.summarizeAfterMs());
            p.set(JAVA_LONG, 8, policy.intervalMs());
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_SET_SUMMARY.invokeExact(h, seriesId, p);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "seriesSetSummary");
        } finally {
            leaveHandle();
        }
    }

    /** Reads the active age-based summary policy of {@code seriesId} (protocol 17). */
    public SummaryPolicy seriesSummary(long seriesId) throws TsdbException {
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(NativeClientLib.SUMMARY_POLICY).fill((byte) 0);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_SUMMARY.invokeExact(h, seriesId, p);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "seriesSummary");
            return new SummaryPolicy(p.get(JAVA_LONG, 0), p.get(JAVA_LONG, 8));
        } finally {
            leaveHandle();
        }
    }

    /** Adds a rule-based age summarization default (protocol 17). */
    public long summaryRuleAdd(int volume, int selKind, String pattern, SummaryPolicy policy, int flags)
            throws TsdbException {
        Objects.requireNonNull(policy, "policy");
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment cpat = (pattern == null || pattern.isEmpty()) ? MemorySegment.NULL : cString(a, pattern);
            MemorySegment p = a.allocate(NativeClientLib.SUMMARY_POLICY);
            p.set(JAVA_LONG, 0, policy.summarizeAfterMs());
            p.set(JAVA_LONG, 8, policy.intervalMs());
            MemorySegment rid = a.allocate(JAVA_LONG).fill((byte) 0);
            int rc;
            try {
                rc = (int) NativeClientLib.SUMMARY_RULE_ADD.invokeExact(h, volume, selKind, cpat, p, flags, rid);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "summaryRuleAdd");
            return rid.get(JAVA_LONG, 0);
        } finally {
            leaveHandle();
        }
    }

    /** Drops an active summary rule by id on {@code volume} (protocol 17). */
    public void summaryRuleDrop(int volume, long ruleId) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.SUMMARY_RULE_DROP.invokeExact(h, volume, ruleId);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "summaryRuleDrop");
        } finally {
            leaveHandle();
        }
    }

    private static final long SUMMARY_RULE_STRIDE = NativeClientLib.SUMMARY_RULE.byteSize();
    private static final long OFF_SR_ID = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "id");
    private static final long OFF_SR_VOL = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "volume");
    private static final long OFF_SR_FLAGS = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "flags");
    private static final long OFF_SR_SEL = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "sel_kind");
    private static final long OFF_SR_FIRST = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "first_id");
    private static final long OFF_SR_POLICY = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "policy");
    private static final long OFF_SR_PAT = NativeClientLib.offset(NativeClientLib.SUMMARY_RULE, "pattern");

    /** Lists active summary rules on {@code volume} (or {@link SummaryRule#ALL_VOLUMES}) (protocol 17). */
    public List<SummaryRule> summaryRuleList(int volume) throws TsdbException {
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment cnt = a.allocate(JAVA_LONG).fill((byte) 0);
            int rc;
            try {
                rc = (int) NativeClientLib.SUMMARY_RULE_LIST.invokeExact(h, volume, MemorySegment.NULL, 0L, cnt);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "summaryRuleList");
            int n = (int) cnt.get(JAVA_LONG, 0);
            if (n == 0)
                return List.of();
            MemorySegment arr = a.allocate((long) n * SUMMARY_RULE_STRIDE, 8);
            try {
                rc = (int) NativeClientLib.SUMMARY_RULE_LIST.invokeExact(h, volume, arr, (long) n, cnt);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "summaryRuleList");
            int got = Math.min(n, (int) cnt.get(JAVA_LONG, 0));
            List<SummaryRule> out = new ArrayList<>(got);
            for (int i = 0; i < got; i++) {
                long base = (long) i * SUMMARY_RULE_STRIDE;
                long id = arr.get(JAVA_LONG, base + OFF_SR_ID);
                int vol = arr.get(JAVA_INT, base + OFF_SR_VOL);
                int flags = arr.get(JAVA_INT, base + OFF_SR_FLAGS);
                int selKind = arr.get(JAVA_INT, base + OFF_SR_SEL);
                int firstId = arr.get(JAVA_INT, base + OFF_SR_FIRST);
                SummaryPolicy pol = new SummaryPolicy(
                        arr.get(JAVA_LONG, base + OFF_SR_POLICY),
                        arr.get(JAVA_LONG, base + OFF_SR_POLICY + 8));
                String pat = arr.asSlice(base + OFF_SR_PAT, SummaryRule.PAT_MAX)
                        .getString(0, StandardCharsets.UTF_8);
                out.add(new SummaryRule(id, vol, flags, selKind, firstId, pol, pat));
            }
            return out;
        } finally {
            leaveHandle();
        }
    }

    /** Returns the active lossy setting of {@code seriesId} (protocol 17). */
    public LossyConfig seriesLossy(long seriesId) throws TsdbException {
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment lc = a.allocate(NativeClientLib.LOSSY);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_LOSSY.invokeExact(h, seriesId, lc);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "seriesLossy");
            return readLossy(lc, 0);
        } finally {
            leaveHandle();
        }
    }

    /** Returns the full timestamp-ordered lossy setting history of {@code seriesId} (protocol 17). */
    public List<LossyConfig> seriesLossyHistory(long seriesId) throws TsdbException {
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            long stride = NativeClientLib.LOSSY.byteSize();
            MemorySegment arr = a.allocate(stride * LossyConfig.HISTORY_MAX, NativeClientLib.LOSSY.byteAlignment());
            MemorySegment cnt = a.allocate(JAVA_LONG);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_LOSSY_HISTORY.invokeExact(
                        h, seriesId, arr, (long) LossyConfig.HISTORY_MAX, cnt);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "seriesLossyHistory");
            int n = (int) Math.min(cnt.get(JAVA_LONG, 0), LossyConfig.HISTORY_MAX);
            List<LossyConfig> out = new ArrayList<>(n);
            for (int i = 0; i < n; i++)
                out.add(readLossy(arr, i * stride));
            return out;
        } finally {
            leaveHandle();
        }
    }

    /** Returns the conservative error bound of {@code seriesId} over {@code [start, end)} (protocol 17). */
    public LossyBound seriesLossyBound(long seriesId, long start, long end) throws TsdbException {
        MemorySegment h = enterHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment ma = a.allocate(JAVA_DOUBLE);
            MemorySegment mr = a.allocate(JAVA_DOUBLE);
            MemorySegment fl = a.allocate(JAVA_INT);
            int rc;
            try {
                rc = (int) NativeClientLib.SERIES_LOSSY_BOUND.invokeExact(h, seriesId, start, end, ma, mr, fl);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            check(rc, "seriesLossyBound");
            return new LossyBound(ma.get(JAVA_DOUBLE, 0), mr.get(JAVA_DOUBLE, 0), fl.get(JAVA_INT, 0));
        } finally {
            leaveHandle();
        }
    }

    /**
     * Gets the per-series retention limit in milliseconds ({@code 0} if none).
     *
     * @param seriesId series id
     * @return retention window in ms
     * @throws TsdbException on server or transport error
     */
    public long retention(long seriesId) throws TsdbException {
        MemorySegment h = enterHandle();
        try {
            int rc;
            try {
                rc = (int) NativeClientLib.GET_RETENTION.invokeExact(h, seriesId, outId);
                if (rc == 0)
                    return outId.get(JAVA_LONG, 0);
            } catch (Throwable t) {
                throw rethrow(t);
            }
            throw new TsdbException(rc, "retention", null);
        } finally {
            leaveHandle();
        }
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private MemorySegment enterHandle() throws TsdbException {
        synchronized (closeMu) {
            if (closing || handle == null)
                throw new TsdbException(Status.ERR_IO, "client is closed", null);
            inUse++;
            return handle;
        }
    }

    private void leaveHandle() {
        boolean doDestroy = false;
        synchronized (closeMu) {
            inUse--;
            if (closing && inUse == 0 && !destroyed) {
                destroyed = true;
                doDestroy = true;
            }
        }
        if (doDestroy)
            destroyNative();
    }

    private MemorySegment fillQueryOpts(Order order, long limit) {
        return fillQueryOpts(new QueryOptions(order, limit));
    }

    /** The options for one call in the reused struct, or NULL for the defaults. */
    private MemorySegment fillQueryOpts(QueryOptions q) {
        ValueFilter f = q.filter();
        if (q.order() == Order.ASC && q.limit() == 0 && q.flags() == 0 && f == null)
            return MemorySegment.NULL;
        queryOpts.fill((byte) 0); /* the filter of the call before must not stay */
        queryOpts.set(JAVA_INT, 0, q.order() == Order.DESC ? 1 : 0);
        queryOpts.set(SIZE_T, 8, q.limit());
        queryOpts.set(JAVA_INT, 16, q.flags());
        if (f != null) {
            long at = NativeClientLib.offset(QUERY_OPTS, "filter");
            queryOpts.set(JAVA_INT, at, f.exact() ? 2 : 1); /* TSDB_FILTER_INT, TSDB_FILTER_FLOAT */
            queryOpts.set(JAVA_DOUBLE, at + 8, f.min());
            queryOpts.set(JAVA_DOUBLE, at + 16, f.max());
            queryOpts.set(JAVA_LONG, at + 24, f.imin());
            queryOpts.set(JAVA_LONG, at + 32, f.imax());
        }
        return queryOpts;
    }

    private static MemorySegment cString(SegmentAllocator a, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        MemorySegment seg = a.allocate(bytes.length + 1L, 1);
        MemorySegment.copy(bytes, 0, seg, JAVA_BYTE, 0, bytes.length);
        seg.set(JAVA_BYTE, bytes.length, (byte) 0);
        return seg;
    }

    private static MemorySegment copyLongs(SegmentAllocator a, long[] src, int off, int len) {
        MemorySegment seg = a.allocate((long) len * 8L, 8);
        MemorySegment.copy(src, off, seg, JAVA_LONG, 0, len);
        return seg;
    }

    private static MemorySegment copyFloats(SegmentAllocator a, float[] src, int off, int len) {
        MemorySegment seg = a.allocate((long) len * 4L, 4);
        MemorySegment.copy(src, off, seg, JAVA_FLOAT, 0, len);
        return seg;
    }

    private static MemorySegment copyDoubles(SegmentAllocator a, double[] src, int off, int len) {
        MemorySegment seg = a.allocate((long) len * 8L, 8);
        MemorySegment.copy(src, off, seg, JAVA_DOUBLE, 0, len);
        return seg;
    }

    private static MemorySegment copyInts(SegmentAllocator a, int[] src, int off, int len) {
        MemorySegment seg = a.allocate((long) len * 4L, 4);
        MemorySegment.copy(src, off, seg, JAVA_INT, 0, len);
        return seg;
    }

    private static Column emptyColumn(ValueType t) {
        return switch (t) {
            case FLOAT32 -> Column.ofFloats();
            case FLOAT64 -> Column.ofDoubles();
            case INT64 -> Column.ofLongs();
            case COUNTER -> Column.ofCounters();
            case BOOL -> Column.ofBools();
            case STATE -> Column.ofStates();
        };
    }

    private static ValueType typeOf(int code) {
        for (ValueType t : ValueType.values())
            if (t.code() == code)
                return t;
        throw new IllegalStateException("libtsdbclient returned unknown value type " + code);
    }

    private static void checkName(String name, String what) throws TsdbException {
        if (Objects.requireNonNull(name, "name").isEmpty())
            throw new IllegalArgumentException("empty " + what + " name");
        checkCString(name, what + " name");
    }

    private static void checkCString(String s, String what) throws TsdbException {
        if (s != null && s.indexOf('\0') >= 0)
            throw new TsdbException(Status.ERR_INVALID, what + " contains a NUL character", null);
    }

    /**
     * Starts a fluent aggregate query on this native FFM client.
     *
     * @param seriesId series id
     * @return fluent aggregate query builder
     */
    public NativeAggregateQuery aggregate(long seriesId) {
        return new NativeAggregateQuery(this, seriesId);
    }

    /**
     * Starts a fluent raw points query on this native FFM client.
     *
     * @param seriesId series id
     * @return fluent raw points query builder
     */
    public NativePointsQuery points(long seriesId) {
        return new NativePointsQuery(this, seriesId);
    }

    /** Fluent aggregate query builder for {@link NativeTsdbClient}. */
    public static final class NativeAggregateQuery {
        private final NativeTsdbClient client;
        private final long seriesId;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private long intervalMs = 0;
        private Group calendarGroup;
        private Order order = Order.ASC;
        private long limit = 0;

        NativeAggregateQuery(NativeTsdbClient client, long seriesId) {
            this.client = client;
            this.seriesId = seriesId;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public NativeAggregateQuery between(Instant start, Instant end) {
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
        public NativeAggregateQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history.
         *
         * @return this builder
         */
        public NativeAggregateQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Bucket by a fixed {@link Duration}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public NativeAggregateQuery every(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative())
                throw new IllegalArgumentException("interval must not be negative");
            this.intervalMs = interval.isZero() ? 0L : Math.max(1L, interval.toMillis());
            this.calendarGroup = null;
            return this;
        }

        /**
         * Readable alias for {@link #every(Duration)}.
         *
         * @param interval bucket width
         * @return this builder
         */
        public NativeAggregateQuery window(Duration interval) {
            return every(interval);
        }

        /**
         * Bucket by calendar periods.
         *
         * @param group calendar group
         * @return this builder
         */
        public NativeAggregateQuery byCalendar(Group group) {
            this.calendarGroup = Objects.requireNonNull(group, "group");
            this.intervalMs = 0;
            return this;
        }

        /**
         * Return buckets oldest first.
         *
         * @return this builder
         */
        public NativeAggregateQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return buckets newest first.
         *
         * @return this builder
         */
        public NativeAggregateQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Limit the number of buckets returned ({@code 0} for all).
         *
         * @param maxBuckets maximum buckets
         * @return this builder
         */
        public NativeAggregateQuery limit(long maxBuckets) {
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
            if (calendarGroup != null)
                return client.queryGroup(seriesId, startMs, endMs, calendarGroup, order, limit);
            return client.queryAgg(seriesId, startMs, endMs, intervalMs, order, limit);
        }
    }

    /** Fluent raw points query builder for {@link NativeTsdbClient}. */
    public static final class NativePointsQuery {
        private final NativeTsdbClient client;
        private final long seriesId;
        private long startMs = Long.MIN_VALUE;
        private long endMs = Long.MAX_VALUE;
        private Order order = Order.ASC;
        private long limit = 0;

        NativePointsQuery(NativeTsdbClient client, long seriesId) {
            this.client = client;
            this.seriesId = seriesId;
        }

        /**
         * Query samples in {@code [start, end)}.
         *
         * @param start inclusive start
         * @param end exclusive end
         * @return this builder
         */
        public NativePointsQuery between(Instant start, Instant end) {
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
        public NativePointsQuery between(long startMs, long endMs) {
            this.startMs = startMs;
            this.endMs = endMs;
            return this;
        }

        /**
         * Query the entire stored history.
         *
         * @return this builder
         */
        public NativePointsQuery allTime() {
            this.startMs = Long.MIN_VALUE;
            this.endMs = Long.MAX_VALUE;
            return this;
        }

        /**
         * Return points oldest first.
         *
         * @return this builder
         */
        public NativePointsQuery oldestFirst() {
            this.order = Order.ASC;
            return this;
        }

        /**
         * Return points newest first.
         *
         * @return this builder
         */
        public NativePointsQuery newestFirst() {
            this.order = Order.DESC;
            return this;
        }

        /**
         * Limit the number of points returned ({@code 0} for all).
         *
         * @param maxPoints maximum points
         * @return this builder
         */
        public NativePointsQuery limit(long maxPoints) {
            if (maxPoints < 0)
                throw new IllegalArgumentException("limit must not be negative");
            this.limit = maxPoints;
            return this;
        }

        /**
         * Fetch float32 points.
         *
         * @return raw float32 points
         * @throws TsdbException on server or transport error
         */
        public Points execute() throws TsdbException {
            return client.queryPoints(seriesId, startMs, endMs, order, limit);
        }

        /**
         * Fetch typed points.
         *
         * @return typed points
         * @throws TsdbException on server or transport error
         */
        public ValuePoints executeValues() throws TsdbException {
            return client.queryValues(seriesId, startMs, endMs, order, limit);
        }
    }

    private static void check(int rc, String what) throws TsdbException {
        if (rc != 0)
            throw new TsdbException(rc, what, null);
    }
}
