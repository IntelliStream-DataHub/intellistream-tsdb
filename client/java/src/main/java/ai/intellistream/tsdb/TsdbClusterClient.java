// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Thread-safe, cluster-aware smart-routing client with per-node connection pooling, background topology refresh,
 * automatic reconnect, and TLS/mTLS/SNI support.
 *
 * <p>Maintains a cached routing table built from {@code TOPOLOGY} replies (mapping each volume ID and volume path
 * directly to its owning leader node) and a per-node pool of persistent {@link TsdbClient} connections. Requests route
 * straight to the owning leader in a single hop. A background daemon thread refreshes topology periodically
 * ({@link ClusterOptions#topologyRefresh()}) and wakes immediately on any {@code MOVED}, {@code UNAVAILABLE}, or
 * transport disconnect.
 *
 * <pre>{@code
 * try (TsdbClusterClient cluster = TsdbClusterClient.connect("192.0.2.1:7070,192.0.2.2:7070")) {
 *     long id = cluster.series("pump7.flow");
 *     cluster.insert(id, new long[] {1_700_000_000_000L}, new float[] {4.2f});
 *     Points pts = cluster.queryPoints(id, Long.MIN_VALUE, Long.MAX_VALUE);
 * }
 * }</pre>
 */
public final class TsdbClusterClient implements AutoCloseable {
    /** Role code for a volume's leader in TOPOLOGY ({@code TSDB_ROLE_OWNER}). */
    private static final int ROLE_OWNER = 1;
    /** Minimum spacing between reactive topology refreshes during failover bursts. */
    private static final long REACTIVE_COALESCE_NANOS = 50_000_000L;

    /** Maximum dense volume id cached in a flat array for O(1) lock-free routing. */
    private static final int FAST_VOL_LIMIT = 4096;

    private final List<String> seeds;
    private final ClusterOptions opts;
    private final ConnectOptions poolConnectOpts;
    private final ReconnectOptions reconnectOpts;
    private final long retryNanos;
    private final int maxIoAttempts;
    private final ConcurrentHashMap<String, NodePool> pools = new ConcurrentHashMap<>();
    private final AtomicInteger rr = new AtomicInteger();
    private final AtomicLong refreshes = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object refreshLock = new Object();
    private final Object routeLock = new Object();
    private boolean refreshRequested;
    private long lastRefreshNanos = System.nanoTime();
    private final Thread refreshThread;
    private volatile RouteTable routes;

    /**
     * Extracts the 0-based volume index encoded in a valid series id ({@code TSDB_SID_VOLUME}).
     *
     * @param seriesId the series id
     * @return 0-based volume id
     */
    public static int volumeOf(long seriesId) {
        return (int) (((seriesId >>> 32) - 1L) & 0xffffL);
    }

    /**
     * Connects to a cluster with default {@link ClusterOptions}.
     *
     * @param nodes comma-separated seed nodes ({@code "host:port,host:port,..."})
     * @return connected smart-routing cluster client
     * @throws TsdbException if no seed node answers or authentication fails
     */
    public static TsdbClusterClient connect(String nodes) throws TsdbException {
        return connect(nodes, ClusterOptions.defaults());
    }

    /**
     * Connects to a cluster described by {@code nodes}, fetches the initial {@code TOPOLOGY}, and starts the
     * background topology refresh thread.
     *
     * @param nodes comma-separated seed nodes ({@code "host:port,host:port,..."})
     * @param options cluster routing, pooling, TLS, auth, and refresh options
     * @return connected smart-routing cluster client
     * @throws TsdbException if the node list is invalid, no seed node answers, or authentication fails
     */
    public static TsdbClusterClient connect(String nodes, ClusterOptions options) throws TsdbException {
        Objects.requireNonNull(nodes, "nodes");
        Objects.requireNonNull(options, "options");
        List<String> seeds = new ArrayList<>();
        for (String n : nodes.split(",")) {
            if (n.isBlank())
                continue;
            String parsed = ErrorInfo.parseNode(n);
            if (parsed == null)
                throw new TsdbException(Status.ERR_INVALID, "\"" + n.trim() + "\" is not a host:port", null);
            seeds.add(parsed);
        }
        if (seeds.isEmpty())
            throw new TsdbException(Status.ERR_INVALID, "no nodes", null);
        options.connectOptions().validate();
        return new TsdbClusterClient(List.copyOf(seeds), options);
    }

    private TsdbClusterClient(List<String> seeds, ClusterOptions opts) throws TsdbException {
        this.seeds = seeds;
        this.opts = opts;
        this.reconnectOpts = opts.connectOptions().reconnectOptions();
        this.retryNanos = opts.retry().toNanos();
        this.maxIoAttempts = reconnectOpts.maxAttempts();
        /* Inside per-node pools, TsdbClusterClient handles MOVED routing and reconnect backoff directly. */
        this.poolConnectOpts = opts.connectOptions()
                .reconnect(reconnectOpts.setEnabled(false));

        TsdbClient first = null;
        String firstAddr = null;
        TsdbException lastErr = new TsdbException(Status.ERR_IO, "no reachable seed node", null);
        for (String addr : seeds) {
            try {
                first = dialNode(addr);
                firstAddr = addr;
                break;
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_AUTH || e.status() == Status.ERR_INVALID)
                    throw e;
                lastErr = e;
            }
        }
        if (first == null)
            throw lastErr;

        Topology topo;
        try {
            topo = first.topology();
        } catch (TsdbException e) {
            if (e.status() == Status.ERR_INVALID) {
                topo = new Topology(0L, List.of(), List.of());
            } else {
                closeQuietly(first);
                throw e;
            }
        }
        this.routes = withPools(RouteTable.from(topo, firstAddr, seeds));
        this.refreshes.set(1);
        poolFor(firstAddr).checkin(first);

        this.refreshThread = new Thread(this::refreshLoop, "tsdb-topo-refresh");
        this.refreshThread.setDaemon(true);
        this.refreshThread.start();
    }

    /**
     * Stops the background topology refresh thread and closes all pooled connections.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true))
            return;
        synchronized (refreshLock) {
            refreshLock.notifyAll();
        }
        try {
            refreshThread.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (NodePool p : pools.values())
            p.closeAll();
        pools.clear();
    }

    /**
     * Returns the currently cached cluster {@link Topology} snapshot without issuing a network request.
     *
     * @return cached topology
     */
    public Topology topology() {
        return routes.topology;
    }

    /**
     * Returns the generation number of the currently cached {@link Topology}.
     *
     * @return topology generation
     */
    public long topologyGeneration() {
        return routes.topology.generation();
    }

    /**
     * Returns the number of successful topology refreshes completed since connect (initial, periodic, and reactive).
     *
     * @return refresh count
     */
    public long refreshCount() {
        return refreshes.get();
    }

    /**
     * Forces an immediate topology refresh from the cluster and updates the routing table.
     *
     * @return refreshed topology
     * @throws TsdbException if no node can be reached
     */
    public Topology refreshTopology() throws TsdbException {
        ensureOpen();
        return doRefresh();
    }

    /**
     * Returns the cached leader node address for {@code volume}, or {@code null} if unknown.
     *
     * @param volume 0-based volume id
     * @return leader address ({@code host:port}) or {@code null}
     */
    public String routeForVolume(int volume) {
        return routes.volumeLeaders.get(volume);
    }

    /**
     * Returns the cached leader node address for {@code seriesId}, or {@code null} if its volume's leader is unknown.
     *
     * @param seriesId series id
     * @return leader address ({@code host:port}) or {@code null}
     */
    public String routeForSeries(long seriesId) {
        return routeForVolume(volumeOf(seriesId));
    }

    // ------------------------------------------------------------ Series & metadata

    /**
     * Returns the id of float32 series {@code name}, creating it if needed.
     *
     * @param name series name
     * @return series id
     * @throws TsdbException on failure
     */
    public long series(String name) throws TsdbException {
        return exec(this::pickAnyAddr, false, c -> c.series(name));
    }

    /**
     * Looks up an existing series by name.
     *
     * @param name series name
     * @return series id
     * @throws TsdbException with {@link Status#ERR_NOTFOUND} if missing
     */
    public long seriesLookup(String name) throws TsdbException {
        return exec(this::pickAnyAddr, true, c -> c.series(name, false));
    }

    /**
     * Creates or looks up a float32 series in volume {@code path}, routed directly to that volume's leader.
     *
     * @param name series name
     * @param path volume path
     * @return series id
     * @throws TsdbException on failure
     */
    public long seriesAt(String name, String path) throws TsdbException {
        return exec(() -> addrForPath(path), false, c -> c.seriesAt(name, path));
    }

    /**
     * Creates or looks up a typed series in optional volume {@code path}, routed directly to its leader.
     *
     * @param name series name
     * @param type value type
     * @param path volume path or {@code null}
     * @return series id
     * @throws TsdbException on failure
     */
    public long seriesCreate(String name, ValueType type, String path) throws TsdbException {
        return seriesCreate(name, type, path, false);
    }

    /**
     * Creates or looks up a typed series with optional unique timestamps in optional volume {@code path},
     * routed directly to its leader.
     *
     * @param name series name
     * @param type value type
     * @param path volume path or {@code null}
     * @param uniqueTimestamps if {@code true}, enforce unique timestamps (last-write-wins)
     * @return series id
     * @throws TsdbException on failure
     */
    public long seriesCreate(String name, ValueType type, String path, boolean uniqueTimestamps) throws TsdbException {
        return seriesCreateEx(name, type, path, uniqueTimestamps ? TsdbClient.SERIES_UNIQUE_TS : 0);
    }

    /**
     * Creates or looks up a typed series with explicit {@code flags} in optional volume {@code path},
     * routed directly to its leader.
     *
     * @param name series name
     * @param type value type
     * @param path volume path or {@code null}
     * @param flags immutable series flags bitmask (0 or {@link TsdbClient#SERIES_UNIQUE_TS})
     * @return series id
     * @throws TsdbException on failure
     */
    public long seriesCreateEx(String name, ValueType type, String path, int flags) throws TsdbException {
        return exec(() -> addrForPath(path), false, c -> c.seriesCreateEx(name, type, path, flags));
    }

    /**
     * Returns the name of {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @return series name
     * @throws TsdbException on failure
     */
    public String seriesName(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesName(seriesId));
    }

    /**
     * Returns the {@link ValueType} of {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @return value type
     * @throws TsdbException on failure
     */
    public ValueType seriesType(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesType(seriesId));
    }

    /**
     * Returns the immutable series flags of {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @return series flags bitmask
     * @throws TsdbException on failure
     */
    public int seriesFlags(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesFlags(seriesId));
    }

    /**
     * Lists series matching {@code prefix} on a cluster node.
     *
     * @param prefix name prefix filter (may be {@code null} or empty)
     * @param limit maximum entries to return (0 for default)
     * @param cursor inclusive minimum series id (0 to start)
     * @return page of series and next cursor
     * @throws TsdbException on failure
     */
    public SeriesListPage seriesList(String prefix, int limit, long cursor) throws TsdbException {
        return exec(this::pickAnyAddr, true, c -> c.seriesList(prefix, limit, cursor));
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}) in the default volume.
     *
     * @param name series name
     * @return series id
     * @throws TsdbException on failure
     */
    public long counterCreate(String name) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, null, 0);
    }

    /**
     * Creates or opens a fast persistent counter series ({@link ValueType#COUNTER}) in volume {@code path}.
     *
     * @param name series name
     * @param path volume path or {@code null}
     * @return series id
     * @throws TsdbException on failure
     */
    public long counterCreate(String name, String path) throws TsdbException {
        return seriesCreateEx(name, ValueType.COUNTER, path, 0);
    }

    /**
     * Adds {@code delta} to counter {@code seriesId} at timestamp {@code ts}, routed to its volume leader.
     *
     * @param seriesId counter series id
     * @param ts timestamp in ms since the epoch
     * @param delta signed delta
     * @throws TsdbException on failure
     */
    public void counterAdd(long seriesId, long ts, long delta) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.counterAdd(seriesId, ts, delta);
            return null;
        });
    }

    /**
     * Increments counter {@code seriesId} by {@code +1} at timestamp {@code ts}, routed to its volume leader.
     *
     * @param seriesId counter series id
     * @param ts timestamp in ms since the epoch
     * @throws TsdbException on failure
     */
    public void counterIncrement(long seriesId, long ts) throws TsdbException {
        counterAdd(seriesId, ts, 1L);
    }

    /**
     * Adds a batch of {@code deltas} to counter {@code seriesId} at {@code timestamps}, routed to its volume leader.
     *
     * @param seriesId counter series id
     * @param timestamps ms since the epoch
     * @param deltas signed deltas
     * @throws TsdbException on failure
     */
    public void counterAddBatch(long seriesId, long[] timestamps, long[] deltas) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.counterAddBatch(seriesId, timestamps, deltas);
            return null;
        });
    }

    /**
     * Returns the clamped {@code long} range total of counter {@code seriesId} in {@code [start, end)},
     * routed to its volume leader.
     *
     * @param seriesId counter series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @return clamped sum, or {@code 0} if empty
     * @throws TsdbException on failure
     */
    public long counterTotal(long seriesId, long start, long end) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.counterTotal(seriesId, start, end));
    }

    /**
     * Returns or creates a state code in {@code seriesId}'s volume, routed directly to its leader.
     *
     * @param seriesId series id
     * @param name state name
     * @return state code
     * @throws TsdbException on failure
     */
    public int state(long seriesId, String name) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), false, c -> c.state(seriesId, name));
    }

    /**
     * Looks up an existing state code in {@code seriesId}'s volume.
     *
     * @param seriesId series id
     * @param name state name
     * @return state code
     * @throws TsdbException on failure
     */
    public int stateLookup(long seriesId, String name) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.stateLookup(seriesId, name));
    }

    /**
     * Returns the state name for {@code code} in {@code seriesId}'s volume.
     *
     * @param seriesId series id
     * @param code state code
     * @return state name
     * @throws TsdbException on failure
     */
    public String stateName(long seriesId, int code) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.stateName(seriesId, code));
    }

    // ------------------------------------------------------------ Inserts

    /**
     * Inserts float32 rows into {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @param timestamps ms since the epoch
     * @param values float32 values
     * @throws TsdbException on failure
     */
    public void insert(long seriesId, long[] timestamps, float[] values) throws TsdbException {
        ensureOpen();
        int vol = volumeOf(seriesId);
        NodePool pool = poolForVolume(vol);
        TsdbClient client = null;
        try {
            client = pool.checkout();
            client.insert(seriesId, timestamps, values);
            pool.checkin(client);
        } catch (TsdbException e) {
            execAfterFailure(() -> addrForVolume(vol), pool, client, e, false, c -> {
                c.insert(seriesId, timestamps, values);
                return null;
            });
        } catch (Throwable t) {
            releaseAfterThrowable(pool, client);
            throw t;
        }
    }

    /**
     * Inserts float32 rows across one or more series, auto-routing single-volume batches zero-copy and partitioning
     * multi-volume batches per volume leader. Multi-volume inserts are not atomic across volumes: an error on one
     * volume may leave rows for other volumes already written.
     *
     * @param series series id per row
     * @param timestamps ms since the epoch
     * @param values float32 values
     * @throws TsdbException on failure
     */
    public void insert(long[] series, long[] timestamps, float[] values) throws TsdbException {
        Objects.requireNonNull(series, "series");
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (series.length != timestamps.length || series.length != values.length)
            throw new IllegalArgumentException("series, timestamps and values differ in length");
        if (series.length == 0)
            return;
        int firstVol = volumeOf(series[0]);
        boolean singleVol = true;
        for (int i = 1; i < series.length; i++) {
            if (volumeOf(series[i]) != firstVol) {
                singleVol = false;
                break;
            }
        }
        if (singleVol) {
            exec(() -> addrForVolume(firstVol), false, c -> {
                c.insert(series, timestamps, values);
                return null;
            });
            return;
        }
        Map<Integer, List<Integer>> byVol = new HashMap<>();
        for (int i = 0; i < series.length; i++)
            byVol.computeIfAbsent(volumeOf(series[i]), k -> new ArrayList<>()).add(i);
        for (Map.Entry<Integer, List<Integer>> e : byVol.entrySet()) {
            int vol = e.getKey();
            List<Integer> idxs = e.getValue();
            int m = idxs.size();
            long[] subS = new long[m];
            long[] subT = new long[m];
            float[] subV = new float[m];
            for (int j = 0; j < m; j++) {
                int idx = idxs.get(j);
                subS[j] = series[idx];
                subT[j] = timestamps[idx];
                subV[j] = values[idx];
            }
            exec(() -> addrForVolume(vol), false, c -> {
                c.insert(subS, subT, subV);
                return null;
            });
        }
    }

    /**
     * Inserts typed values (with optional nulls) into {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @param timestamps ms since the epoch
     * @param values typed column
     * @throws TsdbException on failure
     */
    public void insertSeriesValues(long seriesId, long[] timestamps, Column values) throws TsdbException {
        ensureOpen();
        int vol = volumeOf(seriesId);
        NodePool pool = poolForVolume(vol);
        TsdbClient client = null;
        try {
            client = pool.checkout();
            client.insertSeriesValues(seriesId, timestamps, values);
            pool.checkin(client);
        } catch (TsdbException e) {
            execAfterFailure(() -> addrForVolume(vol), pool, client, e, false, c -> {
                c.insertSeriesValues(seriesId, timestamps, values);
                return null;
            });
        } catch (Throwable t) {
            releaseAfterThrowable(pool, client);
            throw t;
        }
    }

    /**
     * Inserts typed values across one or more series, partitioning multi-volume batches per volume leader.
     * Multi-volume inserts are not atomic across volumes: an error on one volume may leave rows for other volumes
     * already written.
     *
     * @param series series id per row
     * @param timestamps ms since the epoch
     * @param values typed column
     * @throws TsdbException on failure
     */
    public void insertValues(long[] series, long[] timestamps, Column values) throws TsdbException {
        Objects.requireNonNull(series, "series");
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        if (series.length != timestamps.length || series.length != values.size())
            throw new IllegalArgumentException("series, timestamps and values differ in length");
        if (series.length == 0)
            return;
        int firstVol = volumeOf(series[0]);
        boolean singleVol = true;
        for (int i = 1; i < series.length; i++) {
            if (volumeOf(series[i]) != firstVol) {
                singleVol = false;
                break;
            }
        }
        if (singleVol) {
            exec(() -> addrForVolume(firstVol), false, c -> {
                c.insertValues(series, timestamps, values);
                return null;
            });
            return;
        }
        Map<Integer, List<Integer>> byVol = new HashMap<>();
        for (int i = 0; i < series.length; i++)
            byVol.computeIfAbsent(volumeOf(series[i]), k -> new ArrayList<>()).add(i);
        for (Map.Entry<Integer, List<Integer>> e : byVol.entrySet()) {
            int vol = e.getKey();
            List<Integer> idxs = e.getValue();
            int m = idxs.size();
            long[] subS = new long[m];
            long[] subT = new long[m];
            Column subCol = Column.allocate(values.type(), m);
            BitSet subNulls = values.nulls != null ? new BitSet() : null;
            for (int j = 0; j < m; j++) {
                int idx = idxs.get(j);
                subS[j] = series[idx];
                subT[j] = timestamps[idx];
                switch (values.type()) {
                case FLOAT32 -> subCol.floats[j] = values.floats[idx];
                case FLOAT64 -> subCol.doubles[j] = values.doubles[idx];
                case INT64, COUNTER -> subCol.longs[j] = values.longs[idx];
                case BOOL -> subCol.bools[j] = values.bools[idx];
                case STATE -> subCol.states[j] = values.states[idx];
                }
                if (subNulls != null && values.nulls.get(idx))
                    subNulls.set(j);
            }
            subCol.nulls = subNulls != null && !subNulls.isEmpty() ? subNulls : null;
            subCol.size = m;
            exec(() -> addrForVolume(vol), false, c -> {
                c.insertValues(subS, subT, subCol);
                return null;
            });
        }
    }

    // ------------------------------------------------------------ Queries

    /**
     * Queries float32 points in {@code [start, end)} directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @return points
     * @throws TsdbException on failure
     */
    public Points queryPoints(long seriesId, long start, long end) throws TsdbException {
        return queryPoints(seriesId, start, end, Order.ASC, 0);
    }

    /**
     * Queries float32 points with order and limit directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param order sort order
     * @param limit max points ({@code 0} for all)
     * @return points
     * @throws TsdbException on failure
     */
    public Points queryPoints(long seriesId, long start, long end, Order order, long limit) throws TsdbException {
        ensureOpen();
        int vol = volumeOf(seriesId);
        NodePool pool = poolForVolume(vol);
        TsdbClient client = null;
        try {
            client = pool.checkout();
            Points out = client.queryPoints(seriesId, start, end, order, limit);
            pool.checkin(client);
            return out;
        } catch (TsdbException e) {
            return execAfterFailure(() -> addrForVolume(vol), pool, client, e, true,
                    c -> c.queryPoints(seriesId, start, end, order, limit));
        } catch (Throwable t) {
            releaseAfterThrowable(pool, client);
            throw t;
        }
    }

    /**
     * Queries typed rows in {@code [start, end)} directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @return typed points
     * @throws TsdbException on failure
     */
    public ValuePoints queryValues(long seriesId, long start, long end) throws TsdbException {
        return queryValues(seriesId, start, end, Order.ASC, 0);
    }

    /**
     * Queries typed rows with order and limit directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param order sort order
     * @param limit max points ({@code 0} for all)
     * @return typed points
     * @throws TsdbException on failure
     */
    public ValuePoints queryValues(long seriesId, long start, long end, Order order, long limit) throws TsdbException {
        ensureOpen();
        int vol = volumeOf(seriesId);
        NodePool pool = poolForVolume(vol);
        TsdbClient client = null;
        try {
            client = pool.checkout();
            ValuePoints out = client.queryValues(seriesId, start, end, order, limit);
            pool.checkin(client);
            return out;
        } catch (TsdbException e) {
            return execAfterFailure(() -> addrForVolume(vol), pool, client, e, true,
                    c -> c.queryValues(seriesId, start, end, order, limit));
        } catch (Throwable t) {
            releaseAfterThrowable(pool, client);
            throw t;
        }
    }

    /**
     * Queries aggregated buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param intervalMs bucket width in ms ({@code 0} for one bucket)
     * @return buckets
     * @throws TsdbException on failure
     */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long intervalMs) throws TsdbException {
        ensureOpen();
        int vol = volumeOf(seriesId);
        NodePool pool = poolForVolume(vol);
        TsdbClient client = null;
        try {
            client = pool.checkout();
            List<Bucket> out = client.queryAgg(seriesId, start, end, intervalMs);
            pool.checkin(client);
            return out;
        } catch (TsdbException e) {
            return execAfterFailure(() -> addrForVolume(vol), pool, client, e, true,
                    c -> c.queryAgg(seriesId, start, end, intervalMs));
        } catch (Throwable t) {
            releaseAfterThrowable(pool, client);
            throw t;
        }
    }

    /**
     * Queries calendar-grouped buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param group calendar group or {@code null}
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return buckets
     * @throws TsdbException on failure
     */
    public List<Bucket> queryGroup(long seriesId, long start, long end, Group group, Order order, long limit)
            throws TsdbException {
        return queryGroup(seriesId, start, end, group, new QueryOptions(order, limit, false));
    }

    /** Runs a calendar-grouped aggregate query with {@link QueryOptions}, routed to the volume leader. */
    public List<Bucket> queryGroup(long seriesId, long start, long end, Group group, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryGroup(seriesId, start, end, group, queryOpts));
    }

    /**
     * Queries aggregated buckets with explicit order and limit directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param intervalMs bucket width in ms ({@code 0} for one bucket)
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return buckets
     * @throws TsdbException on failure
     */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long intervalMs, Order order, long limit)
            throws TsdbException {
        return queryAgg(seriesId, start, end, intervalMs, new QueryOptions(order, limit, false));
    }

    /** Runs a fixed-interval aggregate query with {@link QueryOptions}, routed to the volume leader. */
    public List<Bucket> queryAgg(long seriesId, long start, long end, long intervalMs, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryAgg(seriesId, start, end, intervalMs, queryOpts));
    }

    /**
     * Queries explicit-bound buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param bounds strictly increasing bucket start timestamps in ms
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return buckets
     * @throws TsdbException on failure
     */
    public List<Bucket> queryBounds(long seriesId, long start, long end, long[] bounds, Order order, long limit)
            throws TsdbException {
        return queryBounds(seriesId, start, end, bounds, new QueryOptions(order, limit, false));
    }

    /** Runs an explicit-bounds aggregate query with {@link QueryOptions}, routed to the volume leader. */
    public List<Bucket> queryBounds(long seriesId, long start, long end, long[] bounds, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryBounds(seriesId, start, end, bounds, queryOpts));
    }

    /**
     * Queries fixed-interval spread buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param intervalMs bucket width in ms ({@code 0} for one bucket)
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return spread buckets
     * @throws TsdbException on failure
     */
    public List<SpreadBucket> querySpread(long seriesId, long start, long end, long intervalMs, Order order,
            long limit) throws TsdbException {
        return querySpread(seriesId, start, end, intervalMs, new QueryOptions(order, limit, false));
    }

    /** Runs a fixed-interval spread query with {@link QueryOptions}, routed to the volume leader. */
    public List<SpreadBucket> querySpread(long seriesId, long start, long end, long intervalMs, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.querySpread(seriesId, start, end, intervalMs, queryOpts));
    }

    /**
     * Queries calendar-grouped spread buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param group calendar grouping
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return spread buckets
     * @throws TsdbException on failure
     */
    public List<SpreadBucket> querySpreadGroup(long seriesId, long start, long end, Group group, Order order,
            long limit) throws TsdbException {
        return querySpreadGroup(seriesId, start, end, group, new QueryOptions(order, limit, false));
    }

    /** Runs a calendar-grouped spread query with {@link QueryOptions}, routed to the volume leader. */
    public List<SpreadBucket> querySpreadGroup(long seriesId, long start, long end, Group group, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.querySpreadGroup(seriesId, start, end, group, queryOpts));
    }

    /**
     * Queries explicit-bound spread buckets directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param bounds strictly increasing bucket start timestamps in ms
     * @param order sort order
     * @param limit max buckets ({@code 0} for all)
     * @return spread buckets
     * @throws TsdbException on failure
     */
    public List<SpreadBucket> querySpreadBounds(long seriesId, long start, long end, long[] bounds, Order order,
            long limit) throws TsdbException {
        return querySpreadBounds(seriesId, start, end, bounds, new QueryOptions(order, limit, false));
    }

    /** Runs an explicit-bounds spread query with {@link QueryOptions}, routed to the volume leader. */
    public List<SpreadBucket> querySpreadBounds(long seriesId, long start, long end, long[] bounds,
            QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true,
                c -> c.querySpreadBounds(seriesId, start, end, bounds, queryOpts));
    }

    /** Runs a fixed-interval first/last query, routed to the volume leader (see {@link TsdbClient#queryFirstLast}). */
    public List<FirstLastBucket> queryFirstLast(long seriesId, long start, long end, long intervalMs,
            QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryFirstLast(seriesId, start, end, intervalMs, queryOpts));
    }

    /** Runs a calendar-grouped first/last query, routed to the volume leader. */
    public List<FirstLastBucket> queryFirstLastGroup(long seriesId, long start, long end, Group group,
            QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryFirstLastGroup(seriesId, start, end, group, queryOpts));
    }

    /** Runs an explicit-bounds first/last query, routed to the volume leader. */
    public List<FirstLastBucket> queryFirstLastBounds(long seriesId, long start, long end, long[] bounds,
            QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true,
                c -> c.queryFirstLastBounds(seriesId, start, end, bounds, queryOpts));
    }

    /** Resamples a series onto a regular grid, routed to the volume leader (see {@link TsdbClient#queryResample}). */
    public ValuePoints queryResample(long seriesId, long start, long end, long stepMs, ResampleOptions o)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryResample(seriesId, start, end, stepMs, o));
    }

    /** Queries float32 rows with {@link QueryOptions}, routed to the volume leader. */
    public Points queryPoints(long seriesId, long start, long end, QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryPoints(seriesId, start, end, queryOpts));
    }

    /** Queries typed rows with {@link QueryOptions}, routed to the volume leader. */
    public ValuePoints queryValues(long seriesId, long start, long end, QueryOptions queryOpts) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryValues(seriesId, start, end, queryOpts));
    }

    /** Queries LTTB-downsampled points with {@link QueryOptions}, routed to the volume leader. */
    public ValuePoints queryLttb(long seriesId, long start, long end, long threshold, QueryOptions queryOpts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryLttb(seriesId, start, end, threshold, queryOpts));
    }

    /**
     * Queries fixed-interval time-weighted averages directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param intervalMs bucket width in ms ({@code 0} for one bucket)
     * @param opts time-weighted average options
     * @return time-weighted average buckets
     * @throws TsdbException on failure
     */
    public List<TwaBucket> queryTwa(long seriesId, long start, long end, long intervalMs, TwaOptions opts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryTwa(seriesId, start, end, intervalMs, opts));
    }

    /**
     * Queries calendar-grouped time-weighted averages directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param group calendar grouping
     * @param opts time-weighted average options
     * @return time-weighted average buckets
     * @throws TsdbException on failure
     */
    public List<TwaBucket> queryTwaGroup(long seriesId, long start, long end, Group group, TwaOptions opts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryTwaGroup(seriesId, start, end, group, opts));
    }

    /**
     * Queries explicit-bound time-weighted averages directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param bounds strictly increasing bucket start timestamps in ms
     * @param opts time-weighted average options
     * @return time-weighted average buckets
     * @throws TsdbException on failure
     */
    public List<TwaBucket> queryTwaBounds(long seriesId, long start, long end, long[] bounds, TwaOptions opts)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryTwaBounds(seriesId, start, end, bounds, opts));
    }

    /**
     * Queries LTTB-downsampled points directly from {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @param threshold target point count (at least 3)
     * @param order sort order
     * @param limit max returned points ({@code 0} for all)
     * @return downsampled typed points
     * @throws TsdbException on failure
     */
    public ValuePoints queryLttb(long seriesId, long start, long end, long threshold, Order order, long limit)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true,
                c -> c.queryLttb(seriesId, start, end, threshold, order, limit));
    }

    /**
     * Starts a fluent time-weighted average (TWA) query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent time-weighted average query builder
     */
    public Queries.TimeWeightedAverageQuery timeWeightedAverage(long seriesId) {
        return new Queries.TimeWeightedAverageQuery(this, seriesId);
    }

    /**
     * Starts a fluent aggregate (count/sum/min/max/average) query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent aggregate query builder
     */
    public Queries.AggregateQuery aggregate(long seriesId) {
        return new Queries.AggregateQuery(this, seriesId);
    }

    /**
     * Starts a fluent spread (variance/std-dev/range) query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent spread query builder
     */
    public Queries.SpreadQuery spread(long seriesId) {
        return new Queries.SpreadQuery(this, seriesId);
    }

    /**
     * Starts a fluent first/last (candles, counter deltas) query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent first/last query builder
     */
    public Queries.FirstLastQuery firstLast(long seriesId) {
        return new Queries.FirstLastQuery(this, seriesId);
    }

    /**
     * Starts a fluent resampling query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent resampling query builder
     */
    public Queries.ResampleQuery resample(long seriesId) {
        return new Queries.ResampleQuery(this, seriesId);
    }

    /**
     * Starts a fluent LTTB downsampling query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent downsampling query builder
     */
    public Queries.DownsampleQuery downsample(long seriesId) {
        return new Queries.DownsampleQuery(this, seriesId);
    }

    /**
     * Starts a fluent raw points query routed to {@code seriesId}'s volume leader.
     *
     * @param seriesId series id
     * @return fluent raw points query builder
     */
    public Queries.PointsQuery points(long seriesId) {
        return new Queries.PointsQuery(this, seriesId);
    }

    /**
     * Deletes {@code [start, end)} from {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start instant
     * @param end exclusive end instant
     * @throws TsdbException on failure
     */
    public void deleteRange(long seriesId, Instant start, Instant end) throws TsdbException {
        Objects.requireNonNull(start, "start");
        Objects.requireNonNull(end, "end");
        deleteRange(seriesId, start.toEpochMilli(), end.toEpochMilli());
    }

    /**
     * Sets per-series retention using a {@link Duration} ({@link Duration#ZERO} disables).
     *
     * @param seriesId series id
     * @param retention retention duration
     * @throws TsdbException on failure
     */
    public void setRetention(long seriesId, Duration retention) throws TsdbException {
        Objects.requireNonNull(retention, "retention");
        if (retention.isNegative())
            throw new IllegalArgumentException("retention must not be negative");
        long ms = retention.isZero() ? 0L : Math.max(1L, retention.toMillis());
        setRetention(seriesId, ms);
    }

    /**
     * Reads per-series retention as a {@link Duration} ({@link Duration#ZERO} means no limit).
     *
     * @param seriesId series id
     * @return retention duration
     * @throws TsdbException on failure
     */
    public Duration getRetentionDuration(long seriesId) throws TsdbException {
        return Duration.ofMillis(getRetention(seriesId));
    }

    /**
     * Deletes {@code [start, end)} from {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @param start inclusive start ms
     * @param end exclusive end ms
     * @throws TsdbException on failure
     */
    public void deleteRange(long seriesId, long start, long end) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.deleteRange(seriesId, start, end);
            return null;
        });
    }

    /**
     * Sets per-series retention on {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @param limitMs retention window in ms ({@code 0} disables)
     * @throws TsdbException on failure
     */
    public void setRetention(long seriesId, long limitMs) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.setRetention(seriesId, limitMs);
            return null;
        });
    }

    /**
     * Sets a persistent default retention limit for all existing and future series across the cluster.
     *
     * @param limitMs retention window in ms ({@code 0} disables)
     * @throws TsdbException on failure
     */
    public void setRetentionAll(long limitMs) throws TsdbException {
        exec(this::pickAnyAddr, false, c -> {
            c.setRetentionAll(limitMs);
            return null;
        });
    }

    /**
     * Sets retention on a list of specified series, grouped by volume and routed to each volume's leader.
     *
     * @param seriesIds series ids
     * @param limitMs retention window in ms ({@code 0} disables)
     * @throws TsdbException on failure
     */
    public void setRetentionMulti(long[] seriesIds, long limitMs) throws TsdbException {
        if (seriesIds == null || limitMs < 0)
            throw new TsdbException(Status.ERR_INVALID, "invalid setRetentionMulti arguments", null);
        if (seriesIds.length == 0)
            return;
        int firstVol = volumeOf(seriesIds[0]);
        boolean sameVol = true;
        for (int i = 1; i < seriesIds.length; i++) {
            if (volumeOf(seriesIds[i]) != firstVol) {
                sameVol = false;
                break;
            }
        }
        if (sameVol) {
            final int vol = firstVol;
            exec(() -> addrForVolume(vol), false, c -> {
                c.setRetentionMulti(seriesIds, limitMs);
                return null;
            });
            return;
        }
        java.util.LinkedHashMap<Integer, java.util.ArrayList<Long>> byVol = new java.util.LinkedHashMap<>();
        for (long id : seriesIds)
            byVol.computeIfAbsent(volumeOf(id), k -> new java.util.ArrayList<>()).add(id);
        for (var e : byVol.entrySet()) {
            int vol = e.getKey();
            java.util.ArrayList<Long> list = e.getValue();
            long[] sub = new long[list.size()];
            for (int i = 0; i < sub.length; i++)
                sub[i] = list.get(i);
            exec(() -> addrForVolume(vol), false, c -> {
                c.setRetentionMulti(sub, limitMs);
                return null;
            });
        }
    }

    /**
     * Reads per-series retention on {@code seriesId}, routed directly to its volume leader.
     *
     * @param seriesId series id
     * @return retention window in ms
     * @throws TsdbException on failure
     */
    public long getRetention(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.retention(seriesId));
    }

    /** Creates a series with opt-in error-bounded lossy compression, routed to {@code path}'s leader. */
    public long createLossySeries(String name, ValueType type, String path, int flags, LossyConfig lossy)
            throws TsdbException {
        return exec(() -> addrForPath(path), false, c -> c.createLossySeries(name, type, path, flags, lossy));
    }

    /**
     * Creates a float series with a declared deadband or swinging-door filter, routed to {@code path}'s leader.
     *
     * @param name series name
     * @param type must be {@link ValueType#FLOAT32} or {@link ValueType#FLOAT64}
     * @param path volume directory on the server, or {@code null} for the default volume
     * @param flags immutable series flags bitmask (0 or {@link TsdbClient#SERIES_UNIQUE_TS})
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR})
     * @return series id
     * @throws TsdbException on validation, server, or transport error
     */
    public long createSeriesFiltered(String name, ValueType type, String path, int flags, LossyConfig filterCfg)
            throws TsdbException {
        try {
            SeriesFilter.validateConfig(filterCfg);
        } catch (IllegalArgumentException e) {
            throw new TsdbException(Status.ERR_INVALID, e.getMessage(), e);
        }
        return exec(() -> addrForPath(path), false, c -> c.createSeriesFiltered(name, type, path, flags, filterCfg));
    }

    /**
     * Declares a deadband or swinging-door filter on an existing float series, routed to its volume leader.
     *
     * @param seriesId series id
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR})
     * @return effective {@code from_ts}
     * @throws TsdbException on validation, server, or transport error
     */
    public long declareFilter(long seriesId, LossyConfig filterCfg) throws TsdbException {
        try {
            SeriesFilter.validateConfig(filterCfg);
        } catch (IllegalArgumentException e) {
            throw new TsdbException(Status.ERR_INVALID, e.getMessage(), e);
        }
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), false, c -> c.declareFilter(seriesId, filterCfg));
    }

    /**
     * Filters {@code (timestamps, values)} through {@code filter} and inserts any kept points into {@code seriesId},
     * routed to its volume leader.
     *
     * @param seriesId series id
     * @param filter client-side filter state for {@code seriesId}
     * @param timestamps sample timestamps in ms since the epoch
     * @param values float32 or float64 column matching {@code timestamps.length}
     * @param flush if {@code true}, flush any pending swinging-door point after the batch
     * @return number of kept points sent to the server
     * @throws TsdbException on server or transport error
     */
    public int insertSeriesFiltered(long seriesId, SeriesFilter filter, long[] timestamps, Column values, boolean flush)
            throws TsdbException {
        java.util.Objects.requireNonNull(filter, "filter");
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

    /** Creates a series atomically with a full lossy history, routed to {@code path}'s leader. */
    public long createLossySeriesHistory(String name, ValueType type, String path, int flags, List<LossyConfig> history)
            throws TsdbException {
        return exec(() -> addrForPath(path), false, c -> c.createLossySeriesHistory(name, type, path, flags, history));
    }

    /** Changes an existing float series' lossy setting, routed to its volume leader. */
    public long setLossy(long seriesId, LossyConfig lossy) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), false, c -> c.setLossy(seriesId, lossy));
    }

    /** Changes the lossy setting of {@code seriesIds} across cluster volumes (W14: one frame per volume per exec). */
    public long[] setLossyMulti(long[] seriesIds, LossyConfig lossy) throws TsdbException {
        if (seriesIds == null || lossy == null)
            throw new TsdbException(Status.ERR_INVALID, "invalid setLossyMulti arguments", null);
        if (seriesIds.length == 0)
            return new long[0];
        if (seriesIds.length > 1) {
            long[] sorted = java.util.Arrays.copyOf(seriesIds, seriesIds.length);
            java.util.Arrays.sort(sorted);
            for (int i = 1; i < sorted.length; i++) {
                if (sorted[i] == sorted[i - 1])
                    throw new TsdbException(Status.ERR_INVALID, "duplicate series id in setLossyMulti", null);
            }
        }
        java.util.LinkedHashMap<Integer, java.util.ArrayList<Integer>> byVol = new java.util.LinkedHashMap<>();
        for (int i = 0; i < seriesIds.length; i++)
            byVol.computeIfAbsent(volumeOf(seriesIds[i]), k -> new java.util.ArrayList<>()).add(i);
        long[] outEff = new long[seriesIds.length];
        boolean anyApplied = false;
        for (var e : byVol.entrySet()) {
            int vol = e.getKey();
            java.util.ArrayList<Integer> idxs = e.getValue();
            for (int off = 0; off < idxs.size(); off += Protocol.LOSSY_MULTI_MAX) {
                int chunk = Math.min(Protocol.LOSSY_MULTI_MAX, idxs.size() - off);
                long[] sub = new long[chunk];
                for (int i = 0; i < chunk; i++)
                    sub[i] = seriesIds[idxs.get(off + i)];
                try {
                    long[] effs = exec(() -> addrForVolume(vol), false, c -> c.setLossyMultiFrame(sub, 0, chunk, lossy));
                    for (int i = 0; i < chunk; i++)
                        outEff[idxs.get(off + i)] = effs[i];
                    anyApplied = true;
                } catch (TsdbException ex) {
                    if (anyApplied && ex.status() != Status.ERR_IO && ex.status() != Status.ERR_CORRUPT)
                        throw new TsdbException(Status.ERR_PARTIAL, "setLossyMulti partially applied", ex);
                    throw ex;
                }
            }
        }
        return outEff;
    }

    /** Reads the active lossy setting of {@code seriesId}, routed to its volume leader. */
    public LossyConfig seriesLossy(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesLossy(seriesId));
    }

    /** Reads the full lossy history of {@code seriesId}, routed to its volume leader. */
    public List<LossyConfig> seriesLossyHistory(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesLossyHistory(seriesId));
    }

    /** Reads the conservative error bound of {@code seriesId} over {@code [start, end)}, routed to its volume leader. */
    public LossyBound seriesLossyBound(long seriesId, long start, long end) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesLossyBound(seriesId, start, end));
    }

    /** Adds a rule-based lossy default on {@code volume} (or {@link LossyRule#ALL_VOLUMES}). */
    public long lossyRuleAdd(int volume, int selKind, String pattern, LossyConfig cfg, int flags)
            throws TsdbException {
        if (volume != LossyRule.ALL_VOLUMES)
            return exec(() -> addrForVolume(volume), false, c -> c.lossyRuleAdd(volume, selKind, pattern, cfg, flags));
        return exec(this::pickAnyAddr, false, c -> c.lossyRuleAdd(volume, selKind, pattern, cfg, flags));
    }

    /** Drops an active lossy rule by id on {@code volume}. */
    public void lossyRuleDrop(int volume, long ruleId) throws TsdbException {
        exec(() -> addrForVolume(volume), false, c -> {
            c.lossyRuleDrop(volume, ruleId);
            return null;
        });
    }

    /** Lists active lossy rules on {@code volume} (or {@link LossyRule#ALL_VOLUMES}). */
    public List<LossyRule> lossyRuleList(int volume) throws TsdbException {
        if (volume != LossyRule.ALL_VOLUMES)
            return exec(() -> addrForVolume(volume), true, c -> c.lossyRuleList(volume));
        return exec(this::pickAnyAddr, true, c -> c.lossyRuleList(volume));
    }

    /** Sets or disables the age-based summary policy of {@code seriesId}, routed to its volume leader. */
    public void seriesSetSummary(long seriesId, SummaryPolicy policy) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.seriesSetSummary(seriesId, policy);
            return null;
        });
    }

    /** Reads the active age-based summary policy of {@code seriesId}, routed to its volume leader. */
    public SummaryPolicy seriesSummary(long seriesId) throws TsdbException {
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.seriesSummary(seriesId));
    }

    /** Adds a rule-based age summarization default on {@code volume} (or {@link SummaryRule#ALL_VOLUMES}). */
    public long summaryRuleAdd(int volume, int selKind, String pattern, SummaryPolicy policy, int flags)
            throws TsdbException {
        if (volume != SummaryRule.ALL_VOLUMES)
            return exec(() -> addrForVolume(volume), false,
                    c -> c.summaryRuleAdd(volume, selKind, pattern, policy, flags));
        return exec(this::pickAnyAddr, false, c -> c.summaryRuleAdd(volume, selKind, pattern, policy, flags));
    }

    /** Drops an active summary rule by id on {@code volume}. */
    public void summaryRuleDrop(int volume, long ruleId) throws TsdbException {
        exec(() -> addrForVolume(volume), false, c -> {
            c.summaryRuleDrop(volume, ruleId);
            return null;
        });
    }

    /** Lists active summary rules on {@code volume} (or {@link SummaryRule#ALL_VOLUMES}). */
    public List<SummaryRule> summaryRuleList(int volume) throws TsdbException {
        if (volume != SummaryRule.ALL_VOLUMES)
            return exec(() -> addrForVolume(volume), true, c -> c.summaryRuleList(volume));
        return exec(this::pickAnyAddr, true, c -> c.summaryRuleList(volume));
    }

    /** Inserts typed values into {@code seriesId} bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}). */
    public void insertSeriesValuesExact(long seriesId, long[] timestamps, Column values) throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.insertSeriesValuesExact(seriesId, timestamps, values);
            return null;
        });
    }

    /** Replaces {@code [start, end)} in {@code seriesId} bypassing lossy rounding ({@link LossyConfig#WRITE_EXACT}). */
    public void replaceRangeExact(long seriesId, long start, long end, long[] timestamps, Column values)
            throws TsdbException {
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.replaceRangeExact(seriesId, start, end, timestamps, values);
            return null;
        });
    }

    // ------------------------------------------------------------ Routing & pooling internals

    @FunctionalInterface
    private interface AddrPicker {
        String pick();
    }

    @FunctionalInterface
    private interface ClientCall<T> {
        T run(TsdbClient c) throws TsdbException;
    }

    private void ensureOpen() {
        if (closed.get())
            throw new IllegalStateException("cluster client is closed");
    }

    private void releaseAfterThrowable(NodePool pool, TsdbClient client) {
        if (client == null)
            return;
        if (client.isOpen())
            pool.checkin(client);
        else
            closeQuietly(client);
    }

    private <T> T execAfterFailure(AddrPicker picker, NodePool pool, TsdbClient client, TsdbException firstErr,
            boolean idempotent, ClientCall<T> call) throws TsdbException {
        long deadline = 0;
        boolean deadlineSet = false;
        int movedTries = 0;
        int ioAttempt = 0;
        String target = pool.addr;
        TsdbException e = firstErr;
        if (client == null) {
            /* failure happened in pool.checkout() */
            if (e.status() == Status.ERR_AUTH || e.status() == Status.ERR_INVALID)
                throw e;
            triggerRefresh();
            if (ioAttempt >= maxIoAttempts)
                throw e;
            sleepQuietly(reconnectOpts.delayMillis(ioAttempt));
            ioAttempt++;
            tryRefreshQuietly();
            String next = picker.pick();
            target = next.equals(target) ? pickAnyAddr() : next;
        } else {
            if (e.status() == Status.ERR_MOVED) {
                ErrorInfo info = client.lastError();
                pool.checkin(client);
                applyMoved(info);
                triggerRefresh();
                if (retryNanos <= 0)
                    throw e;
                long now = System.nanoTime();
                deadline = now + retryNanos;
                deadlineSet = true;
                long delay = !info.moved().isEmpty()
                        && (info.moved().get(0).flags() & ErrorInfo.MOVED_HANDOFF) != 0 ? 200L : 0L;
                if (deadline - now < delay * 1_000_000L)
                    throw e;
                sleepQuietly(delay);
                movedTries++;
                String next = null;
                for (ErrorInfo.Moved m : info.moved()) {
                    if (!m.addr().isEmpty()) {
                        next = ErrorInfo.parseNode(m.addr());
                        if (next != null)
                            break;
                    }
                }
                target = next != null ? next : pickAnyAddr();
            } else if (e.status() == Status.ERR_UNAVAILABLE) {
                ErrorInfo info = client.lastError();
                pool.checkin(client);
                if (info.lost() || retryNanos <= 0)
                    throw e;
                triggerRefresh();
                long now = System.nanoTime();
                deadline = now + retryNanos;
                deadlineSet = true;
                long delay = !info.hasBody() || info.unavailable().isEmpty()
                        ? 1000L
                        : Math.max(1L, Math.min(60_000L, info.retryAfterMs()));
                if (deadline - now < delay * 1_000_000L)
                    throw e;
                sleepQuietly(delay);
                target = picker.pick();
            } else if (e.status() == Status.ERR_IO) {
                closeQuietly(client);
                triggerRefresh();
                if (!idempotent || ioAttempt >= maxIoAttempts)
                    throw e;
                sleepQuietly(reconnectOpts.delayMillis(ioAttempt));
                ioAttempt++;
                tryRefreshQuietly();
                target = picker.pick();
            } else {
                releaseAfterThrowable(pool, client);
                throw e;
            }
        }
        return execLoop(picker, idempotent, call, target, deadline, deadlineSet, movedTries, ioAttempt);
    }

    private <T> T exec(AddrPicker picker, boolean idempotent, ClientCall<T> call) throws TsdbException {
        ensureOpen();
        return execLoop(picker, idempotent, call, picker.pick(), 0, false, 0, 0);
    }

    private <T> T execLoop(AddrPicker picker, boolean idempotent, ClientCall<T> call, String target,
            long deadline, boolean deadlineSet, int movedTries, int ioAttempt) throws TsdbException {
        for (;;) {
            NodePool pool = poolFor(target);
            TsdbClient client;
            try {
                client = pool.checkout();
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_AUTH || e.status() == Status.ERR_INVALID)
                    throw e;
                triggerRefresh();
                if (ioAttempt >= maxIoAttempts)
                    throw e;
                sleepQuietly(reconnectOpts.delayMillis(ioAttempt));
                ioAttempt++;
                tryRefreshQuietly();
                String next = picker.pick();
                target = next.equals(target) ? pickAnyAddr() : next;
                continue;
            }

            try {
                T out = call.run(client);
                pool.checkin(client);
                return out;
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_MOVED) {
                    ErrorInfo info = client.lastError();
                    pool.checkin(client);
                    applyMoved(info);
                    triggerRefresh();
                    if (retryNanos <= 0)
                        throw e;
                    long now = System.nanoTime();
                    if (!deadlineSet) {
                        deadline = now + retryNanos;
                        deadlineSet = true;
                    }
                    long delay = !info.moved().isEmpty()
                            && (info.moved().get(0).flags() & ErrorInfo.MOVED_HANDOFF) != 0 ? 200L : 0L;
                    if (movedTries > 0)
                        delay = Math.max(delay, Math.min(50L * movedTries, 1000L));
                    if (deadline - now < delay * 1_000_000L)
                        throw e;
                    sleepQuietly(delay);
                    movedTries++;
                    String next = null;
                    for (ErrorInfo.Moved m : info.moved()) {
                        if (!m.addr().isEmpty()) {
                            next = ErrorInfo.parseNode(m.addr());
                            if (next != null)
                                break;
                        }
                    }
                    target = next != null ? next : pickAnyAddr();
                } else if (e.status() == Status.ERR_UNAVAILABLE) {
                    ErrorInfo info = client.lastError();
                    pool.checkin(client);
                    if (info.lost() || retryNanos <= 0)
                        throw e;
                    triggerRefresh();
                    long now = System.nanoTime();
                    if (!deadlineSet) {
                        deadline = now + retryNanos;
                        deadlineSet = true;
                    }
                    long delay = !info.hasBody() || info.unavailable().isEmpty()
                            ? 1000L
                            : Math.max(1L, Math.min(60_000L, info.retryAfterMs()));
                    if (deadline - now < delay * 1_000_000L)
                        throw e;
                    sleepQuietly(delay);
                    target = picker.pick();
                } else if (e.status() == Status.ERR_IO) {
                    closeQuietly(client);
                    triggerRefresh();
                    if (!idempotent || ioAttempt >= maxIoAttempts)
                        throw e;
                    sleepQuietly(reconnectOpts.delayMillis(ioAttempt));
                    ioAttempt++;
                    tryRefreshQuietly();
                    target = picker.pick();
                } else {
                    releaseAfterThrowable(pool, client);
                    throw e;
                }
            } catch (Throwable t) {
                releaseAfterThrowable(pool, client);
                throw t;
            }
        }
    }

    private void applyMoved(ErrorInfo info) {
        synchronized (routeLock) {
            RouteTable cur = routes;
            Map<Integer, String> leaders = new HashMap<>(cur.volumeLeaders);
            Map<Integer, Long> epochs = new HashMap<>(cur.volumeEpochs);
            Map<String, String> paths = new HashMap<>(cur.pathLeaders);
            Set<Integer> movedVols = new HashSet<>(cur.movedVols);
            List<String> alive = new ArrayList<>(cur.aliveNodes);
            boolean changed = false;
            for (ErrorInfo.Moved m : info.moved()) {
                if (!m.addr().isEmpty()) {
                    String a = ErrorInfo.parseNode(m.addr());
                    if (a != null) {
                        long prevEpoch = epochs.getOrDefault(m.vol(), 0L);
                        if (Long.compareUnsigned(m.epoch(), prevEpoch) >= 0) {
                            leaders.put(m.vol(), a);
                            epochs.put(m.vol(), m.epoch());
                            movedVols.add(m.vol());
                            if (!alive.contains(a))
                                alive.add(a);
                            for (Topology.Vol v : cur.topology.volumes()) {
                                if (v.vol() == m.vol() && !v.path().isEmpty())
                                    paths.put(v.path(), a);
                            }
                            changed = true;
                        }
                    }
                }
            }
            if (changed) {
                routes = withPools(new RouteTable(cur.topology, Map.copyOf(leaders), Map.copyOf(epochs),
                        Set.copyOf(movedVols), Map.copyOf(paths), List.copyOf(alive), null));
            }
        }
    }

    private RouteTable withPools(RouteTable rt) {
        int maxVol = -1;
        for (Integer vol : rt.volumeLeaders.keySet()) {
            int v = vol;
            if (v >= 0 && v < FAST_VOL_LIMIT && v > maxVol)
                maxVol = v;
        }
        NodePool[] volPools = maxVol >= 0 ? new NodePool[maxVol + 1] : null;
        if (volPools != null) {
            for (Map.Entry<Integer, String> e : rt.volumeLeaders.entrySet()) {
                int v = e.getKey();
                if (v >= 0 && v < volPools.length)
                    volPools[v] = poolFor(e.getValue());
            }
        }
        return new RouteTable(rt.topology, rt.volumeLeaders, rt.volumeEpochs, rt.movedVols, rt.pathLeaders,
                rt.aliveNodes, volPools);
    }

    private NodePool poolFor(String addr) {
        NodePool p = pools.get(addr);
        return p != null ? p : pools.computeIfAbsent(addr, a -> new NodePool(a, opts.connectionsPerNode()));
    }

    private NodePool poolForVolume(int vol) {
        RouteTable rt = routes;
        NodePool[] vp = rt.volumePools;
        if (vp != null && vol >= 0 && vol < vp.length) {
            NodePool p = vp[vol];
            if (p != null && pools.get(p.addr) == p)
                return p;
        }
        String a = rt.volumeLeaders.get(vol);
        return poolFor(a != null ? a : pickAnyAddr());
    }

    private String pickAnyAddr() {
        List<String> list = routes.aliveNodes.isEmpty() ? seeds : routes.aliveNodes;
        return list.get(Math.floorMod(rr.getAndIncrement(), list.size()));
    }

    private String addrForVolume(int vol) {
        String a = routes.volumeLeaders.get(vol);
        return a != null ? a : pickAnyAddr();
    }

    private String addrForPath(String path) {
        if (path != null && !path.isEmpty()) {
            String a = routes.pathLeaders.get(path);
            if (a != null)
                return a;
        }
        return pickAnyAddr();
    }

    private TsdbClient dialNode(String addr) throws TsdbException {
        int colon = addr.lastIndexOf(':');
        String host = addr.substring(0, colon);
        if (host.startsWith("[") && host.endsWith("]"))
            host = host.substring(1, host.length() - 1);
        int port = Integer.parseInt(addr.substring(colon + 1));
        TsdbClient c = TsdbClient.connect(host, port, poolConnectOpts);
        c.setRetry(Duration.ZERO);
        if (opts.compression() != -1)
            c.setCompression(opts.compression());
        return c;
    }

    private void triggerRefresh() {
        if (closed.get())
            return;
        synchronized (refreshLock) {
            refreshRequested = true;
            refreshLock.notify();
        }
    }

    private void tryRefreshQuietly() {
        try {
            doRefresh();
        } catch (TsdbException ignored) {
            /* best effort */
        }
    }

    private Topology doRefresh() throws TsdbException {
        RouteTable cur = routes;
        List<String> candidates = new ArrayList<>(cur.aliveNodes);
        for (String s : seeds) {
            if (!candidates.contains(s))
                candidates.add(s);
        }
        if (!candidates.isEmpty()) {
            int rot = Math.floorMod(rr.getAndIncrement(), candidates.size());
            if (rot > 0) {
                List<String> rotated = new ArrayList<>(candidates.size());
                rotated.addAll(candidates.subList(rot, candidates.size()));
                rotated.addAll(candidates.subList(0, rot));
                candidates = rotated;
            }
        }
        TsdbException lastErr = new TsdbException(Status.ERR_IO, "no reachable cluster node", null);
        for (String addr : candidates) {
            NodePool pool = poolFor(addr);
            TsdbClient c = null;
            try {
                c = pool.checkout();
                Topology topo = c.topology();
                pool.checkin(c);
                c = null;
                RouteTable next = RouteTable.from(topo, addr, seeds);
                List<NodePool> evicted = null;
                synchronized (routeLock) {
                    RouteTable prev = routes;
                    boolean sameGen = next.topology.generation() == prev.topology.generation();
                    if (!sameGen || !prev.movedVols.isEmpty()) {
                        RouteTable merged = withPools(mergePolled(prev, next, sameGen));
                        routes = merged;
                        evicted = detachDepartedPoolsLocked(activeAddresses(merged));
                    }
                }
                if (evicted != null) {
                    for (NodePool removed : evicted)
                        removed.closeAll();
                }
                refreshes.incrementAndGet();
                return topo;
            } catch (TsdbException e) {
                if (c != null)
                    closeQuietly(c);
                if (e.status() == Status.ERR_AUTH)
                    throw e;
                lastErr = e;
            }
        }
        throw lastErr;
    }

    private void refreshLoop() {
        long intervalMs = opts.topologyRefresh().toMillis();
        while (!closed.get()) {
            synchronized (refreshLock) {
                while (!closed.get() && !refreshRequested) {
                    try {
                        if (intervalMs <= 0) {
                            refreshLock.wait();
                        } else {
                            refreshLock.wait(intervalMs);
                            break;
                        }
                    } catch (InterruptedException e) {
                        if (closed.get())
                            return;
                    }
                }
                if (closed.get())
                    return;
                long elapsed = System.nanoTime() - lastRefreshNanos;
                if (refreshRequested && elapsed < REACTIVE_COALESCE_NANOS) {
                    long waitMs = Math.max(1L, (REACTIVE_COALESCE_NANOS - elapsed) / 1_000_000L);
                    try {
                        refreshLock.wait(waitMs);
                    } catch (InterruptedException e) {
                        if (closed.get())
                            return;
                    }
                    if (closed.get())
                        return;
                }
                refreshRequested = false;
                lastRefreshNanos = System.nanoTime();
            }
            tryRefreshQuietly();
        }
    }

    private static void sleepQuietly(long ms) throws TsdbException {
        if (ms <= 0)
            return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TsdbException(Status.ERR_IO, "interrupted", e);
        }
    }

    private static void closeQuietly(TsdbClient c) {
        try {
            c.close();
        } catch (TsdbException | RuntimeException ignored) {
            /* best effort */
        }
    }

    private final class NodePool {
        final String addr;
        private final AtomicReferenceArray<TsdbClient> slots;
        private final int cap;

        NodePool(String addr, int maxIdle) {
            this.addr = addr;
            this.cap = maxIdle;
            this.slots = new AtomicReferenceArray<>(maxIdle);
        }

        private int slotStart() {
            return cap > 1 ? ((int) Thread.currentThread().getId() & Integer.MAX_VALUE) % cap : 0;
        }

        TsdbClient checkout() throws TsdbException {
            int start = slotStart();
            for (int i = 0; i < cap; i++) {
                int idx = (start + i) % cap;
                if (slots.get(idx) != null) {
                    TsdbClient c = slots.getAndSet(idx, null);
                    if (c != null) {
                        if (c.isOpen())
                            return c;
                        closeQuietly(c);
                    }
                }
            }
            return dialNode(addr);
        }

        void checkin(TsdbClient c) {
            if (closed.get() || !c.isOpen()) {
                closeQuietly(c);
                return;
            }
            int start = slotStart();
            for (int i = 0; i < cap; i++) {
                int idx = (start + i) % cap;
                if (slots.get(idx) == null && slots.compareAndSet(idx, null, c)) {
                    if (closed.get()) {
                        TsdbClient taken = slots.getAndSet(idx, null);
                        if (taken != null)
                            closeQuietly(taken);
                    }
                    return;
                }
            }
            closeQuietly(c);
        }

        void closeAll() {
            for (int i = 0; i < cap; i++) {
                TsdbClient c = slots.getAndSet(i, null);
                if (c != null)
                    closeQuietly(c);
            }
        }
    }

    /**
     * Merges a freshly polled {@code next} table with {@code prev}. {@link Topology#generation()} from {@code tsdbd}
     * is an FNV-1a hash (not a monotonic counter), so it is used only for equality; per-volume freshness is decided by
     * unsigned {@code epoch}, preserving any cached leader whose epoch is strictly higher (or equal on a
     * same-generation {@code MOVED}).
     */
    private RouteTable mergePolled(RouteTable prev, RouteTable next, boolean sameGen) {
        if (prev.volumeLeaders.isEmpty())
            return next;
        Map<Integer, String> leaders = new HashMap<>(next.volumeLeaders);
        Map<Integer, Long> epochs = new HashMap<>(next.volumeEpochs);
        Map<String, String> paths = new HashMap<>(next.pathLeaders);
        Set<Integer> movedVols = new HashSet<>();
        List<String> alive = new ArrayList<>(next.aliveNodes);
        for (Map.Entry<Integer, String> e : prev.volumeLeaders.entrySet()) {
            int vol = e.getKey();
            String cachedAddr = e.getValue();
            long curEp = prev.volumeEpochs.getOrDefault(vol, 0L);
            long newEp = epochs.getOrDefault(vol, 0L);
            int cmp = Long.compareUnsigned(curEp, newEp);
            boolean keepCached = cmp > 0 || (sameGen && prev.movedVols.contains(vol) && cmp == 0);
            if (keepCached) {
                leaders.put(vol, cachedAddr);
                epochs.put(vol, curEp);
                if (prev.movedVols.contains(vol))
                    movedVols.add(vol);
                if (!alive.contains(cachedAddr))
                    alive.add(cachedAddr);
                for (Topology.Vol v : next.topology.volumes()) {
                    if (v.vol() == vol && !v.path().isEmpty())
                        paths.put(v.path(), cachedAddr);
                }
            }
        }
        return new RouteTable(next.topology, Map.copyOf(leaders), Map.copyOf(epochs), Set.copyOf(movedVols),
                Map.copyOf(paths), List.copyOf(alive), null);
    }

    private Set<String> activeAddresses(RouteTable rt) {
        Set<String> keep = new HashSet<>(rt.aliveNodes);
        keep.addAll(rt.volumeLeaders.values());
        keep.addAll(seeds);
        return keep;
    }

    private List<NodePool> detachDepartedPoolsLocked(Set<String> keep) {
        List<NodePool> evicted = null;
        for (String addr : new ArrayList<>(pools.keySet())) {
            if (!keep.contains(addr)) {
                NodePool removed = pools.remove(addr);
                if (removed != null) {
                    if (evicted == null)
                        evicted = new ArrayList<>();
                    evicted.add(removed);
                }
            }
        }
        return evicted;
    }

    private record RouteTable(
            Topology topology,
            Map<Integer, String> volumeLeaders,
            Map<Integer, Long> volumeEpochs,
            Set<Integer> movedVols,
            Map<String, String> pathLeaders,
            List<String> aliveNodes,
            NodePool[] volumePools) {

        static RouteTable from(Topology topo, String sourceAddr, List<String> seeds) {
            Map<Integer, String> leaders = new HashMap<>();
            Map<Integer, Long> epochs = new HashMap<>();
            Map<String, String> paths = new HashMap<>();
            for (Topology.Vol v : topo.volumes()) {
                if (v.role() == ROLE_OWNER) {
                    String a = v.addr().isEmpty() ? sourceAddr : ErrorInfo.parseNode(v.addr());
                    if (a == null)
                        a = v.addr();
                    leaders.put(v.vol(), a);
                    epochs.put(v.vol(), v.epoch());
                    if (!v.path().isEmpty())
                        paths.put(v.path(), a);
                }
            }
            List<String> alive = new ArrayList<>();
            for (Topology.Node n : topo.nodes()) {
                if (n.alive()) {
                    String a = n.addr().isEmpty() ? sourceAddr : ErrorInfo.parseNode(n.addr());
                    if (a == null)
                        a = n.addr();
                    if (!alive.contains(a))
                        alive.add(a);
                }
            }
            if (alive.isEmpty()) {
                alive.add(sourceAddr);
                for (String s : seeds) {
                    if (!alive.contains(s))
                        alive.add(s);
                }
            }
            return new RouteTable(topo, Map.copyOf(leaders), Map.copyOf(epochs), Set.of(), Map.copyOf(paths),
                    List.copyOf(alive), null);
        }
    }
}
