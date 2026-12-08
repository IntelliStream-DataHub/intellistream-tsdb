// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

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

    private final List<String> seeds;
    private final ClusterOptions opts;
    private final ConnectOptions poolConnectOpts;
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
        /* Inside per-node pools, TsdbClusterClient handles MOVED routing and reconnect backoff directly. */
        this.poolConnectOpts = opts.connectOptions()
                .reconnect(opts.connectOptions().reconnectOptions().setEnabled(false));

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
        this.routes = RouteTable.from(topo, firstAddr, seeds);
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
        return exec(() -> addrForPath(path), false, c -> c.seriesCreate(name, type, path));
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
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.insert(seriesId, timestamps, values);
            return null;
        });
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
        int vol = volumeOf(seriesId);
        exec(() -> addrForVolume(vol), false, c -> {
            c.insertSeriesValues(seriesId, timestamps, values);
            return null;
        });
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
                case INT64 -> subCol.longs[j] = values.longs[idx];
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
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryPoints(seriesId, start, end, order, limit));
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
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryValues(seriesId, start, end, order, limit));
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
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryAgg(seriesId, start, end, intervalMs));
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
        int vol = volumeOf(seriesId);
        return exec(() -> addrForVolume(vol), true, c -> c.queryGroup(seriesId, start, end, group, order, limit));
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

    private <T> T exec(AddrPicker picker, boolean idempotent, ClientCall<T> call) throws TsdbException {
        ensureOpen();
        long retryNanos = opts.retry().toNanos();
        long deadline = 0;
        boolean deadlineSet = false;
        int movedTries = 0;
        int ioAttempt = 0;
        ReconnectOptions ro = opts.connectOptions().reconnectOptions();
        int maxIoAttempts = ro.maxAttempts();

        String target = picker.pick();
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
                sleepQuietly(ro.delayMillis(ioAttempt));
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
                    sleepQuietly(ro.delayMillis(ioAttempt));
                    ioAttempt++;
                    tryRefreshQuietly();
                    target = picker.pick();
                } else {
                    if (client.isOpen())
                        pool.checkin(client);
                    else
                        closeQuietly(client);
                    throw e;
                }
            } catch (Throwable t) {
                if (client.isOpen())
                    pool.checkin(client);
                else
                    closeQuietly(client);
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
                routes = new RouteTable(cur.topology, Map.copyOf(leaders), Map.copyOf(epochs), Set.copyOf(movedVols),
                        Map.copyOf(paths), List.copyOf(alive));
            }
        }
    }

    private NodePool poolFor(String addr) {
        return pools.computeIfAbsent(addr, a -> new NodePool(a, opts.connectionsPerNode()));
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
                Set<String> keep = null;
                synchronized (routeLock) {
                    RouteTable prev = routes;
                    boolean sameGen = next.topology.generation() == prev.topology.generation();
                    if (!sameGen || !prev.movedVols.isEmpty()) {
                        RouteTable merged = mergePolled(prev, next, sameGen);
                        routes = merged;
                        keep = activeAddresses(merged);
                    }
                }
                if (keep != null)
                    pruneDepartedPools(keep);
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
        private final String addr;
        private final ArrayBlockingQueue<TsdbClient> idle;

        NodePool(String addr, int maxIdle) {
            this.addr = addr;
            this.idle = new ArrayBlockingQueue<>(maxIdle);
        }

        TsdbClient checkout() throws TsdbException {
            TsdbClient c;
            while ((c = idle.poll()) != null) {
                if (c.isOpen())
                    return c;
                closeQuietly(c);
            }
            return dialNode(addr);
        }

        void checkin(TsdbClient c) {
            if (closed.get() || !c.isOpen() || !idle.offer(c))
                closeQuietly(c);
        }

        void closeAll() {
            TsdbClient c;
            while ((c = idle.poll()) != null)
                closeQuietly(c);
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
                Map.copyOf(paths), List.copyOf(alive));
    }

    private Set<String> activeAddresses(RouteTable rt) {
        Set<String> keep = new HashSet<>(rt.aliveNodes);
        keep.addAll(rt.volumeLeaders.values());
        keep.addAll(seeds);
        return keep;
    }

    private void pruneDepartedPools(Set<String> keep) {
        for (String addr : new ArrayList<>(pools.keySet())) {
            if (!keep.contains(addr)) {
                NodePool removed = pools.remove(addr);
                if (removed != null)
                    removed.closeAll();
            }
        }
    }

    private record RouteTable(
            Topology topology,
            Map<Integer, String> volumeLeaders,
            Map<Integer, Long> volumeEpochs,
            Set<Integer> movedVols,
            Map<String, String> pathLeaders,
            List<String> aliveNodes) {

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
                    List.copyOf(alive));
        }
    }
}
