// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.ConnectOptions;
import ai.intellistream.tsdb.LossyConfig;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueType;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The part of a tsdbd connection the sink uses. An interface so that tests can put a fake behind a shard; the real
 * one ({@link #client}) is a {@link TsdbClient}. Used by one thread at a time.
 */
interface TsdbConnection extends AutoCloseable {
    /** Opens connections; called again after a failure closed the previous one. */
    interface Factory {
        TsdbConnection connect() throws TsdbException;
    }

    /** The id and type of a series, or {@code null} if it does not exist. */
    SeriesCache.Entry lookup(String name) throws TsdbException;

    /**
     * Creates a series (or returns the existing one if it has this type).
     *
     * @param volume the path of the volume to create it in, or {@code null} for the database directory; tsdbd
     *     answers {@code NOTFOUND} for a path the operator has not added
     */
    SeriesCache.Entry create(String name, ValueType type, String volume) throws TsdbException;

    /**
     * Creates a float series with a declared client-side filter (or returns the existing one with that filter
     * declared if it already exists with matching type).
     */
    default SeriesCache.Entry createFiltered(String name, ValueType type, String volume, LossyConfig filter)
            throws TsdbException {
        SeriesCache.Entry e = create(name, type, volume);
        if (filter != null)
            declareFilter(e.id, filter);
        return e;
    }

    /**
     * Declares a client-side filter on an existing float series if it does not already carry the exact same filter.
     */
    default void declareFilter(long series, LossyConfig filter) throws TsdbException {
    }

    /** The code of a state name of a state series, created if new. */
    int state(long series, String name) throws TsdbException;

    /** Sends an insert of rows of one type without waiting. */
    void insertAsync(long[] series, long[] ts, Column values, int n) throws TsdbException;

    /** Waits for every insert sent; throws the first error among them. Returns once they are durable. */
    void await() throws TsdbException;

    /** Deletes {@code [start, end)} of {@code series} (mirror mode). */
    default void deleteRange(long series, long start, long end) throws TsdbException {
        throw new TsdbException(Status.ERR_INVALID, "deleteRange unsupported by connection", null);
    }

    /** Atomically replaces {@code [start, end)} of {@code series} with {@code (timestamps, values)} (mirror mode). */
    default void replaceRange(long series, long start, long end, long[] timestamps, Column values)
            throws TsdbException {
        throw new TsdbException(Status.ERR_INVALID, "replaceRange unsupported by connection", null);
    }

    /** Sets retention limit (ms) on one series (mirror mode). */
    default void setRetention(long series, long limitMs) throws TsdbException {
        throw new TsdbException(Status.ERR_INVALID, "setRetention unsupported by connection", null);
    }

    /** Sets volume-default retention limit (ms) (mirror mode). */
    default void setRetentionAll(long limitMs) throws TsdbException {
        throw new TsdbException(Status.ERR_INVALID, "setRetentionAll unsupported by connection", null);
    }

    boolean isOpen();

    @Override
    void close();

    /**
     * Closes a connection whose server answers but will not write (read only, stopping), and makes the next
     * {@link Factory#connect} start at the endpoint after this one, so that a sink whose first endpoint is a follower
     * after a failover moves on to the new writer instead of asking the follower forever.
     */
    default void closeAndRotate() {
        close();
    }

    /**
     * Connections to the endpoints of {@code c}: the first that accepts one, in order, starting at the endpoint
     * after the last one that refused writes ({@link #closeAndRotate}). The start is shared by the shards.
     */
    static Factory client(TsdbSinkConfig c) {
        List<Map.Entry<String, Integer>> endpoints = c.endpoints();
        ConnectOptions options = c.connectOptions(); /* a password file is read again at every connect */
        AtomicInteger first = new AtomicInteger();
        return () -> {
            TsdbException last = null;
            int n = endpoints.size(), from = first.get();
            for (int i = 0; i < n; i++) {
                int k = (from + i) % n;
                Map.Entry<String, Integer> e = endpoints.get(k);
                try {
                    TsdbClient cl = TsdbClient.connect(e.getKey(), e.getValue(), options);
                    cl.setCompression(c.compressionLevel);
                    return new ClientConnection(cl, () -> first.compareAndSet(k, (k + 1) % n));
                } catch (TsdbException x) {
                    /* a refused login says more than a later endpoint that is down: report that one */
                    if (last == null || last.status() != Status.ERR_AUTH)
                        last = x;
                }
            }
            throw last != null ? last : new TsdbException(Status.ERR_IO, "no endpoints", null);
        };
    }

    /** A {@link TsdbClient}. */
    final class ClientConnection implements TsdbConnection {
        private final TsdbClient c;
        private final Runnable rotate;

        ClientConnection(TsdbClient c, Runnable rotate) {
            this.c = c;
            this.rotate = rotate;
        }

        @Override
        public void closeAndRotate() {
            close();
            rotate.run();
        }

        @Override
        public SeriesCache.Entry lookup(String name) throws TsdbException {
            long id;
            try {
                id = c.series(name, false);
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_NOTFOUND)
                    return null;
                throw e;
            }
            return new SeriesCache.Entry(id, c.seriesType(id));
        }

        @Override
        public SeriesCache.Entry create(String name, ValueType type, String volume) throws TsdbException {
            boolean uniqueTs = type != ValueType.COUNTER;
            try {
                return new SeriesCache.Entry(c.seriesCreate(name, type, volume, uniqueTs), type);
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_INVALID) {
                    /* Existing series may have been pre-created with different flags; accept if type matches. */
                    SeriesCache.Entry existing = lookup(name);
                    if (existing != null && existing.type == type)
                        return existing;
                }
                throw e;
            }
        }

        @Override
        public SeriesCache.Entry createFiltered(String name, ValueType type, String volume, LossyConfig filter)
                throws TsdbException {
            boolean uniqueTs = type != ValueType.COUNTER;
            int flags = uniqueTs ? TsdbClient.SERIES_UNIQUE_TS : 0;
            try {
                return new SeriesCache.Entry(c.createSeriesFiltered(name, type, volume, flags, filter), type);
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_INVALID) {
                    SeriesCache.Entry existing = lookup(name);
                    if (existing != null && existing.type == type) {
                        declareFilter(existing.id, filter);
                        return existing;
                    }
                }
                throw e;
            }
        }

        @Override
        public void declareFilter(long series, LossyConfig filter) throws TsdbException {
            LossyConfig cur = c.seriesLossy(series);
            if (cur.mode() != filter.mode() || cur.band() != filter.band() || cur.maxGapMs() != filter.maxGapMs())
                c.declareFilter(series, filter);
        }

        @Override
        public int state(long series, String name) throws TsdbException {
            return c.state(series, name);
        }

        @Override
        public void insertAsync(long[] series, long[] ts, Column values, int n) throws TsdbException {
            c.insertValuesAsync(series, ts, values, 0, n);
        }

        @Override
        public void await() throws TsdbException {
            c.await();
        }

        @Override
        public void deleteRange(long series, long start, long end) throws TsdbException {
            c.deleteRange(series, start, end);
        }

        @Override
        public void replaceRange(long series, long start, long end, long[] timestamps, Column values)
                throws TsdbException {
            c.replaceRange(series, start, end, timestamps, values);
        }

        @Override
        public void setRetention(long series, long limitMs) throws TsdbException {
            c.setRetention(series, limitMs);
        }

        @Override
        public void setRetentionAll(long limitMs) throws TsdbException {
            c.setRetentionAll(limitMs);
        }

        @Override
        public boolean isOpen() {
            return c.isOpen();
        }

        @Override
        public void close() {
            try {
                c.close();
            } catch (TsdbException e) {
                /* already broken: nothing to flush, the sink acknowledges nothing it has not seen acknowledged */
            }
        }
    }
}
