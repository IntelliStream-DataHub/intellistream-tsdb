// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;

/**
 * Opt-in store-and-forward offline write queue (disk spool) for the Java client.
 *
 * <p>Writes append without blocking on the network to a bounded in-memory ring and spill in FIFO order to
 * CRC32C-framed, ZSTD-compressed segment files in {@link SpoolOptions#spoolDir()}. A background drainer
 * thread connects to {@code nodes}, resolves series names on every fresh connection (never relying on stale
 * session state), and drains queued writes in order.
 *
 * <p><b>Semantics.</b> Series created automatically by the drainer use default flags ({@code 0}, allowing duplicate
 * same-ms timestamps); create series with {@link TsdbClient#SERIES_UNIQUE_TS} ahead of time if unique timestamps
 * are required. Because each drainer reconnect opens a fresh session and allocates a new write sequence number,
 * delivery across an ambiguous disconnect is at-least-once (safe for last-write-wins overwrites; avoid spooling
 * additive {@link ValueType#COUNTER} deltas if exact-once counting across disconnects is required).
 *
 * <p>The on-disk format (uncompressed, {@code FLAG_PACKED} single-series, and {@code FLAG_BATCH} multi-series
 * spill frames with delta-of-delta timestamps, XOR/delta byte-plane values, and ZSTD) is identical across the
 * C, Rust, Python, and Java clients. Thread-safe: multiple threads may call {@code write}, {@link #flush}, and
 * {@link #stats} concurrently.
 */
public final class TsdbSpool implements AutoCloseable {
    private static final byte[] SEG_MAGIC = "TSDBSPL1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] CUR_MAGIC = "TSDBCUR1".getBytes(StandardCharsets.US_ASCII);
    private static final int SEG_HDR_LEN = 16;
    private static final int FRAME_HDR_LEN = 8;
    private static final int PAYLOAD_HDR_LEN = 20;
    private static final int BATCH_SER_HDR_LEN = 20;
    private static final int CUR_LEN = 24;
    private static final int FLAG_VALID = 0x01;
    private static final int FLAG_PACKED = 0x02;
    private static final int FLAG_BATCH = 0x04;
    private static final int FLAGS_MASK = 0x07;
    private static final int MAX_RECORD_PAYLOAD = 64 << 20;
    private static final int MAX_RAW_PAYLOAD = 128 << 20;
    private static final int MAX_BATCH_RAW_BYTES = 16 << 20;
    private static final long MIN_SEG_BYTES = 4096L;
    private static final long AUTO_SEG_MIN = 64L << 10;
    private static final long AUTO_SEG_MAX = 16L << 20;
    private static final int COALESCE_RECORDS = 64;
    private static final int COALESCE_ROWS = 65_536;
    private static final int COALESCE_BYTES = 4 << 20;
    private static final long CURSOR_EVERY = 64L;

    private final String nodes;
    private final Path spoolDir;
    private final long maxBytes;
    private final long memLimit;
    private final long segmentBytes;
    private final SpoolPolicy fullPolicy;
    private final boolean fsyncWrites;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final Duration retryBudget;
    private final int compression;
    private final ConnectOptions connectOpts;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition drainCv = lock.newCondition();
    private final Condition spaceCv = lock.newCondition();
    private final Condition flushCv = lock.newCondition();

    private FileChannel lockChannel;
    private FileLock dirLock;

    private boolean closed;
    /** An fsync (or a segment write) failed: fail-stop until reopened, see {@link #failLocked}. */
    private boolean failed;
    private boolean flushNudge;

    private final Deque<MemRec> ring = new ArrayDeque<>();
    private long memBytes;

    private final Deque<DiskSeg> segs = new ArrayDeque<>();
    private FileChannel readChannel;
    private FileChannel writeChannel;
    private long diskBytes;
    private long nextSegId = 1;

    private long nextSeq = 1;
    private long inFlightSeq;
    private long ackedSeq;
    private long persistedAckedSeq;
    private long acksSinceCursor;
    private boolean cursorDirty;

    private long queuedRecords;
    private long drainedRecords;
    private long drainedBytes;
    private long droppedRecords;
    private long droppedBytes;
    private long rejectedRecords;
    private long corruptFrames;
    private long reconnects;
    private boolean connected;
    private int lastErrorCode;
    private String lastError;

    private final Thread drainerThread;

    private static final class FilterState {
        final SeriesFilter filter;
        String lastPath = "";
        ValueType lastType = ValueType.FLOAT64;
        long version;

        FilterState(SeriesFilter filter) {
            this.filter = filter;
        }
    }

    private record CachedSeries(long id, LossyConfig declared) {
    }

    private record FilterConfigEntry(LossyConfig config, long retainUntilSeq) {
    }

    private final Map<String, FilterState> filters = new HashMap<>();
    private final ConcurrentHashMap<String, FilterConfigEntry> filterConfigs = new ConcurrentHashMap<>();
    private volatile boolean hasFilters;

    private static boolean sameFilter(LossyConfig a, LossyConfig b) {
        return a != null && b != null && a.mode() == b.mode() && a.band() == b.band()
                && a.maxGapMs() == b.maxGapMs();
    }

    private static final class MemRec {
        final long seq;
        final byte[] frame;

        MemRec(long seq, byte[] frame) {
            this.seq = seq;
            this.frame = frame;
        }
    }

    private static final class DiskSeg {
        final long id;
        long readOff;
        long writeOff;
        long records;

        DiskSeg(long id, long readOff, long writeOff, long records) {
            this.id = id;
            this.readOff = readOff;
            this.writeOff = writeOff;
            this.records = records;
        }
    }

    private static final class ParsedHeader {
        final long seq;
        final ValueType type;
        final int flags;
        final String name;
        final String path;
        final int rowCount; // for FLAG_BATCH: origRecords
        final int bodyOff;
        final byte[] payload;

        ParsedHeader(long seq, ValueType type, int flags, String name, String path, int rowCount, int bodyOff,
                byte[] payload) {
            this.seq = seq;
            this.type = type;
            this.flags = flags;
            this.name = name;
            this.path = path;
            this.rowCount = rowCount;
            this.bodyOff = bodyOff;
            this.payload = payload;
        }

        long origRecords() {
            return (flags & FLAG_BATCH) != 0 ? (rowCount & 0xffffffffL) : 1L;
        }

        boolean sameSeries(ParsedHeader other) {
            return type == other.type && name.equals(other.name) && path.equals(other.path);
        }
    }

    private static final class UnpackedRows {
        final long[] ts;
        final byte[] valsLe;
        final byte[] valid; // null if no bitmap

        UnpackedRows(long[] ts, byte[] valsLe, byte[] valid) {
            this.ts = ts;
            this.valsLe = valsLe;
            this.valid = valid;
        }
    }

    private record SeriesKey(String name, ValueType type, String path) {
    }

    private TsdbSpool(String nodes, SpoolOptions opts) throws TsdbException {
        this.nodes = nodes;
        this.spoolDir = opts.spoolDir();
        this.maxBytes = opts.maxBytes();
        long m = opts.memBytes() != null ? opts.memBytes() : SpoolOptions.DEFAULT_MEM_BYTES;
        this.memLimit = Math.min(m, maxBytes);
        if (opts.segmentBytes() != null) {
            this.segmentBytes = Math.max(opts.segmentBytes(), MIN_SEG_BYTES);
        } else {
            long autoSeg = Math.max(AUTO_SEG_MIN, Math.min(AUTO_SEG_MAX, maxBytes / 4));
            this.segmentBytes = Math.max(MIN_SEG_BYTES, Math.min(autoSeg, maxBytes));
        }
        this.fullPolicy = opts.fullPolicy();
        this.fsyncWrites = opts.fsync();
        this.initialBackoffMs = Math.max(1L, opts.initialBackoff().toMillis());
        this.maxBackoffMs = Math.max(initialBackoffMs, opts.maxBackoff().toMillis());
        this.retryBudget = opts.retryBudget();
        this.compression = opts.compression();
        this.connectOpts = opts.connectOptions();

        try {
            createDirectoriesSynced(spoolDir);
            Path lockPath = spoolDir.resolve("spool.lock");
            this.lockChannel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            try {
                this.dirLock = lockChannel.tryLock();
            } catch (OverlappingFileLockException e) {
                closeLockQuietly();
                throw new TsdbException(Status.ERR_LOCKED, "spool_dir is already locked: " + spoolDir, e);
            }
            if (this.dirLock == null) {
                closeLockQuietly();
                throw new TsdbException(Status.ERR_LOCKED, "spool_dir is already locked: " + spoolDir, null);
            }
            recoverDirectory();
        } catch (TsdbException e) {
            closeChannelsQuietly();
            closeLockQuietly();
            throw e;
        } catch (IOException e) {
            closeChannelsQuietly();
            closeLockQuietly();
            throw new TsdbException(Status.ERR_IO, "failed to open spool directory: " + spoolDir, e);
        }

        for (Map.Entry<String, LossyConfig> fe : opts.filters().entrySet()) {
            this.filters.put(fe.getKey(), new FilterState(SeriesFilter.of(fe.getValue())));
            this.filterConfigs.put(fe.getKey(), new FilterConfigEntry(fe.getValue(), Long.MAX_VALUE));
        }
        this.hasFilters = !this.filters.isEmpty();

        this.drainerThread = new Thread(this::drainerLoop, "tsdb-spool-drainer");
        this.drainerThread.setDaemon(true);
        this.drainerThread.start();
    }

    /**
     * Opens (or recovers) a spool in {@code options.spoolDir()} targeting {@code nodes} ({@code "host:port"} or
     * comma-separated list).
     *
     * <p>Does not require any node to be reachable at open time. Acquires an exclusive file lock on
     * {@code spool.lock} inside the directory; throws {@link TsdbException} with {@link Status#ERR_LOCKED} if
     * already open.
     *
     * @param nodes one or more {@code host:port} endpoints separated by commas
     * @param options spool configuration
     * @return an open spool with its background drainer running
     * @throws TsdbException if the directory cannot be created, locked, or recovered
     */
    public static TsdbSpool open(String nodes, SpoolOptions options) throws TsdbException {
        Objects.requireNonNull(nodes, "nodes");
        Objects.requireNonNull(options, "options");
        if (nodes.isBlank())
            throw new IllegalArgumentException("nodes must not be blank");
        return new TsdbSpool(nodes, options);
    }

    /**
     * Enqueues float32 samples for {@code series} in the default volume without blocking on the network.
     *
     * @param series series name (non-empty UTF-8 without NUL, up to 65535 bytes)
     * @param timestamps timestamps in ms since epoch ({@link Long#MAX_VALUE} is reserved)
     * @param values float32 values, same length as {@code timestamps}
     * @throws TsdbException if the spool is closed, a disk error occurs, or the record exceeds {@code maxBytes}
     */
    public void write(String series, long[] timestamps, float[] values) throws TsdbException {
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");
        write(series, null, timestamps, Column.ofFloats(values));
    }

    /**
     * Enqueues typed samples (any {@link ValueType}, with optional nulls) for {@code series} in the default volume.
     *
     * @param series series name
     * @param timestamps timestamps in ms since epoch
     * @param values typed column, same size as {@code timestamps}
     * @throws TsdbException if the spool is closed, a disk error occurs, or the record exceeds {@code maxBytes}
     */
    public void write(String series, long[] timestamps, Column values) throws TsdbException {
        write(series, null, timestamps, values);
    }

    /**
     * Registers (or clears when {@code filterCfg} is {@code null}) a client-side deadband or swinging-door filter for
     * {@code series}. Filtered float32/float64 writes are reduced before entering the spool, pending swinging-door
     * points are flushed on {@link #flush()} and {@link #close()}, and the drainer declares the filter metadata on
     * the server when creating or resolving the series (including when a series was already cached before this call,
     * and retaining the declaration until already-queued filtered frames drain after clearing).
     *
     * <p><b>Durability note.</b> With a {@link LossyMode#SWINGDOOR} filter active, the latest pending point stays in
     * memory until the next corner, {@code maxGapMs}, {@link #flush()}, or {@link #close()}, even when
     * {@link SpoolOptions#fsync(boolean) fsync(true)} and {@link SpoolOptions#memBytes(long) memBytes(0)} are set.
     * Registrations are in memory per spool instance; pass filters via {@link SpoolOptions#filter(String, LossyConfig)}
     * when reopening a spool with queued filtered frames so the drainer declares them before draining. When changing
     * between two different filter configs on the same series, call {@link #flush()} first so earlier queued frames
     * drain under their original filter declaration.
     *
     * @param series series name (non-empty UTF-8 without NUL, up to 65535 bytes)
     * @param filterCfg declared filter config ({@link LossyMode#DEADBAND} or {@link LossyMode#SWINGDOOR}), or
     *     {@code null} to clear
     * @throws TsdbException if the spool is closed or flushing a replaced filter fails
     */
    public void setFilter(String series, LossyConfig filterCfg) throws TsdbException {
        Objects.requireNonNull(series, "series");
        byte[] nameBytes = series.getBytes(StandardCharsets.UTF_8);
        if (nameBytes.length == 0 || nameBytes.length > 65_535 || containsZero(nameBytes))
            throw new IllegalArgumentException("invalid series name");
        SeriesFilter next = filterCfg != null ? SeriesFilter.of(filterCfg) : null;
        lock.lock();
        try {
            if (closed)
                throw new TsdbException(Status.ERR_STOPPED, "spool is closed", null);
            FilterState prev = filters.get(series);
            if (prev != null && prev.filter.hasPending() && !failed)
                flushFilterLocked(series, prev);
            if (next != null) {
                filters.put(series, new FilterState(next));
                filterConfigs.put(series, new FilterConfigEntry(filterCfg, Long.MAX_VALUE));
            } else {
                filters.remove(series);
                FilterConfigEntry old = filterConfigs.get(series);
                if (old != null) {
                    long lastQueued = nextSeq > 1 ? nextSeq - 1 : 0;
                    if (queuedRecords > 0 && ackedSeq < lastQueued)
                        filterConfigs.put(series, new FilterConfigEntry(old.config(), lastQueued));
                    else
                        filterConfigs.remove(series);
                }
            }
            hasFilters = !filters.isEmpty();
        } catch (IOException e) {
            throw new TsdbException(Status.ERR_IO, "spool disk write failed", e);
        } finally {
            lock.unlock();
        }
    }

    private void flushFilterLocked(String series, FilterState fs) throws IOException {
        if (!fs.filter.hasPending())
            return;
        long[] tsOut = new long[1];
        double[] valOut = new double[1];
        boolean[] kept = new boolean[1];
        fs.filter.flush((t, v, isNull) -> {
            tsOut[0] = t;
            valOut[0] = v;
            kept[0] = true;
        });
        fs.version++;
        if (!kept[0])
            return;
        Column col = fs.lastType == ValueType.FLOAT32
                ? Column.ofFloats((float) valOut[0])
                : Column.ofDoubles(valOut[0]);
        byte[] nameBytes = series.getBytes(StandardCharsets.UTF_8);
        byte[] pathBytes = fs.lastPath.getBytes(StandardCharsets.UTF_8);
        byte[] frame = encodeFrameUnseq(nameBytes, pathBytes, tsOut, col, compression);
        enqueueFrameImmediateLocked(frame);
    }

    private void flushAllFiltersLocked() throws IOException {
        if (filters.isEmpty())
            return;
        for (Map.Entry<String, FilterState> e : filters.entrySet()) {
            flushFilterLocked(e.getKey(), e.getValue());
        }
    }

    private void enqueueFrameImmediateLocked(byte[] frame) throws IOException {
        long flen = frame.length;
        if (flen > maxBytes) {
            droppedRecords++;
            droppedBytes += flen;
            return;
        }
        long cur = memBytes + diskBytes;
        if (cur + flen > maxBytes && fullPolicy != SpoolPolicy.BLOCK)
            evictOldestLocked(cur + flen - maxBytes);
        long seq = nextSeq++;
        stampFrameSeq(frame, seq);
        boolean wasEmpty = (queuedRecords == 0);
        if (memLimit > 0 && memBytes + flen <= memLimit) {
            ring.addLast(new MemRec(seq, frame));
            memBytes += flen;
        } else {
            if (!ring.isEmpty())
                spillRingToDiskLocked(false);
            appendFrameToDiskLocked(frame, 1L);
        }
        queuedRecords++;
        if (wasEmpty)
            drainCv.signal();
    }

    /**
     * Enqueues typed samples for {@code series} in volume {@code path} ({@code null} for the default volume).
     *
     * @param series series name
     * @param path optional volume directory path on the server, or {@code null} for the default volume
     * @param timestamps timestamps in ms since epoch
     * @param values typed column, same size as {@code timestamps}
     * @throws TsdbException if the spool is closed, a disk error occurs, or the record exceeds {@code maxBytes}
     */
    public void write(String series, String path, long[] timestamps, Column values) throws TsdbException {
        Objects.requireNonNull(series, "series");
        Objects.requireNonNull(timestamps, "timestamps");
        Objects.requireNonNull(values, "values");

        byte[] nameBytes = series.getBytes(StandardCharsets.UTF_8);
        if (nameBytes.length == 0 || nameBytes.length > 65_535 || containsZero(nameBytes))
            throw new IllegalArgumentException("invalid series name");
        byte[] pathBytes = path != null ? path.getBytes(StandardCharsets.UTF_8) : new byte[0];
        if (pathBytes.length > 65_535 || containsZero(pathBytes))
            throw new IllegalArgumentException("invalid volume path");
        if (timestamps.length != values.size()) {
            throw new IllegalArgumentException(
                    "timestamps length " + timestamps.length + " != values size " + values.size());
        }
        int n = timestamps.length;
        if (n == 0)
            return;
        for (int i = 0; i < n; i++) {
            if (timestamps[i] == Long.MAX_VALUE)
                throw new IllegalArgumentException("timestamp Long.MAX_VALUE is reserved");
        }

        boolean needFilter = hasFilters
                && (values.type() == ValueType.FLOAT32 || values.type() == ValueType.FLOAT64);
        byte[] frame = needFilter ? null : encodeFrameUnseq(nameBytes, pathBytes, timestamps, values, compression);
        long flen = frame != null ? frame.length : 0L;
        if (frame != null && flen > maxBytes) {
            throw new TsdbException(Status.ERR_INVALID,
                    "encoded record (" + flen + " bytes) exceeds maxBytes (" + maxBytes + ")", null);
        }

        lock.lock();
        try {
            if (closed)
                throw new TsdbException(Status.ERR_STOPPED, "spool is closed", null);
            if (failed)
                throw failedException();

            FilterState committedFs = null;
            SeriesFilter.State committedState = null;
            long draftVer = -1L;

            while (true) {
                if (frame == null) {
                    FilterState fs = filters.get(series);
                    if (fs != null) {
                        SeriesFilter draft = fs.filter.copy();
                        SeriesFilter.FilteredColumn kept = draft.filterColumn(timestamps, values, false);
                        draftVer = fs.version;
                        committedFs = fs;
                        committedState = draft.snapshot();
                        if (kept.size() == 0) {
                            fs.filter.restore(committedState);
                            fs.lastPath = path != null ? path : "";
                            fs.lastType = values.type();
                            fs.version++;
                            return;
                        }
                        frame = encodeFrameUnseq(nameBytes, pathBytes, kept.timestamps(), kept.values(), compression);
                    } else {
                        committedFs = null;
                        committedState = null;
                        frame = encodeFrameUnseq(nameBytes, pathBytes, timestamps, values, compression);
                    }
                    flen = frame.length;
                    if (flen > maxBytes) {
                        throw new TsdbException(Status.ERR_INVALID,
                                "encoded record (" + flen + " bytes) exceeds maxBytes (" + maxBytes + ")", null);
                    }
                }

                if (!ring.isEmpty() && (memBytes + flen > memLimit || memBytes + diskBytes + flen > maxBytes)) {
                    spillRingToDiskLocked(false);
                }

                if (fullPolicy == SpoolPolicy.BLOCK && memBytes + diskBytes + flen > maxBytes) {
                    while (!closed && !failed && memBytes + diskBytes + flen > maxBytes) {
                        try {
                            spaceCv.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new TsdbException(Status.ERR_STOPPED, "interrupted waiting for spool space", e);
                        }
                    }
                    if (closed)
                        throw new TsdbException(Status.ERR_STOPPED, "spool is closed", null);
                    if (failed)
                        throw failedException();
                    // If another thread mutated this series' filter while we waited, re-filter against the latest state.
                    if (committedFs != null && (filters.get(series) != committedFs || committedFs.version != draftVer)) {
                        frame = null;
                        continue;
                    }
                } else if (fullPolicy != SpoolPolicy.BLOCK) {
                    long cur = memBytes + diskBytes;
                    if (cur + flen > maxBytes) {
                        evictOldestLocked(cur + flen - maxBytes);
                    }
                }
                break;
            }

            long seq = nextSeq++;
            stampFrameSeq(frame, seq);

            boolean wasEmpty = (queuedRecords == 0);
            if (memLimit > 0 && memBytes + flen <= memLimit) {
                ring.addLast(new MemRec(seq, frame));
                memBytes += flen;
            } else {
                if (!ring.isEmpty())
                    spillRingToDiskLocked(false);
                appendFrameToDiskLocked(frame, 1L);
            }

            if (committedFs != null) {
                committedFs.filter.restore(committedState);
                committedFs.lastPath = path != null ? path : "";
                committedFs.lastType = values.type();
                committedFs.version++;
            }

            queuedRecords++;
            if (wasEmpty)
                drainCv.signal();
        } catch (TsdbException e) {
            throw e;
        } catch (IOException e) {
            throw new TsdbException(Status.ERR_IO, "spool disk write failed", e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits without a time limit until all records enqueued before this call have been acknowledged by the server
     * (or dropped/rejected).
     *
     * @throws TsdbException if the spool is closed or the thread is interrupted
     */
    public void flush() throws TsdbException {
        flush(null);
    }

    /**
     * Waits until all records enqueued before this call have been acknowledged by the server (or dropped/rejected).
     * When it returns, the spool's cursor is durable too: after a power loss those records are not sent again.
     *
     * @param timeout maximum wait duration, or {@code null} to wait indefinitely
     * @throws TsdbException with {@link Status#ERR_IO} if the timeout expires, or {@link Status#ERR_STOPPED} if
     *     closed or interrupted
     */
    public void flush(Duration timeout) throws TsdbException {
        if (timeout != null && timeout.isNegative())
            throw new IllegalArgumentException("negative timeout: " + timeout);
        long deadlineNanos = timeout != null ? System.nanoTime() + timeout.toNanos() : 0L;

        lock.lock();
        try {
            if (!closed && !failed && hasFilters) {
                try {
                    flushAllFiltersLocked();
                } catch (IOException e) {
                    throw new TsdbException(Status.ERR_IO, "spool disk write failed", e);
                }
            }
            long targetSeq = nextSeq > 1 ? nextSeq - 1 : 0;
            if (queuedRecords > 0 && ackedSeq < targetSeq) {
                flushNudge = true;
                drainCv.signal();
            }
            while (!closed && !failed && queuedRecords > 0 && ackedSeq < targetSeq) {
                try {
                    if (timeout == null) {
                        flushCv.await();
                    } else {
                        long rem = deadlineNanos - System.nanoTime();
                        if (rem <= 0)
                            throw new TsdbException(Status.ERR_IO, "spool flush timed out", null);
                        flushCv.awaitNanos(rem);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new TsdbException(Status.ERR_STOPPED, "interrupted during flush", e);
                }
            }
            // What flush returned for stays delivered across a power loss: the cursor is written now, not only at the
            // next segment unlink or CURSOR_EVERY acks (records appended behind the target keep the active segment,
            // so neither comes), or a replay after a cut would send acknowledged records again and an older value
            // could win over a later write of another client (the C client's tsdbc_spool_flush).
            if (!closed && !failed && cursorDirty && ackedSeq > persistedAckedSeq) {
                try {
                    writeCursor(ackedSeq);
                    persistedAckedSeq = ackedSeq;
                    acksSinceCursor = 0;
                    cursorDirty = false;
                } catch (IOException e) {
                    if (!failed)
                        throw new TsdbException(Status.ERR_IO, "spool cursor: " + e.getMessage(), e);
                }
            }
            if (failed) // acknowledged or not, a cursor or segment this spool wrote may not be durable
                throw failedException();
            if (closed && queuedRecords > 0 && ackedSeq < targetSeq)
                throw new TsdbException(Status.ERR_STOPPED, "spool closed before flush completed", null);
            // a close that began meanwhile writes the cursor only after its join: what was acknowledged is not behind
            // a durable cursor yet, so returning would promise too much (the C client's flush)
            if (closed && cursorDirty && persistedAckedSeq < Math.min(ackedSeq, targetSeq))
                throw new TsdbException(Status.ERR_STOPPED, "spool closing: the cursor is not durable yet", null);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns a consistent snapshot of the spool's queue depth, counters, and connection state.
     *
     * @return current spool stats
     */
    public SpoolStats stats() {
        lock.lock();
        try {
            return new SpoolStats(queuedRecords, memBytes + diskBytes, memBytes, diskBytes, segs.size(),
                    drainedRecords, drainedBytes, droppedRecords, droppedBytes, rejectedRecords, corruptFrames,
                    reconnects, connected, lastErrorCode, lastError, failed);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stops accepting new writes, spills any remaining in-memory ring records to disk with {@code fsync}, joins
     * the background drainer thread, writes the cursor checkpoint, and releases {@code spool.lock}.
     *
     * @throws TsdbException with {@link Status#ERR_IO}, after all of that, when a write or an fsync failed before or
     *     during the close, so records may be lost (the C client's close returns it, Rust's as {@code Err};
     *     {@link #stats()} still answers after it, with {@code failed()} true). In the same boot a reopen cannot tell
     *     such lost pages from the page cache. A second close does not throw again.
     */
    @Override
    public void close() throws TsdbException {
        boolean first;
        lock.lock();
        try {
            first = !closed;
            if (!closed) {
                if (!failed && hasFilters) {
                    try {
                        flushAllFiltersLocked();
                    } catch (IOException e) {
                        if (!failed)
                            failLocked("flush filters on close", e);
                    }
                }
                closed = true;
                // the promise of close(): every record still queued is on disk, durable (syncSegmentsLocked); a
                // failed spool writes nothing more, its reopen recovers from what is on disk
                try {
                    if (failed)
                        throw new IOException("the spool failed earlier");
                    if (!ring.isEmpty())
                        spillRingToDiskLocked(true);
                    else
                        syncSegmentsLocked();
                } catch (IOException e) {
                    // a spill or sync that failed here (ENOSPC, EROFS, a segment that could not be made) stops the
                    // spool; close() throws it after the cleanup below, as C's and Rust's close return it
                    if (!failed)
                        failLocked("spill on close", e);
                    if (!ring.isEmpty())
                        System.err.println("tsdb-spool: failed to spill " + ring.size()
                                + " queued record(s) to " + spoolDir + " on close: " + e.getMessage());
                    while (!ring.isEmpty()) {
                        MemRec r = ring.pollFirst();
                        long flen = r.frame.length;
                        memBytes -= flen;
                        queuedRecords--;
                        droppedRecords++;
                        droppedBytes += flen;
                    }
                }
                drainCv.signalAll();
                spaceCv.signalAll();
                flushCv.signalAll();
            }
        } finally {
            lock.unlock();
        }

        boolean interrupted = false;
        while (drainerThread.isAlive()) {
            try {
                drainerThread.join();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted)
            Thread.currentThread().interrupt();

        lock.lock();
        try {
            // a cursor that fails here only costs a replay of acknowledged records at the next open (writeCursor
            // reports it); the segments were synced above and the drainer only reads them
            if (!failed && cursorDirty && ackedSeq > persistedAckedSeq) {
                try {
                    writeCursor(ackedSeq);
                    persistedAckedSeq = ackedSeq;
                    cursorDirty = false;
                } catch (IOException ignored) {
                    // reported by writeCursor (failLocked) when the spool failed
                }
            }
            closeChannelsQuietly();
            closeLockQuietly();
            if (first && failed)
                throw failedException();
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ CRC32C & LE helpers

    static int crc32c(byte[] data, int off, int len) {
        CRC32C c = new CRC32C();
        c.update(data, off, len);
        return (int) c.getValue();
    }

    private static int frameCrc32c(int payloadLen, byte[] payload, int off, int len) {
        CRC32C c = new CRC32C();
        byte[] lenLe = new byte[4];
        putIntLe(lenLe, 0, payloadLen);
        c.update(lenLe, 0, 4);
        c.update(payload, off, len);
        return (int) c.getValue();
    }

    private static boolean containsZero(byte[] b) {
        for (byte x : b) {
            if (x == 0)
                return true;
        }
        return false;
    }

    private static int getU16Le(byte[] b, int o) {
        return (b[o] & 0xff) | ((b[o + 1] & 0xff) << 8);
    }

    private static int getIntLe(byte[] b, int o) {
        return (b[o] & 0xff) | ((b[o + 1] & 0xff) << 8) | ((b[o + 2] & 0xff) << 16) | ((b[o + 3] & 0xff) << 24);
    }

    private static long getLongLe(byte[] b, int o) {
        return (getIntLe(b, o) & 0xffffffffL) | ((long) getIntLe(b, o + 4) << 32);
    }

    private static void putU16Le(byte[] b, int o, int v) {
        b[o] = (byte) (v & 0xff);
        b[o + 1] = (byte) ((v >>> 8) & 0xff);
    }

    private static void putIntLe(byte[] b, int o, int v) {
        b[o] = (byte) (v & 0xff);
        b[o + 1] = (byte) ((v >>> 8) & 0xff);
        b[o + 2] = (byte) ((v >>> 16) & 0xff);
        b[o + 3] = (byte) ((v >>> 24) & 0xff);
    }

    private static void putLongLe(byte[] b, int o, long v) {
        putIntLe(b, o, (int) v);
        putIntLe(b, o + 4, (int) (v >>> 32));
    }

    private static long origRecordsFromHdr28(byte[] hdr28) {
        int flags = hdr28[FRAME_HDR_LEN + 9] & 0xff;
        long rc = getIntLe(hdr28, FRAME_HDR_LEN + 16) & 0xffffffffL;
        return (flags & FLAG_BATCH) != 0 ? rc : 1L;
    }

    // ------------------------------------------------------------------ time-series reshape / unshape

    private static long zigzagEnc(long u) {
        return (u << 1) ^ (u >> 63);
    }

    private static long zigzagDec(long z) {
        return (z >>> 1) ^ -(z & 1L);
    }

    private static int putVarint(byte[] dst, int o, long x) {
        while ((x & ~0x7fL) != 0L) {
            dst[o++] = (byte) ((x & 0x7fL) | 0x80L);
            x >>>= 7;
        }
        dst[o++] = (byte) x;
        return o;
    }

    private static long reshapeMin(int n, ValueType vt, boolean hasValid) {
        return (long) n * (1 + vt.width) + (hasValid ? ((long) n + 7L) / 8L : 0L);
    }

    private static long reshapeBound(int n, ValueType vt, boolean hasValid) {
        return (long) n * (10 + vt.width) + (hasValid ? ((long) n + 7L) / 8L : 0L);
    }

    private static int reshapeFromLe(int n, ValueType vt, long[] ts, byte[] valsLe, byte[] valid, byte[] out) {
        int o = 0;
        long prevTs = 0L;
        long prevDelta = 0L;
        for (int i = 0; i < n; i++) {
            long t = ts[i];
            long d = t - prevTs;
            long dd = d - prevDelta;
            o = putVarint(out, o, zigzagEnc(dd));
            prevTs = t;
            prevDelta = d;
        }

        switch (vt) {
            case FLOAT32, STATE -> {
                int prev = 0;
                for (int i = 0; i < n; i++) {
                    int x = getIntLe(valsLe, i * 4);
                    int d = x ^ prev;
                    prev = x;
                    out[o + i] = (byte) (d & 0xff);
                    out[o + n + i] = (byte) ((d >>> 8) & 0xff);
                    out[o + 2 * n + i] = (byte) ((d >>> 16) & 0xff);
                    out[o + 3 * n + i] = (byte) ((d >>> 24) & 0xff);
                }
                o += n * 4;
            }
            case FLOAT64 -> {
                long prev = 0L;
                for (int i = 0; i < n; i++) {
                    long x = getLongLe(valsLe, i * 8);
                    long d = x ^ prev;
                    prev = x;
                    for (int p = 0; p < 8; p++)
                        out[o + p * n + i] = (byte) ((d >>> (p * 8)) & 0xffL);
                }
                o += n * 8;
            }
            case INT64, COUNTER -> {
                long prev = 0L;
                for (int i = 0; i < n; i++) {
                    long x = getLongLe(valsLe, i * 8);
                    long z = zigzagEnc(x - prev);
                    prev = x;
                    for (int p = 0; p < 8; p++)
                        out[o + p * n + i] = (byte) ((z >>> (p * 8)) & 0xffL);
                }
                o += n * 8;
            }
            case BOOL -> {
                System.arraycopy(valsLe, 0, out, o, n);
                o += n;
            }
        }

        if (valid != null) {
            int vb = (n + 7) >>> 3;
            System.arraycopy(valid, 0, out, o, vb);
            int rem = n & 7;
            if (rem != 0)
                out[o + vb - 1] &= (byte) ((1 << rem) - 1);
            o += vb;
        }
        return o;
    }

    private static UnpackedRows unshapeToLe(byte[] src, int srcOff, int srcLen, int n, ValueType vt,
            boolean hasValid) {
        int pos = srcOff;
        int end = srcOff + srcLen;
        long[] ts = new long[n];
        long prevTs = 0L;
        long prevDelta = 0L;
        for (int i = 0; i < n; i++) {
            long z = 0L;
            int shift = 0;
            boolean done = false;
            for (int k = 0; k < 10; k++) {
                if (pos >= end)
                    return null;
                int b = src[pos++] & 0xff;
                if (k == 9 && b > 1)
                    return null;
                z |= (long) (b & 0x7f) << shift;
                if ((b & 0x80) == 0) {
                    done = true;
                    break;
                }
                shift += 7;
            }
            if (!done)
                return null;
            long dd = zigzagDec(z);
            long d = prevDelta + dd;
            long t = prevTs + d;
            ts[i] = t;
            prevTs = t;
            prevDelta = d;
        }

        long valBytesL = (long) n * vt.width;
        int vb = hasValid ? ((n + 7) >>> 3) : 0;
        if (valBytesL > Integer.MAX_VALUE || (long) pos + valBytesL + vb != end)
            return null;
        int valBytes = (int) valBytesL;
        byte[] vals = new byte[valBytes];

        switch (vt) {
            case FLOAT32, STATE -> {
                int prev = 0;
                for (int i = 0; i < n; i++) {
                    int d = (src[pos + i] & 0xff)
                            | ((src[pos + n + i] & 0xff) << 8)
                            | ((src[pos + 2 * n + i] & 0xff) << 16)
                            | ((src[pos + 3 * n + i] & 0xff) << 24);
                    int x = d ^ prev;
                    prev = x;
                    putIntLe(vals, i * 4, x);
                }
            }
            case FLOAT64 -> {
                long prev = 0L;
                for (int i = 0; i < n; i++) {
                    long d = 0L;
                    for (int p = 0; p < 8; p++)
                        d |= (long) (src[pos + p * n + i] & 0xff) << (p * 8);
                    long x = d ^ prev;
                    prev = x;
                    putLongLe(vals, i * 8, x);
                }
            }
            case INT64, COUNTER -> {
                long prev = 0L;
                for (int i = 0; i < n; i++) {
                    long z = 0L;
                    for (int p = 0; p < 8; p++)
                        z |= (long) (src[pos + p * n + i] & 0xff) << (p * 8);
                    long x = prev + zigzagDec(z);
                    prev = x;
                    putLongLe(vals, i * 8, x);
                }
            }
            case BOOL -> {
                for (int i = 0; i < n; i++)
                    vals[i] = (byte) (src[pos + i] != 0 ? 1 : 0);
            }
        }
        pos += valBytes;

        byte[] valid = null;
        if (hasValid) {
            valid = Arrays.copyOfRange(src, pos, pos + vb);
            int rem = n & 7;
            if (rem != 0)
                valid[vb - 1] &= (byte) ((1 << rem) - 1);
        }
        return new UnpackedRows(ts, vals, valid);
    }

    // ------------------------------------------------------------------ record encoding / decoding

    private static void writeColumnToLe(Column col, int n, byte[] out, int off) {
        switch (col.type()) {
            case FLOAT32 -> {
                float[] a = col.floats;
                for (int i = 0; i < n; i++)
                    putIntLe(out, off + i * 4, Float.floatToRawIntBits(a[i]));
            }
            case FLOAT64 -> {
                double[] a = col.doubles;
                for (int i = 0; i < n; i++)
                    putLongLe(out, off + i * 8, Double.doubleToRawLongBits(a[i]));
            }
            case INT64, COUNTER -> {
                long[] a = col.longs;
                for (int i = 0; i < n; i++)
                    putLongLe(out, off + i * 8, a[i]);
            }
            case BOOL -> {
                boolean[] a = col.bools;
                for (int i = 0; i < n; i++)
                    out[off + i] = (byte) (a[i] ? 1 : 0);
            }
            case STATE -> {
                int[] a = col.states;
                for (int i = 0; i < n; i++)
                    putIntLe(out, off + i * 4, a[i]);
            }
        }
    }

    private static void writeValidBitmap(BitSet nulls, int n, byte[] out, int off) {
        for (int i = 0; i < n; i++) {
            if (!nulls.get(i))
                out[off + (i >>> 3)] |= (byte) (1 << (i & 7));
        }
    }

    private static byte[] encodeFrameUnseq(byte[] nameBytes, byte[] pathBytes, long[] ts, Column col, int compression)
            throws TsdbException {
        int n = ts.length;
        ValueType vt = col.type();
        boolean hasValid = col.hasNulls();
        long tsBytes = (long) n * 8L;
        long valBytes = (long) n * vt.width;
        long validBytes = hasValid ? ((long) n + 7L) / 8L : 0L;
        long rawDataLen = tsBytes + valBytes + validBytes;
        long payloadLenL = (long) PAYLOAD_HDR_LEN + nameBytes.length + pathBytes.length + rawDataLen;
        if (rawDataLen > Integer.MAX_VALUE || payloadLenL > MAX_RECORD_PAYLOAD)
            throw new TsdbException(Status.ERR_INVALID, "record payload too large: " + payloadLenL, null);

        byte[] valsLe = null;
        byte[] valid = null;
        if (compression != 0 && (n >= 4 || rawDataLen >= 64)) {
            long bound = reshapeBound(n, vt, hasValid);
            if (bound <= MAX_RAW_PAYLOAD) {
                valsLe = new byte[(int) valBytes];
                writeColumnToLe(col, n, valsLe, 0);
                if (hasValid) {
                    valid = new byte[(int) validBytes];
                    writeValidBitmap(col.nulls, n, valid, 0);
                }
                byte[] shaped = new byte[(int) bound];
                int slen = reshapeFromLe(n, vt, ts, valsLe, valid, shaped);
                byte[] zbuf = Compressor.compressBlock(shaped, slen, compression);
                if (zbuf != null && 4L + zbuf.length < rawDataLen) {
                    long plenL = (long) PAYLOAD_HDR_LEN + nameBytes.length + pathBytes.length + 4L + zbuf.length;
                    if (plenL <= MAX_RECORD_PAYLOAD) {
                        int plen = (int) plenL;
                        byte[] frame = new byte[FRAME_HDR_LEN + plen];
                        putIntLe(frame, 0, plen);
                        int p = FRAME_HDR_LEN;
                        putLongLe(frame, p, 0L);
                        frame[p + 8] = (byte) vt.code;
                        frame[p + 9] = (byte) ((hasValid ? FLAG_VALID : 0) | FLAG_PACKED);
                        putU16Le(frame, p + 10, nameBytes.length);
                        putU16Le(frame, p + 12, pathBytes.length);
                        putU16Le(frame, p + 14, 0);
                        putIntLe(frame, p + 16, n);
                        p += PAYLOAD_HDR_LEN;
                        System.arraycopy(nameBytes, 0, frame, p, nameBytes.length);
                        p += nameBytes.length;
                        if (pathBytes.length > 0) {
                            System.arraycopy(pathBytes, 0, frame, p, pathBytes.length);
                            p += pathBytes.length;
                        }
                        putIntLe(frame, p, slen);
                        System.arraycopy(zbuf, 0, frame, p + 4, zbuf.length);
                        return frame;
                    }
                }
            }
        }

        int payloadLen = (int) payloadLenL;

        byte[] frame = new byte[FRAME_HDR_LEN + payloadLen];
        putIntLe(frame, 0, payloadLen);
        int p = FRAME_HDR_LEN;
        putLongLe(frame, p, 0L);
        frame[p + 8] = (byte) vt.code;
        frame[p + 9] = (byte) (hasValid ? FLAG_VALID : 0);
        putU16Le(frame, p + 10, nameBytes.length);
        putU16Le(frame, p + 12, pathBytes.length);
        putU16Le(frame, p + 14, 0);
        putIntLe(frame, p + 16, n);
        p += PAYLOAD_HDR_LEN;

        System.arraycopy(nameBytes, 0, frame, p, nameBytes.length);
        p += nameBytes.length;
        if (pathBytes.length > 0) {
            System.arraycopy(pathBytes, 0, frame, p, pathBytes.length);
            p += pathBytes.length;
        }
        for (int i = 0; i < n; i++) {
            putLongLe(frame, p, ts[i]);
            p += 8;
        }
        if (valsLe != null) {
            System.arraycopy(valsLe, 0, frame, p, valsLe.length);
        } else {
            writeColumnToLe(col, n, frame, p);
        }
        p += (int) valBytes;
        if (hasValid) {
            if (valid != null) {
                System.arraycopy(valid, 0, frame, p, valid.length);
            } else {
                writeValidBitmap(col.nulls, n, frame, p);
            }
        }
        return frame;
    }

    private static void stampFrameSeq(byte[] frame, long seq) {
        int payloadLen = frame.length - FRAME_HDR_LEN;
        putLongLe(frame, FRAME_HDR_LEN, seq);
        int crc = frameCrc32c(payloadLen, frame, FRAME_HDR_LEN, payloadLen);
        putIntLe(frame, 4, crc);
    }

    private static ParsedHeader parsePayloadHdr(byte[] payload) {
        if (payload.length < PAYLOAD_HDR_LEN)
            return null;
        long seq = getLongLe(payload, 0);
        int vtCode = payload[8] & 0xff;
        int flags = payload[9] & 0xff;
        int nameLen = getU16Le(payload, 10);
        int pathLen = getU16Le(payload, 12);
        int reserved = getU16Le(payload, 14);
        long rowCountL = getIntLe(payload, 16) & 0xffffffffL;

        if (seq <= 0 || (flags & ~FLAGS_MASK) != 0 || reserved != 0 || rowCountL == 0 || rowCountL > Integer.MAX_VALUE)
            return null;
        int rowCount = (int) rowCountL;

        if ((flags & FLAG_BATCH) != 0) {
            if (flags != FLAG_BATCH || vtCode != 0 || nameLen != 0 || pathLen != 0)
                return null;
            if (payload.length < PAYLOAD_HDR_LEN + 5)
                return null;
            long rawLenL = getIntLe(payload, PAYLOAD_HDR_LEN) & 0xffffffffL;
            if (rawLenL < 4L || rawLenL > MAX_RAW_PAYLOAD)
                return null;
            return new ParsedHeader(seq, ValueType.FLOAT32, flags, "", "", rowCount, PAYLOAD_HDR_LEN, payload);
        }

        ValueType vt = ValueType.of(vtCode);
        if (vt == null || nameLen == 0)
            return null;
        int nameStart = PAYLOAD_HDR_LEN;
        int pathStart = nameStart + nameLen;
        int bodyOff = pathStart + pathLen;
        if (bodyOff > payload.length)
            return null;
        for (int i = nameStart; i < pathStart; i++) {
            if (payload[i] == 0)
                return null;
        }
        for (int i = pathStart; i < bodyOff; i++) {
            if (payload[i] == 0)
                return null;
        }
        int bodyLen = payload.length - bodyOff;
        boolean hasValid = (flags & FLAG_VALID) != 0;

        if ((flags & FLAG_PACKED) != 0) {
            if (bodyLen < 5)
                return null;
            long rawLenL = getIntLe(payload, bodyOff) & 0xffffffffL;
            long minLen = reshapeMin(rowCount, vt, hasValid);
            long bound = reshapeBound(rowCount, vt, hasValid);
            if (rawLenL == 0 || rawLenL > MAX_RAW_PAYLOAD || rawLenL < minLen || rawLenL > bound)
                return null;
        } else {
            long tsBytes = rowCountL * 8L;
            long valBytes = rowCountL * vt.width;
            long validBytes = hasValid ? (rowCountL + 7L) / 8L : 0L;
            if (tsBytes + valBytes + validBytes != bodyLen)
                return null;
        }

        String name = new String(payload, nameStart, nameLen, StandardCharsets.UTF_8);
        String path = pathLen > 0 ? new String(payload, pathStart, pathLen, StandardCharsets.UTF_8) : "";
        return new ParsedHeader(seq, vt, flags, name, path, rowCount, bodyOff, payload);
    }

    /** Internal sentinel thrown only on genuine local spool decode/decompression corruption. */
    @SuppressWarnings("serial")
    private static final class LocalCorruptException extends Exception {
        LocalCorruptException(String message) {
            super(message);
        }
    }

    private static UnpackedRows unpackSinglePayload(ParsedHeader h)
            throws LocalCorruptException, Compressor.UnavailableException {
        byte[] p = h.payload;
        int n = h.rowCount;
        boolean hasValid = (h.flags & FLAG_VALID) != 0;
        if ((h.flags & FLAG_PACKED) != 0) {
            int rawLen = getIntLe(p, h.bodyOff);
            byte[] decomp = Compressor.decompressBlock(p, h.bodyOff + 4, p.length - h.bodyOff - 4, rawLen);
            if (decomp == null)
                throw new LocalCorruptException("corrupt zstd payload in single spool frame");
            UnpackedRows u = unshapeToLe(decomp, 0, decomp.length, n, h.type, hasValid);
            if (u == null)
                throw new LocalCorruptException("corrupt reshaped payload in single spool frame");
            return u;
        }
        int tsOff = h.bodyOff;
        long[] ts = new long[n];
        for (int i = 0; i < n; i++)
            ts[i] = getLongLe(p, tsOff + i * 8);
        int valsOff = tsOff + n * 8;
        int valBytes = n * h.type.width;
        byte[] vals = Arrays.copyOfRange(p, valsOff, valsOff + valBytes);
        byte[] valid = hasValid ? Arrays.copyOfRange(p, valsOff + valBytes, p.length) : null;
        return new UnpackedRows(ts, vals, valid);
    }

    // ------------------------------------------------------------------ disk segment helpers

    private Path segPath(long id) {
        return spoolDir.resolve(String.format("seg-%016x.spool", id));
    }

    private static long parseSegFilename(String name) {
        if (name.length() != 26 || !name.startsWith("seg-") || !name.endsWith(".spool"))
            return 0;
        long id = 0;
        for (int i = 0; i < 16; i++) {
            char c = name.charAt(4 + i);
            int d;
            if (c >= '0' && c <= '9')
                d = c - '0';
            else if (c >= 'a' && c <= 'f')
                d = c - 'a' + 10;
            else
                return 0;
            id = (id << 4) | d;
        }
        return id > 0 ? id : 0;
    }

    private static int readFullyAt(FileChannel ch, byte[] buf, int off, int len, long pos) throws IOException {
        ByteBuffer bb = ByteBuffer.wrap(buf, off, len);
        int total = 0;
        while (bb.hasRemaining()) {
            int r = ch.read(bb, pos + total);
            if (r <= 0)
                break;
            total += r;
        }
        return total;
    }

    private static void writeFullyAt(FileChannel ch, byte[] buf, int off, int len, long pos) throws IOException {
        ByteBuffer bb = ByteBuffer.wrap(buf, off, len);
        int total = 0;
        while (bb.hasRemaining()) {
            int w = ch.write(bb, pos + total);
            if (w <= 0)
                throw new IOException("short write");
            total += w;
        }
    }

    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).startsWith("windows");

    private static void fsyncDir(Path dir) throws IOException {
        FileChannel d;
        try {
            d = FileChannel.open(dir, StandardOpenOption.READ);
        } catch (IOException | UnsupportedOperationException e) {
            if (IS_WINDOWS)
                return; // Windows does not open a directory as a FileChannel (and has no directory fsync)
            throw e;
        }
        try (FileChannel c = d) {
            c.force(true);
        }
    }

    /** Files.createDirectories whose new directories are durable: each one made is followed by an fsync of its
     *  parent, or a power cut could take the whole spool away, synced segments inside it included. A directory whose
     *  parent fsync failed is deleted again, so that a retry makes it (and syncs its parent) anew instead of finding
     *  it and trusting an entry nothing made durable. The spool directory's parent is synced on every open, also when
     *  the directory was there (an open that crashed between its mkdir and that fsync left it behind), except where
     *  the parent cannot be opened for lack of permission: a directory that existed before is the operator's, as in
     *  the C client's mkdir_p. */
    private static void createDirectoriesSynced(Path dir) throws IOException {
        boolean existed = Files.exists(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        java.util.ArrayDeque<Path> missing = new java.util.ArrayDeque<>();
        for (Path p = dir.toAbsolutePath(); p != null && !Files.exists(p, java.nio.file.LinkOption.NOFOLLOW_LINKS);
                p = p.getParent())
            missing.push(p);
        while (!missing.isEmpty()) {
            Path d = missing.pop();
            try {
                Files.createDirectory(d);
            } catch (java.nio.file.FileAlreadyExistsException e) {
                continue;
            }
            try {
                fsyncDir(d.getParent());
            } catch (IOException e) {
                try {
                    Files.deleteIfExists(d);
                } catch (IOException ignored) {
                    // best effort: the open fails either way
                }
                throw e;
            }
        }
        Path parent = dir.toAbsolutePath().getParent();
        if (existed && parent != null) {
            try {
                fsyncDir(parent);
            } catch (java.nio.file.AccessDeniedException e) {
                // the operator's directory, which this process may not open: as C's mkdir_p (TSDB_ERR_DENIED)
            }
        }
        Files.createDirectories(dir);
    }

    /** Whether the spool has failed, read under the lock (the drainer's loops hold no lock between frames). */
    private boolean failedNow() {
        lock.lock();
        try {
            return failed;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Records the drainer's latest error for stats(), unless the spool failed: a fail-stop keeps its own error.
     * Called with the lock held.
     */
    private void noteErrorLocked(int code, String msg) {
        if (!failed) {
            lastErrorCode = code;
            lastError = msg;
        }
    }

    /**
     * Fail-stop ("fsyncgate"). Once an fsync of a segment, of the cursor or of the directory has failed, the kernel
     * may have dropped the pages it could not write and cleared the error: a later fsync that succeeds proves
     * nothing, and a write the spool acknowledged after it would be lost at the next power cut. So the spool stops:
     * every write and flush throws, the drainer sends nothing more, no cursor or segment is written, close() writes
     * nothing, and stats report {@code failed} until the application opens the spool again, which recovers from what
     * is on disk (the C client's spool_fail_locked). Called with the lock held.
     */
    private IOException failLocked(String what, IOException e) {
        if (!failed) {
            // the first failure is the cause: stats keep it
            noteErrorLocked(Status.ERR_IO, what + " failed: " + e.getMessage());
            failed = true;
            System.err.println("tsdb-spool: " + what + " failed in " + spoolDir + ": " + e.getMessage()
                    + ": the spool stops until it is reopened");
        }
        drainCv.signalAll();
        spaceCv.signalAll();
        flushCv.signalAll();
        return new IOException("spool " + what + " failed: the spool stops until it is reopened", e);
    }

    private static TsdbException failedException() {
        return new TsdbException(Status.ERR_IO,
                "the spool failed (an fsync or a segment write failed): close it and open it again", null);
    }

    /** Tests: the Nth fsync of this spool (segment, cursor or directory, counted from 1 after open) fails as EIO
     *  would; 0 fails none. Every fsync after open goes through {@link #forceFile} and {@link #syncDir}. */
    final java.util.concurrent.atomic.AtomicLong testFailSyncAt = new java.util.concurrent.atomic.AtomicLong();
    final java.util.concurrent.atomic.AtomicLong testSyncs = new java.util.concurrent.atomic.AtomicLong();
    /** Tests: every segment write fails, with the message a JVM under a Norwegian locale gives for EIO. */
    final java.util.concurrent.atomic.AtomicBoolean testFailWrites = new java.util.concurrent.atomic.AtomicBoolean();

    private void syncFault() throws IOException {
        long n = testSyncs.incrementAndGet();
        if (testFailSyncAt.get() == n)
            throw new IOException("Input/output error (planted by a test)");
    }

    private void forceFile(FileChannel ch) throws IOException {
        syncFault();
        ch.force(true);
    }

    private void syncDir() throws IOException {
        syncFault();
        fsyncDir(spoolDir);
    }

    /** Makes every record appended to the segments durable: the active segment (the others were synced at rotation;
     *  every segment's name was made durable by createNewSegmentLocked's directory fsync). */
    private void syncSegmentsLocked() throws IOException {
        if (failed)
            throw new IOException("the spool failed: close it and open it again");
        if (writeChannel != null) {
            try {
                forceFile(writeChannel);
            } catch (IOException e) {
                throw failLocked("fsync of a segment", e);
            }
        }
    }

    /** The cursor is replaced atomically: written and synced under a temporary name, renamed, and the rename made
     *  durable by a directory fsync before it returns (a cursor that went back would send acknowledged records
     *  again, and an older value could then win over a later write of another client). */
    private void writeCursor(long seq) throws IOException {
        Path tmp = spoolDir.resolve("cursor.spool.tmp");
        Path cur = spoolDir.resolve("cursor.spool");
        byte[] buf = new byte[CUR_LEN];
        System.arraycopy(CUR_MAGIC, 0, buf, 0, 8);
        putLongLe(buf, 8, seq);
        putIntLe(buf, 16, 0);
        putIntLe(buf, 20, crc32c(buf, 0, 20));
        IOException fe = null;
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFullyAt(ch, buf, 0, buf.length, 0);
            try {
                forceFile(ch);
            } catch (IOException e) {
                // the fail-stop first: a close or cleanup that throws too must not leave the spool running
                fe = failLocked("fsync of the cursor", e);
            }
        }
        if (fe != null) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
                // best effort: the reopen ignores a stray temporary
            }
            throw fe;
        }
        try {
            Files.move(tmp, cur, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, cur, StandardCopyOption.REPLACE_EXISTING);
        }
        try {
            syncDir();
        } catch (IOException e) {
            throw failLocked("fsync of the directory after the cursor", e);
        }
    }

    private long readCursor() {
        Path cur = spoolDir.resolve("cursor.spool");
        try {
            byte[] buf = Files.readAllBytes(cur);
            if (buf.length != CUR_LEN)
                return 0;
            for (int i = 0; i < 8; i++) {
                if (buf[i] != CUR_MAGIC[i])
                    return 0;
            }
            if (getIntLe(buf, 16) != 0)
                return 0;
            if (getIntLe(buf, 20) != crc32c(buf, 0, 20))
                return 0;
            long seq = getLongLe(buf, 8);
            return seq > 0 ? seq : 0;
        } catch (IOException e) {
            return 0;
        }
    }

    private FileChannel ensureReadChannelLocked() throws IOException {
        if (segs.isEmpty())
            return null;
        if (segs.size() == 1)
            return writeChannel;
        if (readChannel == null)
            readChannel = FileChannel.open(segPath(segs.peekFirst().id), StandardOpenOption.READ);
        return readChannel;
    }

    private void createNewSegmentLocked() throws IOException {
        long id = nextSegId;
        Path p = segPath(id);
        FileChannel ch = FileChannel.open(p, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        byte[] hdr = new byte[SEG_HDR_LEN];
        System.arraycopy(SEG_MAGIC, 0, hdr, 0, 8);
        putIntLe(hdr, 8, 0);
        putIntLe(hdr, 12, crc32c(hdr, 0, 12));
        // Rotation: the old segment is synced before the next one takes records (its records are older), and the
        // directory after both names exist, so a power cut never keeps the new segment's records without the old
        // ones or loses the old segment's entry. The new
        // segment is ready before the old one is let go, so a failed rotation leaves the active segment usable.
        String what = null;
        IOException err = null;
        try {
            writeFullyAt(ch, hdr, 0, hdr.length, 0);
        } catch (IOException e) {
            err = e;
        }
        if (err == null && fsyncWrites) {
            try {
                forceFile(ch);
            } catch (IOException e) {
                what = "fsync of a new segment";
                err = e;
            }
        }
        if (err == null && writeChannel != null) {
            try {
                forceFile(writeChannel);
            } catch (IOException e) {
                what = "fsync of a segment at rotation";
                err = e;
            }
        }
        if (err == null) {
            try {
                syncDir();
            } catch (IOException e) {
                what = "fsync of the directory after a new segment";
                err = e;
            }
        }
        if (err != null) {
            try {
                ch.close();
            } catch (IOException ignored) {
                // ignore
            }
            IOException fe = what != null ? failLocked(what, err) : err; // before a cleanup that may throw too
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // best effort
            }
            throw fe;
        }
        if (writeChannel != null) {
            try {
                writeChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
        nextSegId = id + 1;
        segs.addLast(new DiskSeg(id, SEG_HDR_LEN, SEG_HDR_LEN, 0));
        writeChannel = ch;
    }

    private void unlinkOldestSegmentLocked() {
        DiskSeg seg = segs.pollFirst();
        if (seg == null)
            return;
        if (readChannel != null) {
            try {
                readChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
            readChannel = null;
        }
        if (segs.isEmpty() && writeChannel != null) {
            try {
                writeChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
            writeChannel = null;
        }
        try {
            Files.deleteIfExists(segPath(seg.id));
        } catch (IOException ignored) {
            // ignore
        }
    }

    private void appendFrameToDiskLocked(byte[] frame, long origRecords) throws IOException {
        DiskSeg cur = segs.peekLast();
        if (cur == null || (cur.records > 0 && cur.writeOff + frame.length > segmentBytes)) {
            createNewSegmentLocked();
            cur = segs.peekLast();
        }
        boolean wrote = false;
        try {
            if (testFailWrites.get())
                throw new IOException("Inn/ut-feil (planted by a test)");
            writeFullyAt(writeChannel, frame, 0, frame.length, cur.writeOff);
            wrote = true;
            if (fsyncWrites)
                forceFile(writeChannel);
        } catch (IOException e) {
            try {
                writeChannel.truncate(cur.writeOff);
            } catch (IOException ignored) {
                // best-effort truncate
            }
            // Any failed write stops the spool: EIO means writeback of this file failed and its earlier pages may be
            // gone too, and Java names no errno (the JDK passes strerror's text on, in the locale's language), so it
            // cannot tell EIO from ENOSPC the way the C and Rust spools do.
            throw failLocked(wrote ? "fsync of a segment" : "a write of a segment", e);
        }
        cur.writeOff += frame.length;
        cur.records += origRecords;
        diskBytes += frame.length;
    }

    private static final class BatchFrameResult {
        final byte[] frame;
        final long origRecords;

        BatchFrameResult(byte[] frame, long origRecords) {
            this.frame = frame;
            this.origRecords = origRecords;
        }
    }

    private static final class SpillGroup {
        final byte[] name;
        final byte[] path;
        final ValueType type;
        boolean anyNulls;
        int origRecords;
        int totalRows;
        final List<UnpackedRows> parts = new ArrayList<>();

        SpillGroup(byte[] name, byte[] path, ValueType type) {
            this.name = name;
            this.path = path;
            this.type = type;
        }
    }

    private BatchFrameResult buildSpillBatchLocked() {
        if (compression == 0 || ring.size() < 2)
            return null;
        long batchRawCapL = memLimit <= (MAX_BATCH_RAW_BYTES / 4L) ? memLimit * 4L : MAX_BATCH_RAW_BYTES;
        int batchRawCap = (int) Math.max(4L << 20, Math.min(MAX_BATCH_RAW_BYTES, batchRawCapL));
        long estRaw = 4L;
        // Group strictly by series name (tsdb names are database-wide unique); fall back to raw FIFO
        // frames if the same name appears with a differing path or type so last-write-wins is preserved.
        Map<String, SpillGroup> grps = new LinkedHashMap<>();
        long totalOrig = 0;

        for (MemRec mr : ring) {
            byte[] payload = Arrays.copyOfRange(mr.frame, FRAME_HDR_LEN, mr.frame.length);
            ParsedHeader hdr = parsePayloadHdr(payload);
            if (hdr == null || (hdr.flags & FLAG_BATCH) != 0)
                return null;
            byte[] nameBytes = hdr.name.getBytes(StandardCharsets.UTF_8);
            byte[] pathBytes = hdr.path.getBytes(StandardCharsets.UTF_8);
            estRaw += (long) BATCH_SER_HDR_LEN + nameBytes.length + pathBytes.length
                    + (long) hdr.rowCount * (8 + hdr.type.width);
            if (estRaw > batchRawCap)
                return null;
            UnpackedRows rows;
            try {
                rows = unpackSinglePayload(hdr);
            } catch (LocalCorruptException | Compressor.UnavailableException e) {
                return null;
            }
            SpillGroup g = grps.get(hdr.name);
            if (g == null) {
                g = new SpillGroup(nameBytes, pathBytes, hdr.type);
                grps.put(hdr.name, g);
            } else if (g.type != hdr.type || !Arrays.equals(g.path, pathBytes)) {
                return null;
            }
            if ((long) g.totalRows + hdr.rowCount > Integer.MAX_VALUE)
                return null;
            g.parts.add(rows);
            g.totalRows += hdr.rowCount;
            g.origRecords++;
            if (rows.valid != null)
                g.anyNulls = true;
            totalOrig++;
        }
        if (totalOrig == 0 || totalOrig > Integer.MAX_VALUE || grps.isEmpty())
            return null;

        ByteArrayOutputStream bodyOut = new ByteArrayOutputStream();
        byte[] tmp4 = new byte[4];
        putIntLe(tmp4, 0, grps.size());
        bodyOut.write(tmp4, 0, 4);

        byte[] sh = new byte[BATCH_SER_HDR_LEN];
        for (SpillGroup g : grps.values()) {
            int nrows = g.totalRows;
            int w = g.type.width;
            long[] tsAll = new long[nrows];
            byte[] valsAll = new byte[nrows * w];
            byte[] validAll = g.anyNulls ? new byte[(nrows + 7) >>> 3] : null;
            int pos = 0;
            for (UnpackedRows r : g.parts) {
                int nr = r.ts.length;
                System.arraycopy(r.ts, 0, tsAll, pos, nr);
                System.arraycopy(r.valsLe, 0, valsAll, pos * w, nr * w);
                if (g.anyNulls) {
                    for (int i = 0; i < nr; i++) {
                        boolean isV = r.valid == null || (((r.valid[i >>> 3] >>> (i & 7)) & 1) != 0);
                        if (isV)
                            validAll[(pos + i) >>> 3] |= (byte) (1 << ((pos + i) & 7));
                    }
                }
                pos += nr;
            }
            long bound = reshapeBound(nrows, g.type, g.anyNulls);
            if (bound > batchRawCap)
                return null;
            byte[] shaped = new byte[(int) bound];
            int slen = reshapeFromLe(nrows, g.type, tsAll, valsAll, validAll, shaped);

            sh[0] = (byte) g.type.code;
            sh[1] = (byte) (g.anyNulls ? FLAG_VALID : 0);
            putU16Le(sh, 2, g.name.length);
            putU16Le(sh, 4, g.path.length);
            putU16Le(sh, 6, 0);
            putIntLe(sh, 8, g.origRecords);
            putIntLe(sh, 12, nrows);
            putIntLe(sh, 16, slen);
            bodyOut.write(sh, 0, sh.length);
            bodyOut.write(g.name, 0, g.name.length);
            if (g.path.length > 0)
                bodyOut.write(g.path, 0, g.path.length);
            bodyOut.write(shaped, 0, slen);
            if (bodyOut.size() > batchRawCap)
                return null;
        }

        byte[] body = bodyOut.toByteArray();
        int spillLevel = Math.min(compression, 3);
        byte[] zbuf = Compressor.compressBlock(body, body.length, spillLevel);
        if (zbuf == null)
            return null;
        long plenL = (long) PAYLOAD_HDR_LEN + 4L + zbuf.length;
        long flenL = (long) FRAME_HDR_LEN + plenL;
        if (plenL > MAX_RECORD_PAYLOAD || flenL >= memBytes || flenL > maxBytes)
            return null;

        long lastSeq = ring.peekLast().seq;
        byte[] frame = new byte[(int) flenL];
        putIntLe(frame, 0, (int) plenL);
        int p = FRAME_HDR_LEN;
        putLongLe(frame, p, lastSeq);
        frame[p + 8] = 0;
        frame[p + 9] = (byte) FLAG_BATCH;
        putU16Le(frame, p + 10, 0);
        putU16Le(frame, p + 12, 0);
        putU16Le(frame, p + 14, 0);
        putIntLe(frame, p + 16, (int) totalOrig);
        putIntLe(frame, p + PAYLOAD_HDR_LEN, body.length);
        System.arraycopy(zbuf, 0, frame, p + PAYLOAD_HDR_LEN + 4, zbuf.length);
        stampFrameSeq(frame, lastSeq);
        return new BatchFrameResult(frame, totalOrig);
    }

    private void spillRingToDiskLocked(boolean forceFsync) throws IOException {
        /* Never merge records currently in flight in drainerLoop into a FLAG_BATCH with later records:
         * FLAG_BATCH carries only its tail seq, so ackUpToLocked(inFlightSeq) would leave in-flight records
         * unpopped inside the batch and re-send them (duplicating rows on dup-by-default/counter series). */
        while (!ring.isEmpty() && ring.peekFirst().seq <= inFlightSeq) {
            MemRec r = ring.peekFirst();
            appendFrameToDiskLocked(r.frame, 1L);
            ring.pollFirst();
            memBytes -= r.frame.length;
        }
        if (!ring.isEmpty()) {
            BatchFrameResult bf = buildSpillBatchLocked();
            if (bf != null) {
                appendFrameToDiskLocked(bf.frame, bf.origRecords);
                ring.clear();
                memBytes = 0;
            } else {
                while (!ring.isEmpty()) {
                    MemRec r = ring.peekFirst();
                    appendFrameToDiskLocked(r.frame, 1L);
                    ring.pollFirst();
                    memBytes -= r.frame.length;
                }
            }
        }
        if (forceFsync)
            syncSegmentsLocked();
    }

    private void evictOldestLocked(long need) throws IOException {
        long freed = 0;
        while (freed < need && !segs.isEmpty()) {
            DiskSeg seg = segs.peekFirst();
            long segRem = seg.writeOff - seg.readOff;
            if (segRem <= 0 || seg.records == 0) {
                unlinkOldestSegmentLocked();
                continue;
            }
            if (segRem <= need - freed) {
                diskBytes -= segRem;
                queuedRecords -= seg.records;
                droppedRecords += seg.records;
                droppedBytes += segRem;
                freed += segRem;
                unlinkOldestSegmentLocked();
                continue;
            }
            FileChannel ch = ensureReadChannelLocked();
            byte[] hdr28 = new byte[FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            int got = ch != null ? readFullyAt(ch, hdr28, 0, hdr28.length, seg.readOff) : 0;
            if (got != hdr28.length) {
                diskBytes -= segRem;
                queuedRecords -= seg.records;
                droppedRecords += seg.records;
                droppedBytes += segRem;
                freed += segRem;
                unlinkOldestSegmentLocked();
                continue;
            }
            long plen = getIntLe(hdr28, 0) & 0xffffffffL;
            long rseq = getLongLe(hdr28, FRAME_HDR_LEN);
            long rorig = Math.min(origRecordsFromHdr28(hdr28), seg.records);
            long flen = Math.min(FRAME_HDR_LEN + plen, segRem);
            seg.readOff += flen;
            seg.records -= rorig;
            diskBytes -= flen;
            queuedRecords -= rorig;
            droppedRecords += rorig;
            droppedBytes += flen;
            if (rseq > ackedSeq) {
                ackedSeq = rseq;
                cursorDirty = true;
            }
            freed += flen;
            if (seg.readOff >= seg.writeOff || seg.records == 0)
                unlinkOldestSegmentLocked();
        }

        while (freed < need && !ring.isEmpty()) {
            MemRec r = ring.pollFirst();
            long flen = r.frame.length;
            memBytes -= flen;
            queuedRecords--;
            droppedRecords++;
            droppedBytes += flen;
            if (r.seq > ackedSeq)
                ackedSeq = r.seq;
            freed += flen;
        }

        if (freed > 0) {
            spaceCv.signalAll();
            flushCv.signalAll();
        }
    }

    private void recoverDirectory() throws IOException {
        Files.deleteIfExists(spoolDir.resolve("cursor.spool.tmp"));
        ackedSeq = readCursor();
        persistedAckedSeq = ackedSeq;

        List<Long> ids = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(spoolDir, "seg-*.spool")) {
            for (Path p : ds) {
                long id = parseSegFilename(p.getFileName().toString());
                if (id > 0)
                    ids.add(id);
            }
        }
        Collections.sort(ids);

        long maxSeq = ackedSeq;
        long maxSegId = 0;

        for (long id : ids) {
            maxSegId = Math.max(maxSegId, id);
            Path p = segPath(id);
            FileChannel ch;
            try {
                ch = FileChannel.open(p, StandardOpenOption.READ, StandardOpenOption.WRITE);
            } catch (IOException e) {
                continue;
            }
            long validRecords = 0;
            long readOff = SEG_HDR_LEN;
            long off = SEG_HDR_LEN;
            try {
                byte[] hdr = new byte[SEG_HDR_LEN];
                boolean hdrOk = readFullyAt(ch, hdr, 0, hdr.length, 0) == hdr.length
                        && Arrays.equals(hdr, 0, 8, SEG_MAGIC, 0, 8)
                        && getIntLe(hdr, 8) == 0
                        && getIntLe(hdr, 12) == crc32c(hdr, 0, 12);
                if (!hdrOk) {
                    ch.close();
                    Files.deleteIfExists(p);
                    corruptFrames++;
                    continue;
                }

                boolean seenUnacked = false;
                byte[] fhdr = new byte[FRAME_HDR_LEN];
                while (true) {
                    int got = readFullyAt(ch, fhdr, 0, fhdr.length, off);
                    if (got == 0)
                        break;
                    if (got < fhdr.length) {
                        ch.truncate(off);
                        corruptFrames++;
                        break;
                    }
                    long plenL = getIntLe(fhdr, 0) & 0xffffffffL;
                    int wantCrc = getIntLe(fhdr, 4);
                    if (plenL < PAYLOAD_HDR_LEN || plenL > MAX_RECORD_PAYLOAD) {
                        ch.truncate(off);
                        corruptFrames++;
                        break;
                    }
                    int plen = (int) plenL;
                    byte[] payload = new byte[plen];
                    int pgot = readFullyAt(ch, payload, 0, plen, off + FRAME_HDR_LEN);
                    if (pgot != plen || frameCrc32c(plen, payload, 0, plen) != wantCrc) {
                        ch.truncate(off);
                        corruptFrames++;
                        break;
                    }
                    ParsedHeader parsed = parsePayloadHdr(payload);
                    if (parsed == null) {
                        ch.truncate(off);
                        corruptFrames++;
                        break;
                    }
                    if (parsed.seq > maxSeq)
                        maxSeq = parsed.seq;
                    long flen = (long) FRAME_HDR_LEN + plen;
                    if (!seenUnacked && parsed.seq <= ackedSeq) {
                        readOff = off + flen;
                    } else {
                        seenUnacked = true;
                        validRecords += parsed.origRecords();
                    }
                    off += flen;
                }
            } finally {
                ch.close();
            }

            if (validRecords == 0) {
                Files.deleteIfExists(p);
                continue;
            }
            segs.addLast(new DiskSeg(id, readOff, off, validRecords));
            diskBytes += (off - readOff);
            queuedRecords += validRecords;
        }

        nextSeq = maxSeq + 1;
        nextSegId = maxSegId + 1;

        if (!segs.isEmpty()) {
            writeChannel = FileChannel.open(segPath(segs.peekLast().id), StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            if (segs.size() > 1)
                readChannel = FileChannel.open(segPath(segs.peekFirst().id), StandardOpenOption.READ);
        }

        if (fullPolicy == SpoolPolicy.DROP_OLDEST && diskBytes > maxBytes)
            evictOldestLocked(diskBytes - maxBytes);
    }

    private void closeChannelsQuietly() {
        if (readChannel != null) {
            try {
                readChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
            readChannel = null;
        }
        if (writeChannel != null) {
            try {
                writeChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
            writeChannel = null;
        }
    }

    private void closeLockQuietly() {
        if (dirLock != null) {
            try {
                dirLock.release();
            } catch (IOException ignored) {
                // ignore
            }
            dirLock = null;
        }
        if (lockChannel != null) {
            try {
                lockChannel.close();
            } catch (IOException ignored) {
                // ignore
            }
            lockChannel = null;
        }
    }

    // ------------------------------------------------------------------ drainer batching & acking

    private static final class PeekResult {
        final List<ParsedHeader> batch;
        final int errorStatus;

        PeekResult(List<ParsedHeader> batch, int errorStatus) {
            this.batch = batch;
            this.errorStatus = errorStatus;
        }
    }

    private PeekResult peekFramesLocked() {
        List<ParsedHeader> batch = new ArrayList<>();
        int totalRows = 0;
        int totalBytes = 0;

        while (!segs.isEmpty()
                && (segs.peekFirst().records == 0 || segs.peekFirst().readOff >= segs.peekFirst().writeOff)) {
            unlinkOldestSegmentLocked();
        }

        if (!segs.isEmpty()) {
            DiskSeg seg = segs.peekFirst();
            FileChannel ch;
            try {
                ch = ensureReadChannelLocked();
            } catch (IOException e) {
                return new PeekResult(batch, Status.ERR_IO);
            }
            if (ch == null)
                return new PeekResult(batch, Status.ERR_IO);

            long off = seg.readOff;
            byte[] fhdr = new byte[FRAME_HDR_LEN];
            while (off < seg.writeOff && batch.size() < COALESCE_RECORDS) {
                int got;
                try {
                    got = readFullyAt(ch, fhdr, 0, fhdr.length, off);
                } catch (IOException e) {
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_IO) : new PeekResult(batch, 0);
                }
                if (got != fhdr.length)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_IO) : new PeekResult(batch, 0);
                long plenL = getIntLe(fhdr, 0) & 0xffffffffL;
                int wantCrc = getIntLe(fhdr, 4);
                if (plenL < PAYLOAD_HDR_LEN || plenL > MAX_RECORD_PAYLOAD || off + FRAME_HDR_LEN + plenL > seg.writeOff)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_CORRUPT) : new PeekResult(batch, 0);
                int plen = (int) plenL;
                if (!batch.isEmpty() && totalBytes + plen > COALESCE_BYTES)
                    break;
                byte[] payload = new byte[plen];
                try {
                    got = readFullyAt(ch, payload, 0, plen, off + FRAME_HDR_LEN);
                } catch (IOException e) {
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_IO) : new PeekResult(batch, 0);
                }
                if (got != plen)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_IO) : new PeekResult(batch, 0);
                if (frameCrc32c(plen, payload, 0, plen) != wantCrc)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_CORRUPT) : new PeekResult(batch, 0);
                ParsedHeader pr = parsePayloadHdr(payload);
                if (pr == null)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_CORRUPT) : new PeekResult(batch, 0);
                if ((pr.flags & FLAG_BATCH) != 0) {
                    if (!batch.isEmpty())
                        break;
                    batch.add(pr);
                    return new PeekResult(batch, 0);
                }
                if (!batch.isEmpty() && (!batch.get(0).sameSeries(pr) || totalRows + pr.rowCount > COALESCE_ROWS))
                    break;
                batch.add(pr);
                totalRows += pr.rowCount;
                totalBytes += plen;
                off += (long) FRAME_HDR_LEN + plen;
            }
        } else {
            for (MemRec mr : ring) {
                if (batch.size() >= COALESCE_RECORDS)
                    break;
                int plen = mr.frame.length - FRAME_HDR_LEN;
                if (!batch.isEmpty() && totalBytes + plen > COALESCE_BYTES)
                    break;
                byte[] payload = Arrays.copyOfRange(mr.frame, FRAME_HDR_LEN, mr.frame.length);
                ParsedHeader pr = parsePayloadHdr(payload);
                if (pr == null)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_CORRUPT) : new PeekResult(batch, 0);
                if (!batch.isEmpty() && (!batch.get(0).sameSeries(pr) || totalRows + pr.rowCount > COALESCE_ROWS))
                    break;
                batch.add(pr);
                totalRows += pr.rowCount;
                totalBytes += plen;
            }
        }
        return new PeekResult(batch, 0);
    }

    private void ackUpToLocked(long upToSeq, boolean rejected, boolean splitBatch, long batchDrained,
            long batchRejected) {
        if (upToSeq > ackedSeq)
            ackedSeq = upToSeq;
        if (!filterConfigs.isEmpty()) {
            filterConfigs.entrySet().removeIf(e -> ackedSeq >= e.getValue().retainUntilSeq());
        }
        boolean unlinked = false;
        long diskPopped = 0;
        long popped = 0;

        while (!segs.isEmpty()) {
            DiskSeg seg = segs.peekFirst();
            if (seg.readOff >= seg.writeOff || seg.records == 0) {
                unlinkOldestSegmentLocked();
                unlinked = true;
                continue;
            }
            byte[] hdr28 = new byte[FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            int got;
            try {
                FileChannel ch = ensureReadChannelLocked();
                got = ch != null ? readFullyAt(ch, hdr28, 0, hdr28.length, seg.readOff) : 0;
            } catch (IOException e) {
                break;
            }
            if (got != hdr28.length)
                break;
            long plen = getIntLe(hdr28, 0) & 0xffffffffL;
            long rseq = getLongLe(hdr28, FRAME_HDR_LEN);
            if (rseq > ackedSeq)
                break;
            long rorig = Math.min(origRecordsFromHdr28(hdr28), seg.records);
            long flen = Math.min(FRAME_HDR_LEN + plen, seg.writeOff - seg.readOff);
            seg.readOff += flen;
            seg.records -= rorig;
            diskBytes -= flen;
            queuedRecords -= rorig;
            if (splitBatch && rseq == upToSeq && batchDrained + batchRejected == rorig) {
                drainedRecords += batchDrained;
                rejectedRecords += batchRejected;
                if (batchDrained > 0)
                    drainedBytes += flen;
            } else if (rejected) {
                rejectedRecords += rorig;
            } else {
                drainedRecords += rorig;
                drainedBytes += flen;
            }
            diskPopped += rorig;
            popped += rorig;
            if (seg.readOff >= seg.writeOff || seg.records == 0) {
                unlinkOldestSegmentLocked();
                unlinked = true;
            }
        }

        while (!ring.isEmpty() && ring.peekFirst().seq <= ackedSeq) {
            MemRec r = ring.pollFirst();
            long flen = r.frame.length;
            memBytes -= flen;
            queuedRecords--;
            if (rejected) {
                rejectedRecords++;
            } else {
                drainedRecords++;
                drainedBytes += flen;
            }
            popped++;
        }

        if (diskPopped > 0 || unlinked) {
            cursorDirty = true;
            acksSinceCursor += diskPopped;
            if (!failed && ackedSeq > persistedAckedSeq
                    && (unlinked || segs.isEmpty() || acksSinceCursor >= CURSOR_EVERY)) {
                try {
                    writeCursor(ackedSeq);
                    persistedAckedSeq = ackedSeq;
                    acksSinceCursor = 0;
                    cursorDirty = false;
                } catch (IOException ignored) {
                    // will retry next checkpoint
                }
            }
        }

        if (popped > 0) {
            spaceCv.signalAll();
            flushCv.signalAll();
        }
    }

    private void dropCorruptHeadLocked() {
        if (!segs.isEmpty()) {
            DiskSeg seg = segs.peekFirst();
            long segRem = seg.writeOff - seg.readOff;
            diskBytes -= segRem;
            queuedRecords -= seg.records;
            droppedRecords += seg.records;
            droppedBytes += segRem;
            corruptFrames++;
            unlinkOldestSegmentLocked();
            spaceCv.signalAll();
            if (queuedRecords == 0)
                flushCv.signalAll();
        } else if (!ring.isEmpty()) {
            MemRec r = ring.pollFirst();
            long flen = r.frame.length;
            memBytes -= flen;
            queuedRecords--;
            droppedRecords++;
            droppedBytes += flen;
            corruptFrames++;
            if (r.seq > ackedSeq)
                ackedSeq = r.seq;
            spaceCv.signalAll();
            flushCv.signalAll();
        }
    }

    /**
     * Skips ONLY the single corrupt frame whose {@code seq == badSeq} after decompression/unshape failed
     * outside {@code lock}. If concurrent DropOldest eviction already removed {@code badSeq}, this is a no-op
     * so an unrelated valid segment or later valid frames in the same segment are never dropped.
     */
    private void skipCorruptFrameLocked(long badSeq) {
        while (!segs.isEmpty()
                && (segs.peekFirst().records == 0 || segs.peekFirst().readOff >= segs.peekFirst().writeOff)) {
            unlinkOldestSegmentLocked();
        }
        if (!segs.isEmpty()) {
            DiskSeg seg = segs.peekFirst();
            byte[] hdr28 = new byte[FRAME_HDR_LEN + PAYLOAD_HDR_LEN];
            int got;
            try {
                FileChannel ch = ensureReadChannelLocked();
                got = ch != null ? readFullyAt(ch, hdr28, 0, hdr28.length, seg.readOff) : 0;
            } catch (IOException e) {
                return;
            }
            if (got != hdr28.length)
                return;
            long plen = getIntLe(hdr28, 0) & 0xffffffffL;
            long rseq = getLongLe(hdr28, FRAME_HDR_LEN);
            if (rseq != badSeq)
                return;
            long rorig = Math.min(origRecordsFromHdr28(hdr28), seg.records);
            long flen = Math.min(FRAME_HDR_LEN + plen, seg.writeOff - seg.readOff);
            seg.readOff += flen;
            seg.records -= rorig;
            diskBytes -= flen;
            queuedRecords -= rorig;
            droppedRecords += rorig;
            droppedBytes += flen;
            corruptFrames++;
            if (rseq > ackedSeq)
                ackedSeq = rseq;
            boolean unlinked = false;
            if (seg.readOff >= seg.writeOff || seg.records == 0) {
                unlinkOldestSegmentLocked();
                unlinked = true;
            }
            cursorDirty = true;
            acksSinceCursor += rorig;
            if (!failed && ackedSeq > persistedAckedSeq
                    && (unlinked || segs.isEmpty() || acksSinceCursor >= CURSOR_EVERY)) {
                try {
                    writeCursor(ackedSeq);
                    persistedAckedSeq = ackedSeq;
                    acksSinceCursor = 0;
                    cursorDirty = false;
                } catch (IOException ignored) {
                    // will retry next checkpoint
                }
            }
            spaceCv.signalAll();
            flushCv.signalAll();
        } else if (!ring.isEmpty() && ring.peekFirst().seq == badSeq) {
            MemRec r = ring.pollFirst();
            long flen = r.frame.length;
            memBytes -= flen;
            queuedRecords--;
            droppedRecords++;
            droppedBytes += flen;
            corruptFrames++;
            if (badSeq > ackedSeq)
                ackedSeq = badSeq;
            spaceCv.signalAll();
            flushCv.signalAll();
        }
    }

    // ------------------------------------------------------------------ drainer network send

    private void sendRows(TsdbClient conn, Map<SeriesKey, CachedSeries> cache, String name, String path, ValueType vt,
            long[] ts, byte[] valsLe, byte[] valid) throws TsdbException {
        SeriesKey key = new SeriesKey(name, vt, path);
        FilterConfigEntry fe = (vt == ValueType.FLOAT32 || vt == ValueType.FLOAT64)
                ? filterConfigs.get(name) : null;
        LossyConfig fcfg = fe != null ? fe.config() : null;
        CachedSeries cached = cache.get(key);
        long sid;
        if (cached != null) {
            sid = cached.id();
            if (fcfg != null && !sameFilter(cached.declared(), fcfg)) {
                LossyConfig cur = conn.seriesLossy(sid);
                if (!sameFilter(cur, fcfg))
                    conn.declareFilter(sid, fcfg);
                cache.put(key, new CachedSeries(sid, fcfg));
            }
        } else {
            String pathArg = path.isEmpty() ? null : path;
            try {
                sid = fcfg != null
                        ? conn.createSeriesFiltered(name, vt, pathArg, 0, fcfg)
                        : conn.seriesCreate(name, vt, pathArg);
            } catch (TsdbException e) {
                if (e.status() == Status.ERR_INVALID) {
                    /* Existing series may carry flags (e.g. SERIES_UNIQUE_TS); accept if type matches.
                     * Preserve the original ERR_INVALID on ERR_NOTFOUND / ERR_INVALID so permanent rejections
                     * (e.g. bad volume path on a non-existent series) never turn into endless retries. */
                    try {
                        long existing = conn.series(name, false);
                        if (conn.seriesType(existing) == vt) {
                            sid = existing;
                            if (fcfg != null) {
                                LossyConfig cur = conn.seriesLossy(existing);
                                if (!sameFilter(cur, fcfg))
                                    conn.declareFilter(existing, fcfg);
                            }
                        } else {
                            throw e;
                        }
                    } catch (TsdbException le) {
                        if (le.status() == Status.ERR_NOTFOUND || le.status() == Status.ERR_INVALID)
                            throw e;
                        throw le;
                    }
                } else {
                    throw e;
                }
            }
            cache.put(key, new CachedSeries(sid, fcfg));
        }

        int n = ts.length;
        BitSet nulls = null;
        if (valid != null) {
            nulls = new BitSet(n);
            for (int i = 0; i < n; i++) {
                boolean isV = ((valid[i >>> 3] >>> (i & 7)) & 1) != 0;
                if (!isV)
                    nulls.set(i);
            }
            if (nulls.isEmpty())
                nulls = null;
        }

        if (vt == ValueType.FLOAT32 && nulls == null) {
            float[] floats = new float[n];
            for (int i = 0; i < n; i++)
                floats[i] = Float.intBitsToFloat(getIntLe(valsLe, i * 4));
            conn.insert(sid, ts, floats);
            return;
        }

        Column col = switch (vt) {
            case FLOAT32 -> {
                float[] a = new float[n];
                for (int i = 0; i < n; i++)
                    a[i] = Float.intBitsToFloat(getIntLe(valsLe, i * 4));
                yield Column.ofFloats(a);
            }
            case FLOAT64 -> {
                double[] a = new double[n];
                for (int i = 0; i < n; i++)
                    a[i] = Double.longBitsToDouble(getLongLe(valsLe, i * 8));
                yield Column.ofDoubles(a);
            }
            case INT64 -> {
                long[] a = new long[n];
                for (int i = 0; i < n; i++)
                    a[i] = getLongLe(valsLe, i * 8);
                yield Column.ofLongs(a);
            }
            case COUNTER -> {
                long[] a = new long[n];
                for (int i = 0; i < n; i++)
                    a[i] = getLongLe(valsLe, i * 8);
                yield Column.ofCounters(a);
            }
            case BOOL -> {
                boolean[] a = new boolean[n];
                for (int i = 0; i < n; i++)
                    a[i] = valsLe[i] != 0;
                yield Column.ofBools(a);
            }
            case STATE -> {
                int[] a = new int[n];
                for (int i = 0; i < n; i++)
                    a[i] = getIntLe(valsLe, i * 4);
                yield Column.ofStates(a);
            }
        };
        if (nulls != null)
            col = col.withNulls(nulls);
        conn.insertSeriesValues(sid, ts, col);
    }

    private void sendSingleFrames(TsdbClient conn, Map<SeriesKey, CachedSeries> cache, List<ParsedHeader> batch)
            throws TsdbException, LocalCorruptException, Compressor.UnavailableException {
        ParsedHeader first = batch.get(0);
        int totalRows = 0;
        boolean anyNulls = false;
        for (ParsedHeader r : batch) {
            totalRows += r.rowCount;
            if ((r.flags & FLAG_VALID) != 0)
                anyNulls = true;
        }
        int w = first.type.width;
        long[] tsAll = new long[totalRows];
        byte[] valsAll = new byte[totalRows * w];
        byte[] validAll = anyNulls ? new byte[(totalRows + 7) >>> 3] : null;

        int pos = 0;
        for (ParsedHeader r : batch) {
            UnpackedRows u = unpackSinglePayload(r);
            int nr = r.rowCount;
            System.arraycopy(u.ts, 0, tsAll, pos, nr);
            System.arraycopy(u.valsLe, 0, valsAll, pos * w, nr * w);
            if (anyNulls) {
                for (int i = 0; i < nr; i++) {
                    boolean isV = u.valid == null || (((u.valid[i >>> 3] >>> (i & 7)) & 1) != 0);
                    if (isV)
                        validAll[(pos + i) >>> 3] |= (byte) (1 << ((pos + i) & 7));
                }
            }
            pos += nr;
        }
        sendRows(conn, cache, first.name, first.path, first.type, tsAll, valsAll, validAll);
    }

    private static final class BatchDrainResult {
        final long drained;
        final long rejected;
        final int lastPermCode;
        final String lastPermMsg;

        BatchDrainResult(long drained, long rejected, int lastPermCode, String lastPermMsg) {
            this.drained = drained;
            this.rejected = rejected;
            this.lastPermCode = lastPermCode;
            this.lastPermMsg = lastPermMsg;
        }
    }

    private BatchDrainResult sendBatchFrame(TsdbClient conn, Map<SeriesKey, CachedSeries> cache, ParsedHeader frame)
            throws TsdbException, LocalCorruptException, Compressor.UnavailableException {
        byte[] p = frame.payload;
        int rawLen = getIntLe(p, frame.bodyOff);
        byte[] body = Compressor.decompressBlock(p, frame.bodyOff + 4, p.length - frame.bodyOff - 4, rawLen);
        if (body == null || rawLen < 4)
            throw new LocalCorruptException("corrupt compressed spool batch");
        long nseriesL = getIntLe(body, 0) & 0xffffffffL;
        if (nseriesL == 0 || nseriesL > Integer.MAX_VALUE)
            throw new LocalCorruptException("invalid batch series count");
        int nseries = (int) nseriesL;

        // Pre-validate batch layout and reshape bounds before allocating or sending any series
        int off = 4;
        long sumOrig = 0;
        for (int s = 0; s < nseries; s++) {
            if (off + BATCH_SER_HDR_LEN > rawLen)
                throw new LocalCorruptException("truncated batch header");
            ValueType vt = ValueType.of(body[off] & 0xff);
            int sf = body[off + 1] & 0xff;
            int nlen = getU16Le(body, off + 2);
            int plen = getU16Le(body, off + 4);
            int resv = getU16Le(body, off + 6);
            long origRecs = getIntLe(body, off + 8) & 0xffffffffL;
            long nrows = getIntLe(body, off + 12) & 0xffffffffL;
            long slen = getIntLe(body, off + 16) & 0xffffffffL;
            if (vt == null || (sf & ~FLAG_VALID) != 0 || resv != 0 || nlen == 0 || origRecs == 0
                    || nrows == 0 || nrows > Integer.MAX_VALUE || slen > Integer.MAX_VALUE)
                throw new LocalCorruptException("invalid batch series header");
            boolean hasValid = (sf & FLAG_VALID) != 0;
            long minSlen = reshapeMin((int) nrows, vt, hasValid);
            long maxSlen = reshapeBound((int) nrows, vt, hasValid);
            if (slen < minSlen || slen > maxSlen)
                throw new LocalCorruptException("batch series reshape length out of bounds");
            long next = (long) off + BATCH_SER_HDR_LEN + nlen + plen + slen;
            if (next > rawLen)
                throw new LocalCorruptException("batch series exceeds rawLen");
            for (int i = off + BATCH_SER_HDR_LEN; i < off + BATCH_SER_HDR_LEN + nlen + plen; i++) {
                if (body[i] == 0)
                    throw new LocalCorruptException("NUL in batch series name/path");
            }
            sumOrig += origRecs;
            off = (int) next;
        }
        if (off != rawLen || sumOrig != frame.origRecords())
            throw new LocalCorruptException("batch length/count mismatch");

        long drained = 0;
        long rejected = 0;
        int lastPermCode = 0;
        String lastPermMsg = null;
        off = 4;
        for (int s = 0; s < nseries; s++) {
            ValueType vt = ValueType.of(body[off] & 0xff);
            boolean hasValid = (body[off + 1] & FLAG_VALID) != 0;
            int nlen = getU16Le(body, off + 2);
            int plen = getU16Le(body, off + 4);
            long origRecs = getIntLe(body, off + 8) & 0xffffffffL;
            int nrows = getIntLe(body, off + 12);
            int slen = getIntLe(body, off + 16);
            int nmStart = off + BATCH_SER_HDR_LEN;
            int ptStart = nmStart + nlen;
            int sdStart = ptStart + plen;
            String nm = new String(body, nmStart, nlen, StandardCharsets.UTF_8);
            String pt = plen > 0 ? new String(body, ptStart, plen, StandardCharsets.UTF_8) : "";
            off = sdStart + slen;

            UnpackedRows u = unshapeToLe(body, sdStart, slen, nrows, vt, hasValid);
            if (u == null)
                throw new LocalCorruptException("corrupt reshaped series in batch");
            try {
                sendRows(conn, cache, nm, pt, vt, u.ts, u.valsLe, u.valid);
                drained += origRecs;
            } catch (TsdbException e) {
                if (isPermanentRecordError(e)) {
                    rejected += origRecs;
                    lastPermCode = e.status();
                    lastPermMsg = e.getMessage();
                } else {
                    throw e;
                }
            }
        }
        return new BatchDrainResult(drained, rejected, lastPermCode, lastPermMsg);
    }

    private static boolean isPermanentRecordError(TsdbException e) {
        int s = e.status();
        return s == Status.ERR_DROPPED || s == Status.ERR_SUMMARIZED || s == Status.ERR_INVALID;
    }

    private long jitterBackoffMs(long baseMs, long[] rng) {
        if (baseMs <= 1)
            return Math.max(0L, baseMs);
        long x = rng[0];
        x ^= x << 13;
        x ^= x >>> 7;
        x ^= x << 17;
        rng[0] = x;
        long span = baseMs / 5;
        if (span <= 0)
            return baseMs;
        long delta = Long.remainderUnsigned(x, 2 * span + 1) - span;
        return Math.max(1L, baseMs + delta);
    }

    private void sleepBackoff(long waitMs) {
        if (waitMs <= 0)
            return;
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        lock.lock();
        try {
            while (!closed && !flushNudge) {
                long rem = deadlineNanos - System.nanoTime();
                if (rem <= 0)
                    break;
                try {
                    drainCv.awaitNanos(rem);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            flushNudge = false;
        } finally {
            lock.unlock();
        }
    }

    private void drainerLoop() {
        TsdbClient conn = null;
        Map<SeriesKey, CachedSeries> cache = new HashMap<>();
        long backoffMs = initialBackoffMs;
        long[] rng = new long[] { System.nanoTime() ^ 0x9e3779b97f4a7c15L };
        if (rng[0] == 0)
            rng[0] = 1;

        try {
            while (true) {
                if (conn == null) {
                    lock.lock();
                    try {
                        inFlightSeq = 0;
                        while (!closed && (failed || queuedRecords == 0)) { // a failed spool sends nothing more
                            try {
                                drainCv.await();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                        }
                        if (closed)
                            return;
                    } finally {
                        lock.unlock();
                    }
                    try {
                        TsdbClient c = TsdbClient.connectNodes(nodes, connectOpts);
                        c.setRetry(retryBudget);
                        c.setCompression(compression);
                        cache.clear();
                        backoffMs = initialBackoffMs;
                        lock.lock();
                        try {
                            connected = true;
                            reconnects++;
                            if (!failed) { // a fail-stop keeps its error for stats
                                lastErrorCode = 0;
                                lastError = null;
                            }
                        } finally {
                            lock.unlock();
                        }
                        conn = c;
                    } catch (TsdbException e) {
                        lock.lock();
                        try {
                            inFlightSeq = 0;
                            connected = false;
                            noteErrorLocked(e.status(), e.getMessage());
                        } finally {
                            lock.unlock();
                        }
                        long wait = jitterBackoffMs(backoffMs, rng);
                        backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                        sleepBackoff(wait);
                        continue;
                    }
                }

                PeekResult peek;
                lock.lock();
                try {
                    inFlightSeq = 0;
                    while (!closed && (failed || queuedRecords == 0)) {
                        try {
                            drainCv.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    if (closed)
                        return;
                    peek = peekFramesLocked();
                    if (peek.errorStatus == Status.ERR_CORRUPT)
                        dropCorruptHeadLocked();
                    else if (peek.errorStatus == 0 && !peek.batch.isEmpty())
                        inFlightSeq = peek.batch.get(peek.batch.size() - 1).seq;
                } finally {
                    lock.unlock();
                }

                if (peek.errorStatus != 0 || peek.batch.isEmpty()) {
                    if (peek.errorStatus != Status.ERR_CORRUPT)
                        sleepBackoff(50);
                    continue;
                }

                List<ParsedHeader> batch = peek.batch;
                if (batch.size() == 1 && (batch.get(0).flags & FLAG_BATCH) != 0) {
                    try {
                        BatchDrainResult res = sendBatchFrame(conn, cache, batch.get(0));
                        long bseq = batch.get(0).seq;
                        lock.lock();
                        try {
                            noteErrorLocked(res.lastPermCode, res.lastPermMsg);
                            ackUpToLocked(bseq, false, true, res.drained, res.rejected);
                        } finally {
                            lock.unlock();
                        }
                        backoffMs = initialBackoffMs;
                        continue;
                    } catch (LocalCorruptException e) {
                        long bseq = batch.get(0).seq;
                        lock.lock();
                        try {
                            skipCorruptFrameLocked(bseq);
                        } finally {
                            lock.unlock();
                        }
                        continue;
                    } catch (Compressor.UnavailableException e) {
                        lock.lock();
                        try {
                            inFlightSeq = 0;
                            noteErrorLocked(Status.ERR_IO, e.getMessage());
                        } finally {
                            lock.unlock();
                        }
                        long wait = jitterBackoffMs(backoffMs, rng);
                        backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                        sleepBackoff(wait);
                        continue;
                    } catch (TsdbException e) {
                        closeQuietly(conn);
                        conn = null;
                        cache.clear();
                        lock.lock();
                        try {
                            inFlightSeq = 0;
                            connected = false;
                            noteErrorLocked(e.status(), e.getMessage());
                        } finally {
                            lock.unlock();
                        }
                        long wait = jitterBackoffMs(backoffMs, rng);
                        backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                        sleepBackoff(wait);
                        continue;
                    }
                }

                try {
                    sendSingleFrames(conn, cache, batch);
                    long lastSeq = batch.get(batch.size() - 1).seq;
                    lock.lock();
                    try {
                        if (!failed) { // a fail-stop keeps its error for stats
                            lastErrorCode = 0;
                            lastError = null;
                        }
                        ackUpToLocked(lastSeq, false, false, 0, 0);
                    } finally {
                        lock.unlock();
                    }
                    backoffMs = initialBackoffMs;
                    continue;
                } catch (LocalCorruptException e) {
                    if (batch.size() == 1) {
                        long seq = batch.get(0).seq;
                        lock.lock();
                        try {
                            skipCorruptFrameLocked(seq);
                        } finally {
                            lock.unlock();
                        }
                        continue;
                    }
                    TsdbException transientErr = null;
                    Compressor.UnavailableException unavailErr = null;
                    for (ParsedHeader rec : batch) {
                        try {
                            sendSingleFrames(conn, cache, List.of(rec));
                            lock.lock();
                            try {
                                if (!failed) { // a fail-stop keeps its error for stats
                                    lastErrorCode = 0;
                                    lastError = null;
                                }
                                ackUpToLocked(rec.seq, false, false, 0, 0);
                            } finally {
                                lock.unlock();
                            }
                        } catch (LocalCorruptException lce) {
                            lock.lock();
                            try {
                                skipCorruptFrameLocked(rec.seq);
                            } finally {
                                lock.unlock();
                            }
                        } catch (Compressor.UnavailableException ue) {
                            unavailErr = ue;
                            break;
                        } catch (TsdbException ie) {
                            if (isPermanentRecordError(ie)) {
                                lock.lock();
                                try {
                                    if (!failed) {
                                        lastErrorCode = ie.status();
                                        lastError = ie.getMessage();
                                    }
                                    ackUpToLocked(rec.seq, true, false, 0, 0);
                                } finally {
                                    lock.unlock();
                                }
                            } else {
                                transientErr = ie;
                                break;
                            }
                        }
                        if (failedNow())
                            break; // a cursor sync failed: the drainer sends nothing more (fail-stop)
                    }
                    if (unavailErr != null) {
                        lock.lock();
                        try {
                            inFlightSeq = 0;
                            noteErrorLocked(Status.ERR_IO, unavailErr.getMessage());
                        } finally {
                            lock.unlock();
                        }
                        long wait = jitterBackoffMs(backoffMs, rng);
                        backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                        sleepBackoff(wait);
                        continue;
                    }
                    if (transientErr == null)
                        continue;
                    closeQuietly(conn);
                    conn = null;
                    cache.clear();
                    lock.lock();
                    try {
                        inFlightSeq = 0;
                        connected = false;
                        noteErrorLocked(transientErr.status(), transientErr.getMessage());
                    } finally {
                        lock.unlock();
                    }
                    long wait = jitterBackoffMs(backoffMs, rng);
                    backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                    sleepBackoff(wait);
                    continue;
                } catch (Compressor.UnavailableException e) {
                    lock.lock();
                    try {
                        inFlightSeq = 0;
                        noteErrorLocked(Status.ERR_IO, e.getMessage());
                    } finally {
                        lock.unlock();
                    }
                    long wait = jitterBackoffMs(backoffMs, rng);
                    backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                    sleepBackoff(wait);
                    continue;
                } catch (TsdbException e) {
                    if (isPermanentRecordError(e)) {
                        if (batch.size() == 1) {
                            long seq = batch.get(0).seq;
                            lock.lock();
                            try {
                                noteErrorLocked(e.status(), e.getMessage());
                                ackUpToLocked(seq, true, false, 0, 0);
                            } finally {
                                lock.unlock();
                            }
                            continue;
                        }
                        TsdbException transientErr = null;
                        Compressor.UnavailableException unavailErr = null;
                        for (ParsedHeader rec : batch) {
                            try {
                                sendSingleFrames(conn, cache, List.of(rec));
                                lock.lock();
                                try {
                                    if (!failed) { // a fail-stop keeps its error for stats
                                        lastErrorCode = 0;
                                        lastError = null;
                                    }
                                    ackUpToLocked(rec.seq, false, false, 0, 0);
                                } finally {
                                    lock.unlock();
                                }
                            } catch (LocalCorruptException lce) {
                                lock.lock();
                                try {
                                    skipCorruptFrameLocked(rec.seq);
                                } finally {
                                    lock.unlock();
                                }
                            } catch (Compressor.UnavailableException ue) {
                                unavailErr = ue;
                                break;
                            } catch (TsdbException ie) {
                                if (isPermanentRecordError(ie)) {
                                    lock.lock();
                                    try {
                                        if (!failed) {
                                            lastErrorCode = ie.status();
                                            lastError = ie.getMessage();
                                        }
                                        ackUpToLocked(rec.seq, true, false, 0, 0);
                                    } finally {
                                        lock.unlock();
                                    }
                                } else {
                                    transientErr = ie;
                                    break;
                                }
                            }
                            if (failedNow())
                                break; // a cursor sync failed: the drainer sends nothing more (fail-stop)
                        }
                        if (unavailErr != null) {
                            lock.lock();
                            try {
                                inFlightSeq = 0;
                                noteErrorLocked(Status.ERR_IO, unavailErr.getMessage());
                            } finally {
                                lock.unlock();
                            }
                            long wait = jitterBackoffMs(backoffMs, rng);
                            backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                            sleepBackoff(wait);
                            continue;
                        }
                        if (transientErr == null)
                            continue;
                        e = transientErr;
                    }

                    closeQuietly(conn);
                    conn = null;
                    cache.clear();
                    lock.lock();
                    try {
                        inFlightSeq = 0;
                        connected = false;
                        noteErrorLocked(e.status(), e.getMessage());
                    } finally {
                        lock.unlock();
                    }
                    long wait = jitterBackoffMs(backoffMs, rng);
                    backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                    sleepBackoff(wait);
                }
            }
        } finally {
            closeQuietly(conn);
            cache.clear();
        }
    }

    private static void closeQuietly(TsdbClient c) {
        if (c != null) {
            try {
                c.close();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }
}
