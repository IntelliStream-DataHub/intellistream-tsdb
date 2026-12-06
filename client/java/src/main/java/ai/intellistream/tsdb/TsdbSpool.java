// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;

/**
 * Opt-in store-and-forward offline write queue (disk spool) for the Java client.
 *
 * <p>Writes append without blocking on the network to a bounded in-memory ring and spill in FIFO order to
 * CRC32C-framed segment files in {@link SpoolOptions#spoolDir()}. A background drainer thread connects to
 * {@code nodes}, resolves series names on every fresh connection (never relying on stale session state), and
 * drains queued writes in order (safe under tsdb's last-write-wins semantics).
 *
 * <p>The on-disk format is identical across the C, Rust, Python, and Java clients. Thread-safe: multiple
 * threads may call {@code write}, {@link #flush}, and {@link #stats} concurrently.
 */
public final class TsdbSpool implements AutoCloseable {
    private static final byte[] SEG_MAGIC = "TSDBSPL1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] CUR_MAGIC = "TSDBCUR1".getBytes(StandardCharsets.US_ASCII);
    private static final int SEG_HDR_LEN = 16;
    private static final int FRAME_HDR_LEN = 8;
    private static final int PAYLOAD_HDR_LEN = 20;
    private static final int CUR_LEN = 24;
    private static final int FLAG_VALID = 0x01;
    private static final int MAX_RECORD_PAYLOAD = 64 << 20;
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
    private boolean flushNudge;

    private final Deque<MemRec> ring = new ArrayDeque<>();
    private long memBytes;

    private final Deque<DiskSeg> segs = new ArrayDeque<>();
    private FileChannel readChannel;
    private FileChannel writeChannel;
    private long diskBytes;
    private long nextSegId = 1;

    private long nextSeq = 1;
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

    private static final class ParsedPayload {
        final long seq;
        final ValueType type;
        final boolean hasValid;
        final String name;
        final String path;
        final int rowCount;
        final int tsOff;
        final int valsOff;
        final int validOff;
        final byte[] payload;

        ParsedPayload(long seq, ValueType type, boolean hasValid, String name, String path, int rowCount,
                int tsOff, int valsOff, int validOff, byte[] payload) {
            this.seq = seq;
            this.type = type;
            this.hasValid = hasValid;
            this.name = name;
            this.path = path;
            this.rowCount = rowCount;
            this.tsOff = tsOff;
            this.valsOff = valsOff;
            this.validOff = validOff;
            this.payload = payload;
        }

        boolean sameSeries(ParsedPayload other) {
            return type == other.type && name.equals(other.name) && path.equals(other.path);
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
            Files.createDirectories(spoolDir);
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

        byte[] frame = encodeFrameUnseq(nameBytes, pathBytes, timestamps, values);
        long flen = frame.length;
        if (flen > maxBytes) {
            throw new TsdbException(Status.ERR_INVALID,
                    "encoded record (" + flen + " bytes) exceeds maxBytes (" + maxBytes + ")", null);
        }

        lock.lock();
        try {
            if (closed)
                throw new TsdbException(Status.ERR_STOPPED, "spool is closed", null);

            if (fullPolicy == SpoolPolicy.BLOCK) {
                while (!closed && memBytes + diskBytes + flen > maxBytes) {
                    try {
                        spaceCv.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new TsdbException(Status.ERR_STOPPED, "interrupted waiting for spool space", e);
                    }
                }
                if (closed)
                    throw new TsdbException(Status.ERR_STOPPED, "spool is closed", null);
            } else {
                long cur = memBytes + diskBytes;
                if (cur + flen > maxBytes) {
                    evictOldestLocked(cur + flen - maxBytes);
                }
            }

            long seq = nextSeq++;
            stampFrameSeq(frame, seq);

            boolean wasEmpty = (queuedRecords == 0);
            if (segs.isEmpty() && memLimit > 0 && memBytes + flen <= memLimit) {
                ring.addLast(new MemRec(seq, frame));
                memBytes += flen;
            } else {
                if (!ring.isEmpty())
                    spillRingToDiskLocked(false);
                appendFrameToDiskLocked(frame);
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
            long targetSeq = nextSeq > 1 ? nextSeq - 1 : 0;
            if (queuedRecords > 0 && ackedSeq < targetSeq) {
                flushNudge = true;
                drainCv.signal();
            }
            while (!closed && queuedRecords > 0 && ackedSeq < targetSeq) {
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
            if (closed && queuedRecords > 0 && ackedSeq < targetSeq)
                throw new TsdbException(Status.ERR_STOPPED, "spool closed before flush completed", null);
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
                    reconnects, connected, lastErrorCode, lastError);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stops accepting new writes, spills any remaining in-memory ring records to disk with {@code fsync}, joins
     * the background drainer thread, writes the cursor checkpoint, and releases {@code spool.lock}.
     */
    @Override
    public void close() {
        lock.lock();
        try {
            if (!closed) {
                closed = true;
                if (!ring.isEmpty()) {
                    try {
                        spillRingToDiskLocked(true);
                    } catch (IOException e) {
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
                } else if (writeChannel != null) {
                    try {
                        writeChannel.force(true);
                    } catch (IOException ignored) {
                        // best-effort sync on close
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
            if (cursorDirty && ackedSeq > persistedAckedSeq) {
                try {
                    writeCursor(ackedSeq);
                    persistedAckedSeq = ackedSeq;
                    cursorDirty = false;
                } catch (IOException ignored) {
                    // best-effort cursor persist on close
                }
            }
            if (writeChannel != null) {
                try {
                    writeChannel.force(true);
                } catch (IOException ignored) {
                    // best-effort sync
                }
            }
            closeChannelsQuietly();
            closeLockQuietly();
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ CRC32C & framing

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

    private static byte[] encodeFrameUnseq(byte[] nameBytes, byte[] pathBytes, long[] ts, Column col)
            throws TsdbException {
        int n = ts.length;
        ValueType vt = col.type();
        boolean hasValid = col.hasNulls();
        long tsBytes = (long) n * 8L;
        long valBytes = (long) n * vt.width;
        long validBytes = hasValid ? ((long) n + 7L) / 8L : 0L;
        long payloadLenL = (long) PAYLOAD_HDR_LEN + nameBytes.length + pathBytes.length + tsBytes + valBytes
                + validBytes;
        if (payloadLenL > MAX_RECORD_PAYLOAD)
            throw new TsdbException(Status.ERR_INVALID, "record payload too large: " + payloadLenL, null);
        int payloadLen = (int) payloadLenL;

        byte[] frame = new byte[FRAME_HDR_LEN + payloadLen];
        putIntLe(frame, 0, payloadLen);
        int p = FRAME_HDR_LEN;
        putLongLe(frame, p, 0L); // seq placeholder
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
        switch (vt) {
            case FLOAT32 -> {
                float[] a = col.floats;
                for (int i = 0; i < n; i++) {
                    putIntLe(frame, p, Float.floatToRawIntBits(a[i]));
                    p += 4;
                }
            }
            case FLOAT64 -> {
                double[] a = col.doubles;
                for (int i = 0; i < n; i++) {
                    putLongLe(frame, p, Double.doubleToRawLongBits(a[i]));
                    p += 8;
                }
            }
            case INT64 -> {
                long[] a = col.longs;
                for (int i = 0; i < n; i++) {
                    putLongLe(frame, p, a[i]);
                    p += 8;
                }
            }
            case BOOL -> {
                boolean[] a = col.bools;
                for (int i = 0; i < n; i++)
                    frame[p++] = (byte) (a[i] ? 1 : 0);
            }
            case STATE -> {
                int[] a = col.states;
                for (int i = 0; i < n; i++) {
                    putIntLe(frame, p, a[i]);
                    p += 4;
                }
            }
        }
        if (hasValid) {
            BitSet nulls = col.nulls;
            for (int i = 0; i < n; i++) {
                if (!nulls.get(i))
                    frame[p + (i >>> 3)] |= (byte) (1 << (i & 7));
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

    private static ParsedPayload parsePayload(byte[] payload) {
        if (payload.length < PAYLOAD_HDR_LEN)
            return null;
        long seq = getLongLe(payload, 0);
        ValueType vt = ValueType.of(payload[8] & 0xff);
        int flags = payload[9] & 0xff;
        int nameLen = getU16Le(payload, 10);
        int pathLen = getU16Le(payload, 12);
        int reserved = getU16Le(payload, 14);
        long rowCountL = getIntLe(payload, 16) & 0xffffffffL;

        if (seq <= 0 || vt == null || (flags & ~FLAG_VALID) != 0 || reserved != 0 || nameLen == 0
                || rowCountL == 0 || rowCountL > Integer.MAX_VALUE)
            return null;
        int rowCount = (int) rowCountL;
        boolean hasValid = (flags & FLAG_VALID) != 0;
        long tsBytes = rowCountL * 8L;
        long valBytes = rowCountL * vt.width;
        long validBytes = hasValid ? (rowCountL + 7L) / 8L : 0L;
        long need = (long) PAYLOAD_HDR_LEN + nameLen + pathLen + tsBytes + valBytes + validBytes;
        if (need != payload.length)
            return null;

        int nameStart = PAYLOAD_HDR_LEN;
        int pathStart = nameStart + nameLen;
        for (int i = nameStart; i < pathStart; i++) {
            if (payload[i] == 0)
                return null;
        }
        int tsOff = pathStart + pathLen;
        for (int i = pathStart; i < tsOff; i++) {
            if (payload[i] == 0)
                return null;
        }
        String name = new String(payload, nameStart, nameLen, StandardCharsets.UTF_8);
        String path = pathLen > 0 ? new String(payload, pathStart, pathLen, StandardCharsets.UTF_8) : "";
        int valsOff = (int) (tsOff + tsBytes);
        int validOff = (int) (valsOff + valBytes);
        return new ParsedPayload(seq, vt, hasValid, name, path, rowCount, tsOff, valsOff, validOff, payload);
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

    private static void fsyncDir(Path dir) {
        try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) {
            d.force(true);
        } catch (IOException ignored) {
            // Some filesystems/platforms (e.g. Windows) do not allow opening a directory as a FileChannel.
        }
    }

    private void writeCursor(long seq) throws IOException {
        Path tmp = spoolDir.resolve("cursor.spool.tmp");
        Path cur = spoolDir.resolve("cursor.spool");
        byte[] buf = new byte[CUR_LEN];
        System.arraycopy(CUR_MAGIC, 0, buf, 0, 8);
        putLongLe(buf, 8, seq);
        putIntLe(buf, 16, 0);
        putIntLe(buf, 20, crc32c(buf, 0, 20));
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFullyAt(ch, buf, 0, buf.length, 0);
            ch.force(true);
        }
        try {
            Files.move(tmp, cur, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, cur, StandardCopyOption.REPLACE_EXISTING);
        }
        fsyncDir(spoolDir);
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
        // Create and initialize the new segment BEFORE closing writeChannel so a failure (e.g. ENOSPC)
        // leaves the existing active segment handle intact and usable.
        long id = nextSegId;
        Path p = segPath(id);
        FileChannel ch = FileChannel.open(p, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        byte[] hdr = new byte[SEG_HDR_LEN];
        System.arraycopy(SEG_MAGIC, 0, hdr, 0, 8);
        putIntLe(hdr, 8, 0);
        putIntLe(hdr, 12, crc32c(hdr, 0, 12));
        try {
            writeFullyAt(ch, hdr, 0, hdr.length, 0);
            if (fsyncWrites) {
                ch.force(true);
                fsyncDir(spoolDir);
            }
        } catch (IOException e) {
            try {
                ch.close();
            } catch (IOException ignored) {
                // ignore
            }
            Files.deleteIfExists(p);
            throw e;
        }
        if (writeChannel != null) {
            try {
                writeChannel.force(true);
            } catch (IOException ignored) {
                // best-effort sync of closed segment
            } finally {
                try {
                    writeChannel.close();
                } catch (IOException ignored) {
                    // ignore
                }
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

    private void appendFrameToDiskLocked(byte[] frame) throws IOException {
        DiskSeg cur = segs.peekLast();
        if (cur == null || (cur.records > 0 && cur.writeOff + frame.length > segmentBytes)) {
            createNewSegmentLocked();
            cur = segs.peekLast();
        }
        try {
            writeFullyAt(writeChannel, frame, 0, frame.length, cur.writeOff);
            if (fsyncWrites)
                writeChannel.force(true);
        } catch (IOException e) {
            try {
                writeChannel.truncate(cur.writeOff);
            } catch (IOException ignored) {
                // best-effort truncate
            }
            throw e;
        }
        cur.writeOff += frame.length;
        cur.records++;
        diskBytes += frame.length;
    }

    private void spillRingToDiskLocked(boolean forceFsync) throws IOException {
        while (!ring.isEmpty()) {
            MemRec r = ring.peekFirst();
            appendFrameToDiskLocked(r.frame);
            ring.pollFirst();
            memBytes -= r.frame.length;
        }
        if (forceFsync && writeChannel != null) {
            writeChannel.force(true);
            fsyncDir(spoolDir);
        }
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
            byte[] hdr16 = new byte[FRAME_HDR_LEN + 8];
            int got = ch != null ? readFullyAt(ch, hdr16, 0, hdr16.length, seg.readOff) : 0;
            if (got != hdr16.length) {
                diskBytes -= segRem;
                queuedRecords -= seg.records;
                droppedRecords += seg.records;
                droppedBytes += segRem;
                freed += segRem;
                unlinkOldestSegmentLocked();
                continue;
            }
            long plen = getIntLe(hdr16, 0) & 0xffffffffL;
            long rseq = getLongLe(hdr16, FRAME_HDR_LEN);
            long flen = Math.min(FRAME_HDR_LEN + plen, segRem);
            seg.readOff += flen;
            seg.records--;
            diskBytes -= flen;
            queuedRecords--;
            droppedRecords++;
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
                    ParsedPayload parsed = parsePayload(payload);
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
                        validRecords++;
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
        final List<ParsedPayload> batch;
        final int errorStatus;

        PeekResult(List<ParsedPayload> batch, int errorStatus) {
            this.batch = batch;
            this.errorStatus = errorStatus;
        }
    }

    private PeekResult peekBatchLocked() {
        List<ParsedPayload> batch = new ArrayList<>();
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
                ParsedPayload pr = parsePayload(payload);
                if (pr == null)
                    return batch.isEmpty() ? new PeekResult(batch, Status.ERR_CORRUPT) : new PeekResult(batch, 0);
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
                ParsedPayload pr = parsePayload(payload);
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

    private void ackUpToLocked(long upToSeq, boolean rejected) {
        if (upToSeq > ackedSeq)
            ackedSeq = upToSeq;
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
            byte[] hdr16 = new byte[FRAME_HDR_LEN + 8];
            int got;
            try {
                FileChannel ch = ensureReadChannelLocked();
                got = ch != null ? readFullyAt(ch, hdr16, 0, hdr16.length, seg.readOff) : 0;
            } catch (IOException e) {
                break;
            }
            if (got != hdr16.length)
                break;
            long plen = getIntLe(hdr16, 0) & 0xffffffffL;
            long rseq = getLongLe(hdr16, FRAME_HDR_LEN);
            if (rseq > ackedSeq)
                break;
            long flen = Math.min(FRAME_HDR_LEN + plen, seg.writeOff - seg.readOff);
            seg.readOff += flen;
            seg.records--;
            diskBytes -= flen;
            queuedRecords--;
            if (rejected) {
                rejectedRecords++;
            } else {
                drainedRecords++;
                drainedBytes += flen;
            }
            diskPopped++;
            popped++;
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
            if (ackedSeq > persistedAckedSeq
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

    // ------------------------------------------------------------------ drainer loop

    private static void sendBatch(TsdbClient conn, Map<SeriesKey, Long> cache, List<ParsedPayload> batch)
            throws TsdbException {
        ParsedPayload first = batch.get(0);
        SeriesKey key = new SeriesKey(first.name, first.type, first.path);
        Long sidObj = cache.get(key);
        long sid;
        if (sidObj != null) {
            sid = sidObj;
        } else {
            String pathArg = first.path.isEmpty() ? null : first.path;
            sid = conn.seriesCreate(first.name, first.type, pathArg);
            cache.put(key, sid);
        }

        int totalRows = 0;
        boolean anyNulls = false;
        for (ParsedPayload r : batch) {
            totalRows += r.rowCount;
            if (r.hasValid)
                anyNulls = true;
        }

        long[] tsAll = new long[totalRows];
        BitSet nulls = anyNulls ? new BitSet(totalRows) : null;

        float[] floats = first.type == ValueType.FLOAT32 ? new float[totalRows] : null;
        double[] doubles = first.type == ValueType.FLOAT64 ? new double[totalRows] : null;
        long[] longs = first.type == ValueType.INT64 ? new long[totalRows] : null;
        boolean[] bools = first.type == ValueType.BOOL ? new boolean[totalRows] : null;
        int[] states = first.type == ValueType.STATE ? new int[totalRows] : null;

        int pos = 0;
        for (ParsedPayload r : batch) {
            byte[] p = r.payload;
            int nr = r.rowCount;
            for (int i = 0; i < nr; i++)
                tsAll[pos + i] = getLongLe(p, r.tsOff + i * 8);

            switch (first.type) {
                case FLOAT32 -> {
                    for (int i = 0; i < nr; i++)
                        floats[pos + i] = Float.intBitsToFloat(getIntLe(p, r.valsOff + i * 4));
                }
                case FLOAT64 -> {
                    for (int i = 0; i < nr; i++)
                        doubles[pos + i] = Double.longBitsToDouble(getLongLe(p, r.valsOff + i * 8));
                }
                case INT64 -> {
                    for (int i = 0; i < nr; i++)
                        longs[pos + i] = getLongLe(p, r.valsOff + i * 8);
                }
                case BOOL -> {
                    for (int i = 0; i < nr; i++)
                        bools[pos + i] = p[r.valsOff + i] != 0;
                }
                case STATE -> {
                    for (int i = 0; i < nr; i++)
                        states[pos + i] = getIntLe(p, r.valsOff + i * 4);
                }
            }

            if (anyNulls && r.hasValid) {
                for (int i = 0; i < nr; i++) {
                    boolean valid = ((p[r.validOff + (i >>> 3)] >>> (i & 7)) & 1) != 0;
                    if (!valid)
                        nulls.set(pos + i);
                }
            }
            pos += nr;
        }

        if (first.type == ValueType.FLOAT32 && !anyNulls) {
            conn.insert(sid, tsAll, floats);
            return;
        }
        Column col = switch (first.type) {
            case FLOAT32 -> Column.ofFloats(floats);
            case FLOAT64 -> Column.ofDoubles(doubles);
            case INT64 -> Column.ofLongs(longs);
            case BOOL -> Column.ofBools(bools);
            case STATE -> Column.ofStates(states);
        };
        if (anyNulls && !nulls.isEmpty())
            col = col.withNulls(nulls);
        conn.insertSeriesValues(sid, tsAll, col);
    }

    private static boolean isPermanentRecordError(TsdbException e) {
        int s = e.status();
        return s == Status.ERR_DROPPED || s == Status.ERR_INVALID;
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
        Map<SeriesKey, Long> cache = new HashMap<>();
        long backoffMs = initialBackoffMs;
        long[] rng = new long[] { System.nanoTime() ^ 0x9e3779b97f4a7c15L };
        if (rng[0] == 0)
            rng[0] = 1;

        try {
            while (true) {
                PeekResult peek;
                lock.lock();
                try {
                    while (!closed && queuedRecords == 0) {
                        try {
                            drainCv.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    if (closed)
                        return;
                    peek = peekBatchLocked();
                    if (peek.errorStatus == Status.ERR_CORRUPT && !segs.isEmpty()) {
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
                    }
                } finally {
                    lock.unlock();
                }

                if (peek.errorStatus != 0 || peek.batch.isEmpty()) {
                    if (peek.errorStatus != Status.ERR_CORRUPT)
                        sleepBackoff(50);
                    continue;
                }

                if (conn == null) {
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
                            lastErrorCode = 0;
                            lastError = null;
                        } finally {
                            lock.unlock();
                        }
                        conn = c;
                    } catch (TsdbException e) {
                        lock.lock();
                        try {
                            connected = false;
                            lastErrorCode = e.status();
                            lastError = e.getMessage();
                        } finally {
                            lock.unlock();
                        }
                        long wait = jitterBackoffMs(backoffMs, rng);
                        backoffMs = Math.min(maxBackoffMs, backoffMs * 2);
                        sleepBackoff(wait);
                        continue;
                    }
                }

                List<ParsedPayload> batch = peek.batch;
                try {
                    sendBatch(conn, cache, batch);
                    long lastSeq = batch.get(batch.size() - 1).seq;
                    lock.lock();
                    try {
                        lastErrorCode = 0;
                        lastError = null;
                        ackUpToLocked(lastSeq, false);
                    } finally {
                        lock.unlock();
                    }
                    backoffMs = initialBackoffMs;
                    continue;
                } catch (TsdbException e) {
                    if (isPermanentRecordError(e)) {
                        if (batch.size() == 1) {
                            long seq = batch.get(0).seq;
                            lock.lock();
                            try {
                                lastErrorCode = e.status();
                                lastError = e.getMessage();
                                ackUpToLocked(seq, true);
                            } finally {
                                lock.unlock();
                            }
                            continue;
                        }
                        TsdbException transientErr = null;
                        for (ParsedPayload rec : batch) {
                            try {
                                sendBatch(conn, cache, List.of(rec));
                                lock.lock();
                                try {
                                    lastErrorCode = 0;
                                    lastError = null;
                                    ackUpToLocked(rec.seq, false);
                                } finally {
                                    lock.unlock();
                                }
                            } catch (TsdbException ie) {
                                if (isPermanentRecordError(ie)) {
                                    lock.lock();
                                    try {
                                        lastErrorCode = ie.status();
                                        lastError = ie.getMessage();
                                        ackUpToLocked(rec.seq, true);
                                    } finally {
                                        lock.unlock();
                                    }
                                } else {
                                    transientErr = ie;
                                    break;
                                }
                            }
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
                        connected = false;
                        lastErrorCode = e.status();
                        lastError = e.getMessage();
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
