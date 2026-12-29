// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.LossyConfig;
import ai.intellistream.tsdb.SeriesFilter;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;

/**
 * One connection to tsdbd and the thread that writes through it.
 *
 * <p>Every series is hashed to one shard, and a shard writes its batches one after another, each only after the
 * previous one was acknowledged. Together with the FIFO queue that keeps the points of a series in the order
 * {@code write} received them, and with retries of the same batch in place, this keeps per-series order: a newer
 * value of a key is never written before an older one, so "last write wins" in tsdb picks the newest.
 *
 * <p>Retrying a batch writes again rows that may already be in tsdb; that is harmless because tsdb keeps the last
 * write of a (series, timestamp), and nothing newer of those keys has been sent yet.
 */
final class Shard implements Runnable {
    /** The points (or mirror {@link ChangeOp}, or cross-shard barrier) of one record that hash to this shard. */
    static final class Part {
        final Pending pending;
        final List<Point> points;
        final ChangeOp change;
        final long bytes;
        final CountDownLatch barrierPrior;
        final CountDownLatch barrierRelease;

        Part(Pending pending, List<Point> points, long bytes) {
            this(pending, points, null, bytes, null, null);
        }

        Part(Pending pending, ChangeOp change, long bytes) {
            this(pending, List.of(), change, bytes, null, null);
        }

        private Part(Pending pending, List<Point> points, ChangeOp change, long bytes, CountDownLatch barrierPrior,
                CountDownLatch barrierRelease) {
            this.pending = pending;
            this.points = points;
            this.change = change;
            this.bytes = bytes;
            this.barrierPrior = barrierPrior;
            this.barrierRelease = barrierRelease;
        }

        static Part barrier(CountDownLatch priorDone, CountDownLatch opDone) {
            return new Part(null, List.of(), null, 0, priorDone, opDone);
        }

        static Part barrierLeader(Pending pending, ChangeOp change, long bytes, CountDownLatch priorDone,
                CountDownLatch opDone) {
            return new Part(pending, List.of(), change, bytes, priorDone, opDone);
        }

        boolean isBarrierWait() {
            return pending == null && barrierPrior != null;
        }

        boolean isExclusive() {
            return change != null || isBarrierWait();
        }
    }

    /** Sentinel queued by {@link #requestFlushHeld()} to wake the shard immediately when the limiter is waiting. */
    private static final Part FLUSH_SENTINEL = new Part(null, List.of(), 0);

    /** Called when a part is settled; the sink acknowledges or dead-letters the record when all parts are. */
    interface Settler {
        void settled(Part p) throws InterruptedException;
    }

    /** Sink-wide budget for records/bytes held unacknowledged by swinging-door filters (prevents limiter deadlock). */
    static final class HeldBudget {
        private final int maxRecords;
        private final long maxBytes;
        private final AtomicInteger records = new AtomicInteger();
        private final AtomicLong bytes = new AtomicLong();

        HeldBudget(int maxRecords, long maxBytes) {
            this.maxRecords = Math.max(0, maxRecords);
            this.maxBytes = Math.max(0L, maxBytes);
        }

        boolean tryReserve(long b) {
            if (maxRecords <= 0 || b > maxBytes)
                return false;
            while (true) {
                int r = records.get();
                if (r >= maxRecords)
                    return false;
                if (records.compareAndSet(r, r + 1))
                    break;
            }
            while (true) {
                long cur = bytes.get();
                if (cur + b > maxBytes) {
                    records.decrementAndGet();
                    return false;
                }
                if (bytes.compareAndSet(cur, cur + b))
                    return true;
            }
        }

        void release(long b) {
            records.decrementAndGet();
            bytes.addAndGet(-b);
        }

        int heldRecords() {
            return records.get();
        }

        long heldBytes() {
            return bytes.get();
        }
    }

    private final int index;
    private final TsdbSinkConfig c;
    private final TsdbConnection.Factory factory;
    private final ErrorClassifier classifier;
    private final Metrics metrics;
    private final Settler settler;
    private final Logger log;
    private final SeriesCache cache;
    private final Backoff backoff;
    private final ValueType defaultType;
    private final LossyConfig filterConfig;
    private final HeldBudget heldBudget;
    private final LinkedHashMap<String, FilterSlot> filters;
    private final AtomicBoolean flushHeldRequested = new AtomicBoolean();
    private final LinkedBlockingQueue<Part> queue = new LinkedBlockingQueue<>();
    private final Map<String, ReplaceBuf> activeReplaces = new HashMap<>();
    /** Per-series last applied CDC event for non-idempotent COUNTER series (prevents replay double-counting). */
    private final Map<String, CounterCursor> counterCursors = new LinkedHashMap<>(256, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, CounterCursor> eldest) {
            return size() > 65_536;
        }
    };
    private Part deferredChange;
    private TsdbConnection conn;

    private record CounterCursor(long feedId, long lastEvent) {
    }

    /** Buffers a mirror {@code replace} or {@code snapshot} group for one series up to {@code groupLast}. */
    private static final class ReplaceBuf {
        final String series;
        final ValueType type;
        final long start;
        final long end;
        final long event;
        final long groupLast;
        final long feedId;
        final boolean snapshot;
        final List<Point> rows = new ArrayList<>();
        final List<Part> parts = new ArrayList<>();
        final List<Long> reservedBytes = new ArrayList<>();
        boolean nonAtomic;
        boolean hasRowEvent;
        long lastRowEvent;

        ReplaceBuf(ChangeOp begin, Part firstPart) {
            this.series = begin.series;
            this.type = begin.type;
            this.start = begin.start;
            this.end = begin.end;
            this.event = begin.event;
            this.groupLast = begin.groupLast;
            this.feedId = begin.feedId;
            this.snapshot = begin.snapshot;
            this.parts.add(firstPart);
        }
    }
    private volatile boolean closing;
    private volatile long deadline; /* System.nanoTime() after which a closing shard gives up */
    private final Thread thread;

    private static final class FilterSlot {
        final SeriesFilter filter;
        Part heldPart;
        Point pendingPoint;
        long heldBytes;
        boolean budgetCharged;
        HeldCharge draftCharge;

        FilterSlot(SeriesFilter filter) {
            this.filter = filter;
        }
    }

    private record SlotSnap(FilterSlot slot, SeriesFilter.State filterState, Part heldPart, Point pendingPoint,
            long heldBytes, boolean budgetCharged, boolean existed) {
    }

    private static final class HeldCharge {
        final Part part;
        final long bytes;
        boolean released;

        HeldCharge(Part part, long bytes) {
            this.part = part;
            this.bytes = bytes;
        }
    }

    private record Evicted(Point point, Part heldPart, long ts) {
    }

    private static boolean isFloat(ValueType t) {
        return t == ValueType.FLOAT32 || t == ValueType.FLOAT64;
    }

    Shard(int index, TsdbSinkConfig c, TsdbConnection.Factory factory, ErrorClassifier classifier, Metrics metrics,
            Settler settler, Logger log) {
        this(index, c, factory, classifier, metrics, settler, log,
                new HeldBudget(c.maxInFlightRecords / 2, c.maxInFlightBytes / 2));
    }

    Shard(int index, TsdbSinkConfig c, TsdbConnection.Factory factory, ErrorClassifier classifier, Metrics metrics,
            Settler settler, Logger log, HeldBudget heldBudget) {
        this.index = index;
        this.c = c;
        this.factory = factory;
        this.classifier = classifier;
        this.metrics = metrics;
        this.settler = settler;
        this.log = log;
        this.cache = new SeriesCache(c.seriesCacheSize, c.seriesCacheBytes, c.stateCacheSize);
        this.backoff = new Backoff(c.retryInitialMs, c.retryMaxMs, c.retryJitter);
        this.defaultType = c.defaultValueType();
        this.filterConfig = c.filterConfig();
        this.heldBudget = heldBudget;
        if (this.filterConfig != null) {
            this.filters = new LinkedHashMap<>(16, 0.75f, true);
        } else {
            this.filters = null;
        }
        this.thread = new Thread(this, "tsdb-sink-shard-" + index);
        this.thread.setDaemon(true);
    }

    void start() {
        thread.start();
    }

    void add(Part p) {
        queue.add(p);
    }

    /** Requests an immediate flush of all held swinging-door points (called when {@link InFlightLimiter} waits). */
    void requestFlushHeld() {
        if (filters == null)
            return;
        if (flushHeldRequested.compareAndSet(false, true))
            queue.add(FLUSH_SENTINEL);
    }

    /** Stops taking new batches once the queue is empty, or at {@code deadlineNanos}; see {@link #join}. */
    void close(long deadlineNanos) {
        deadline = deadlineNanos;
        closing = true;
    }

    /** Waits for the thread until the deadline, then interrupts it: what is not written stays unacknowledged. */
    void join() throws InterruptedException {
        long left = deadline - System.nanoTime();
        thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)));
        if (thread.isAlive()) {
            thread.interrupt();
            thread.join(10_000);
        }
    }

    private boolean pastDeadline() {
        return closing && System.nanoTime() - deadline >= 0;
    }

    @Override
    public void run() {
        try {
            while (true) {
                List<Part> batch = collect();
                if (batch == null) {
                    flushPendingFilters(true);
                    break;
                }
                if (!batch.isEmpty())
                    process(batch);
                if (flushHeldRequested.getAndSet(false))
                    flushPendingFilters(false);
                if (pastDeadline()) {
                    warnUnflushedPending();
                    break;
                }
            }
        } catch (InterruptedException e) {
            /* close() gave up waiting: leave the rest unacknowledged, Pulsar redelivers it */
            warnUnflushedPending();
        } finally {
            releasePendingBarriers();
            for (ReplaceBuf rb : activeReplaces.values())
                releaseReplaceBudget(rb);
            activeReplaces.clear();
            if (conn != null)
                conn.close();
        }
    }

    private void releasePendingBarriers() {
        if (deferredChange != null) {
            if (deferredChange.barrierPrior != null)
                deferredChange.barrierPrior.countDown();
            if (deferredChange.barrierRelease != null)
                deferredChange.barrierRelease.countDown();
            deferredChange = null;
        }
        Part p;
        while ((p = queue.poll()) != null) {
            if (p.barrierPrior != null)
                p.barrierPrior.countDown();
            if (p.barrierRelease != null)
                p.barrierRelease.countDown();
        }
    }

    /** The next batch; empty if nothing came within a poll; null when closing and drained. */
    private List<Part> collect() throws InterruptedException {
        Part first = deferredChange;
        if (first != null) {
            deferredChange = null;
        } else {
            first = queue.poll(100, TimeUnit.MILLISECONDS);
        }
        if (first == null)
            return closing ? null : List.of();
        if (first == FLUSH_SENTINEL)
            return List.of();
        List<Part> batch = new ArrayList<>();
        batch.add(first);
        if (first.isExclusive())
            return batch;
        long rows = first.points.size(), bytes = first.bytes;
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(c.lingerMs);
        while (rows < c.batchRows && bytes < c.batchBytes) {
            Part peek = queue.peek();
            if (peek != null && peek.isExclusive())
                break;
            Part p = peek != null ? queue.poll() : null;
            if (p == null) {
                long left = end - System.nanoTime();
                if (left <= 0 || closing)
                    break;
                /* in slices, so that close() does not wait out a long linger before flushing */
                p = queue.poll(Math.min(left, TimeUnit.MILLISECONDS.toNanos(50)), TimeUnit.NANOSECONDS);
                if (p == null)
                    continue;
            }
            if (p == FLUSH_SENTINEL)
                break;
            if (p.isExclusive()) {
                /* Keep strict FIFO order: process preceding point batch first, then this ChangeOp/barrier next. */
                deferredChange = p;
                break;
            }
            batch.add(p);
            rows += p.points.size();
            bytes += p.bytes;
        }
        return batch;
    }

    /** Writes a batch, retrying it in place until it is written or the sink closes past its deadline. */
    private void process(List<Part> batch) throws InterruptedException {
        if (batch.size() == 1 && batch.get(0).isExclusive()) {
            processChange(batch.get(0));
            return;
        }
        /* Abort any unclosed replace/snapshot buffer for series touched by this plain point batch (never commit partial
         * rows as a full-range replaceRange/deleteRange). */
        if (!activeReplaces.isEmpty()) {
            Set<String> touched = new HashSet<>();
            for (Part p : batch)
                for (Point pt : p.points)
                    if (activeReplaces.containsKey(pt.series))
                        touched.add(pt.series);
            for (String s : touched)
                abortReplace(activeReplaces.remove(s), "interrupted by subsequent rows");
        }
        long start = System.nanoTime();
        if (filterConfig == null) {
            long rows;
            while (true) {
                try {
                    rows = write(batch);
                    break;
                } catch (InterruptedException e) {
                    throw e;
                } catch (Exception e) {
                    handleRetryable(e, batch.size());
                }
            }
            backoff.reset();
            metrics.batch(rows, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            settleAll(batch);
            return;
        }

        // Filtered path: snapshot touched slots before drafting the batch. All emitted rows stay in exact causal
        // order inside batchRows (so a correction always follows an older write on the same timestamp, and retries
        // replay the identical ordered list). If any part becomes poison before commit (including via another shard),
        // roll back every slot and hold added by this draft and re-draft with the poison part skipped — guaranteeing
        // neither predecessors nor successors lose points or see a discarded anchor.
        Set<Part> skippedPoison = new HashSet<>();
        while (true) {
            Map<String, SlotSnap> preBatchSnaps = new LinkedHashMap<>();
            List<HeldCharge> addedHolds = new ArrayList<>();
            List<Resolved> batchRows = new ArrayList<>();
            List<Part> releaseAfterCommit = new ArrayList<>();
            List<Evicted> lruEvicted = new ArrayList<>();
            Map<String, FilterSlot> lruRemoved = new LinkedHashMap<>();
            long droppedDelta = 0;

            boolean poisonRestart = false;
            for (Part p : batch) {
                if (p.pending.isPoison()) {
                    skippedPoison.add(p);
                    continue;
                }
                List<Resolved> raw = new ArrayList<>(p.points.size());
                try {
                    if (conn == null)
                        conn = factory.connect();
                    for (Point pt : p.points)
                        raw.add(resolve(pt));
                } catch (InterruptedException e) {
                    rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                    throw e;
                } catch (PoisonException e) {
                    p.pending.poison(e.getMessage(), e.status());
                    skippedPoison.add(p);
                    continue;
                } catch (Exception e) {
                    rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                    handleRetryable(e, batch.size());
                    poisonRestart = true;
                    break;
                }
                droppedDelta += applyFiltersDraft(p, raw, preBatchSnaps, addedHolds, batchRows, releaseAfterCommit,
                        lruEvicted, lruRemoved);
            }
            if (poisonRestart)
                continue;

            // Send evicted (earlier-batch) points and batchRows; retry transient failures in place while watching
            // for cross-shard poisoning of any part in this batch.
            boolean lruCommitted = false;
            long writtenRows = 0;
            while (true) {
                boolean newlyPoisoned = false;
                for (Part p : batch) {
                    if (p.pending.isPoison() && !skippedPoison.contains(p)) {
                        newlyPoisoned = true;
                        break;
                    }
                }
                if (newlyPoisoned) {
                    rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                    poisonRestart = true;
                    break;
                }
                try {
                    if (conn == null)
                        conn = factory.connect();
                    if (!lruCommitted && !lruEvicted.isEmpty()) {
                        if (!writeEvicted(lruEvicted, false, false))
                            throw new InterruptedException("closing");
                        lruCommitted = true;
                        writtenRows += lruEvicted.size();
                        for (Evicted ev : lruEvicted) {
                            if (ev.heldPart != null)
                                releaseAfterCommit.add(ev.heldPart);
                        }
                    }
                    if (!batchRows.isEmpty()) {
                        List<Resolved> fresh = new ArrayList<>(batchRows.size());
                        Map<ValueType, Rows> byType = new HashMap<>();
                        for (Resolved r : batchRows) {
                            try {
                                SeriesCache.Entry entry = resolveEntry(r.point.series, r.point.type);
                                if (r.point.type != null && r.point.type != entry.type)
                                    throw new PoisonException("series " + Point.brief(r.point.series) + " is "
                                            + entry.type + ", the record says " + r.point.type, Status.ERR_INVALID);
                                Resolved nr = new Resolved(r.point, entry, r.ts, convert(r.point, entry), r.owner);
                                fresh.add(nr);
                                byType.computeIfAbsent(entry.type, Rows::new).add(nr);
                            } catch (PoisonException pe) {
                                if (r.owner != null && !r.owner.pending.isPoison()) {
                                    r.owner.pending.poison(pe.getMessage(), pe.status());
                                    newlyPoisoned = true;
                                }
                            }
                        }
                        if (newlyPoisoned) {
                            if (!lruCommitted) {
                                rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                                poisonRestart = true;
                                break;
                            }
                            continue;
                        }
                        if (byType.isEmpty())
                            break;
                        for (Rows r : byType.values())
                            r.send(conn);
                        conn.await();
                        writtenRows += fresh.size();
                    }
                    break;
                } catch (InterruptedException e) {
                    if (!lruCommitted)
                        rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                    throw e;
                } catch (Exception e) {
                    if (classifier.classify(e) == ErrorClassifier.Kind.PERMANENT) {
                        cache.clear();
                        Part bad = isolatePermanentError(batchRows, false);
                        if (bad != null) {
                            if (!lruCommitted) {
                                rollbackDraft(preBatchSnaps, addedHolds, lruRemoved);
                                poisonRestart = true;
                                break;
                            }
                        }
                        // Stale cache refreshed: retry the loop.
                        continue;
                    }
                    handleRetryable(e, batch.size());
                }
            }
            if (poisonRestart)
                continue;

            // Clear committed draftCharge markers.
            for (FilterSlot s : filters.values())
                s.draftCharge = null;
            // Commit succeeded: record dropped metric, update holds' budget accounting, and settle.
            metrics.filteredDropped(droppedDelta);
            backoff.reset();
            metrics.batch(writtenRows, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            settleAll(batch);
            settleAll(releaseAfterCommit);
            return;
        }
    }

    /**
     * Finds and poisons the single owning part responsible for a permanent refusal of {@code rows}, retrying each
     * isolated row once with a fresh cache so a stale cache never poisons a valid record. Returns the poisoned part,
     * or {@code null} if every row succeeded on retry (stale cache only).
     */
    private Part isolatePermanentError(List<Resolved> rows, boolean retriedFreshRow) throws InterruptedException {
        if (rows.isEmpty())
            return null;
        while (true) {
            try {
                if (conn == null)
                    conn = factory.connect();
                Map<ValueType, Rows> byType = new HashMap<>();
                for (Resolved r : rows) {
                    if (r.owner != null && r.owner.pending.isPoison())
                        continue;
                    try {
                        SeriesCache.Entry entry = resolveEntry(r.point.series, r.point.type);
                        if (r.point.type != null && r.point.type != entry.type)
                            throw new PoisonException("series " + Point.brief(r.point.series) + " is " + entry.type
                                    + ", the record says " + r.point.type, Status.ERR_INVALID);
                        byType.computeIfAbsent(entry.type, Rows::new)
                                .add(new Resolved(r.point, entry, r.ts, convert(r.point, entry), r.owner));
                    } catch (PoisonException pe) {
                        if (r.owner != null) {
                            r.owner.pending.poison(pe.getMessage(), pe.status());
                            return r.owner;
                        }
                    }
                }
                if (byType.isEmpty())
                    return null;
                for (Rows r : byType.values())
                    r.send(conn);
                conn.await();
                return null;
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (classifier.classify(e) != ErrorClassifier.Kind.PERMANENT) {
                    handleRetryable(e, rows.size());
                    continue;
                }
                cache.clear();
                int status = e instanceof TsdbException ? ((TsdbException) e).status() : Status.ERR_INVALID;
                if (rows.size() == 1) {
                    if (!retriedFreshRow)
                        return isolatePermanentError(rows, true);
                    Resolved r = rows.get(0);
                    if (r.owner != null) {
                        r.owner.pending.poison(
                                DeadLetter.reasonFor(status, "tsdb refused the record: " + e.getMessage()), status);
                        return r.owner;
                    }
                    return null;
                }
                int half = rows.size() / 2;
                Part bad = isolatePermanentError(rows.subList(0, half), false);
                if (bad != null)
                    return bad;
                return isolatePermanentError(rows.subList(half, rows.size()), false);
            }
        }
    }

    private void rollbackDraft(Map<String, SlotSnap> snaps, List<HeldCharge> addedHolds,
            Map<String, FilterSlot> lruRemoved) {
        // Undo new holds and budget reservations taken during the aborted draft (avoid double-releasing charges
        // that were already released when a later part in the same draft replaced or evicted them).
        for (HeldCharge hc : addedHolds) {
            hc.part.pending.unhold();
            if (!hc.released && hc.bytes > 0 && heldBudget != null) {
                heldBudget.release(hc.bytes);
                hc.released = true;
            }
        }
        // Clear draftCharge markers from slots before restoring snapshots; any slot whose current budget charge
        // belonged to this aborted draft was already released in the addedHolds loop above.
        for (SlotSnap snap : snaps.values()) {
            if (snap.slot.draftCharge != null) {
                snap.slot.budgetCharged = false;
                snap.slot.heldBytes = 0;
                snap.slot.draftCharge = null;
            }
        }
        // Restore slots touched by the aborted draft.
        for (Map.Entry<String, SlotSnap> e : snaps.entrySet()) {
            SlotSnap snap = e.getValue();
            if (!snap.existed) {
                filters.remove(e.getKey());
            } else {
                snap.slot.filter.restore(snap.filterState);
                snap.slot.heldPart = snap.heldPart;
                snap.slot.pendingPoint = snap.pendingPoint;
                // Re-acquire budget charge for a pre-existing hold only if it was released during the draft.
                if (snap.budgetCharged && !snap.slot.budgetCharged && heldBudget != null) {
                    if (heldBudget.tryReserve(snap.heldBytes)) {
                        snap.slot.heldBytes = snap.heldBytes;
                        snap.slot.budgetCharged = true;
                    } else {
                        snap.slot.heldBytes = 0;
                        snap.slot.budgetCharged = false;
                    }
                } else if (!snap.budgetCharged && snap.slot.budgetCharged && heldBudget != null) {
                    heldBudget.release(snap.slot.heldBytes);
                    snap.slot.heldBytes = 0;
                    snap.slot.budgetCharged = false;
                }
                filters.put(e.getKey(), snap.slot);
            }
        }
        // Restore any LRU-removed slots that were never committed.
        for (Map.Entry<String, FilterSlot> e : lruRemoved.entrySet()) {
            filters.putIfAbsent(e.getKey(), e.getValue());
        }
    }

    private long applyFiltersDraft(Part p, List<Resolved> raw, Map<String, SlotSnap> preBatchSnaps,
            List<HeldCharge> addedHolds, List<Resolved> batchRows, List<Part> releaseAfterCommit,
            List<Evicted> lruEvicted, Map<String, FilterSlot> lruRemoved) {
        long dropped = 0;
        for (Resolved r : raw) {
            if (!isFloat(r.entry.type)) {
                batchRows.add(new Resolved(r.point, r.entry, r.ts, r.value, p));
                continue;
            }
            String series = r.point.series;
            FilterSlot slot = filters.get(series);
            if (slot == null) {
                // Evict eldest slot before inserting if seriesCacheSize is reached.
                while (filters.size() >= c.seriesCacheSize && !filters.isEmpty()) {
                    var it = filters.entrySet().iterator();
                    Map.Entry<String, FilterSlot> eldest = it.next();
                    String ek = eldest.getKey();
                    FilterSlot es = eldest.getValue();
                    if (!preBatchSnaps.containsKey(ek)) {
                        preBatchSnaps.put(ek, new SlotSnap(es, es.filter.snapshot(), es.heldPart, es.pendingPoint,
                                es.heldBytes, es.budgetCharged, true));
                    }
                    if (es.filter.hasPending()) {
                        Point pp = es.pendingPoint;
                        Part hp = es.heldPart;
                        es.filter.flush((t, v, isNull) -> lruEvicted.add(new Evicted(pp, hp, t)));
                        if (es.budgetCharged && heldBudget != null) {
                            heldBudget.release(es.heldBytes);
                            if (es.draftCharge != null) {
                                es.draftCharge.released = true;
                                es.draftCharge = null;
                            }
                            es.budgetCharged = false;
                            es.heldBytes = 0;
                        }
                        es.heldPart = null;
                        es.pendingPoint = null;
                    }
                    lruRemoved.put(ek, es);
                    it.remove();
                }
                slot = new FilterSlot(SeriesFilter.of(filterConfig));
                filters.put(series, slot);
                preBatchSnaps.putIfAbsent(series, new SlotSnap(slot, null, null, null, 0, false, false));
            } else {
                preBatchSnaps.putIfAbsent(series, new SlotSnap(slot, slot.filter.snapshot(), slot.heldPart,
                        slot.pendingPoint, slot.heldBytes, slot.budgetCharged, true));
            }

            SeriesFilter f = slot.filter;
            long prevDropped = f.droppedCount();
            boolean hadPend = f.hasPending();
            Part prevHeld = slot.heldPart;
            Point prevPendPt = slot.pendingPoint;
            ValueType vt = r.entry.type;
            boolean[] matchedPrev = new boolean[1];
            SeriesFilter.PointConsumer sink = (t, v, isNull) -> {
                if (hadPend && !matchedPrev[0] && prevPendPt != null && t == prevPendPt.ts) {
                    matchedPrev[0] = true;
                    batchRows.add(new Resolved(prevPendPt, r.entry, t,
                            isNull ? null : (vt == ValueType.FLOAT32 ? (float) v : v), prevHeld));
                    if (prevHeld != null)
                        releaseAfterCommit.add(prevHeld);
                } else {
                    batchRows.add(new Resolved(r.point, r.entry, t,
                            isNull ? null : (vt == ValueType.FLOAT32 ? (float) v : v), p));
                }
            };
            if (r.value == null) {
                f.pushNull(r.ts, sink);
            } else {
                double d = vt == ValueType.FLOAT32 ? ((Float) r.value).doubleValue() : (Double) r.value;
                f.push(r.ts, d, sink);
            }
            dropped += (f.droppedCount() - prevDropped);

            if (f.hasPending()) {
                if (prevHeld != null) {
                    if (!matchedPrev[0])
                        releaseAfterCommit.add(prevHeld);
                    if (slot.budgetCharged && heldBudget != null) {
                        heldBudget.release(slot.heldBytes);
                        if (slot.draftCharge != null) {
                            slot.draftCharge.released = true;
                            slot.draftCharge = null;
                        }
                        slot.budgetCharged = false;
                        slot.heldBytes = 0;
                    }
                    slot.heldPart = null;
                    slot.pendingPoint = null;
                }
                boolean reserved = heldBudget == null || heldBudget.tryReserve(p.pending.size);
                if (!reserved) {
                    // Evict an existing held slot from another series (already settled prior to this batch).
                    for (Map.Entry<String, FilterSlot> e : filters.entrySet()) {
                        if (e.getKey().equals(series))
                            continue;
                        FilterSlot es = e.getValue();
                        if (es.filter.hasPending() && es.budgetCharged) {
                            preBatchSnaps.putIfAbsent(e.getKey(), new SlotSnap(es, es.filter.snapshot(), es.heldPart,
                                    es.pendingPoint, es.heldBytes, es.budgetCharged, true));
                            Point pp = es.pendingPoint;
                            Part hp = es.heldPart;
                            es.filter.flush((t, v, isNull) -> lruEvicted.add(new Evicted(pp, hp, t)));
                            heldBudget.release(es.heldBytes);
                            if (es.draftCharge != null) {
                                es.draftCharge.released = true;
                                es.draftCharge = null;
                            }
                            es.budgetCharged = false;
                            es.heldBytes = 0;
                            es.heldPart = null;
                            es.pendingPoint = null;
                            reserved = heldBudget.tryReserve(p.pending.size);
                            break;
                        }
                    }
                }
                if (reserved) {
                    p.pending.hold();
                    slot.heldPart = p;
                    slot.pendingPoint = r.point;
                    long charged = heldBudget != null ? p.pending.size : 0;
                    slot.heldBytes = charged;
                    slot.budgetCharged = heldBudget != null;
                    HeldCharge hc = new HeldCharge(p, charged);
                    slot.draftCharge = hc;
                    addedHolds.add(hc);
                } else {
                    // Budget exhausted (or maxInFlightRecords == 1 / record too large): flush immediately so p is
                    // persisted in this batch and never stalls InFlightLimiter.
                    f.flush((t, v, isNull) -> batchRows.add(new Resolved(r.point, r.entry, t,
                            isNull ? null : (vt == ValueType.FLOAT32 ? (float) v : v), p)));
                }
            } else if (prevHeld != null) {
                if (!matchedPrev[0])
                    releaseAfterCommit.add(prevHeld);
                if (slot.budgetCharged && heldBudget != null) {
                    heldBudget.release(slot.heldBytes);
                    slot.budgetCharged = false;
                    slot.heldBytes = 0;
                }
                slot.heldPart = null;
                slot.pendingPoint = null;
            }
        }
        return dropped;
    }

    private void handleRetryable(Exception e, int batchSize) throws InterruptedException {
        if (conn != null && refusesWrites(e)) {
            conn.closeAndRotate();
            conn = null;
        } else if (conn != null && !conn.isOpen()) {
            conn.close();
            conn = null;
        }
        if (Thread.currentThread().isInterrupted() || pastDeadline())
            throw new InterruptedException("closing");
        long d = backoff.next();
        metrics.retry(d);
        if (e instanceof TsdbException && ((TsdbException) e).status() == Status.ERR_AUTH)
            log.warn("tsdb sink shard {}: tsdbd refused the login, retrying in {} ms ({} records wait): {}: {}",
                    index, d, batchSize, c.user.isEmpty() ? "it requires one: set user and password"
                            : "check that user " + c.user + " exists and its password (secret or passwordFile)",
                    e.toString());
        else
            log.warn("tsdb sink shard {}: batch of {} records failed, retrying in {} ms: {}", index,
                    batchSize, d, e.toString());
        if (closing)
            d = Math.min(d, Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
        Thread.sleep(d);
    }

    private void releaseReplaceBudget(ReplaceBuf buf) {
        if (heldBudget == null || buf.reservedBytes.isEmpty())
            return;
        for (Long b : buf.reservedBytes)
            heldBudget.release(b);
        buf.reservedBytes.clear();
    }

    private void switchNonAtomic(ReplaceBuf buf, ValueType fallbackType) throws InterruptedException {
        buf.nonAtomic = true;
        metrics.replaceNonAtomic();
        log.warn("tsdb sink shard {}: {} group for {} exceeded maxReplaceRows ({}) or in-flight budget; "
                + "applying non-atomically", index, buf.snapshot ? "snapshot" : "replace", Point.brief(buf.series),
                c.maxReplaceRows);
        ValueType vt = buf.type != null ? buf.type : fallbackType;
        Part lead = buf.parts.get(0);
        execChange(lead, () -> {
            SeriesCache.Entry entry = resolveForMirror(buf.series, vt, !buf.rows.isEmpty());
            if (entry != null) {
                conn.deleteRange(entry.id, buf.start, buf.end);
                if (!buf.rows.isEmpty())
                    sendMirrorRows(entry, buf.rows);
            }
        });
        if (lead.pending.isPoison()) {
            String reason = lead.pending.reason();
            int st = lead.pending.status();
            for (int i = 1; i < buf.parts.size(); i++)
                buf.parts.get(i).pending.poison(reason, st);
        }
        buf.rows.clear();
        releaseReplaceBudget(buf);
        List<Part> done = new ArrayList<>(buf.parts);
        buf.parts.clear();
        settleAll(done);
    }

    private void abortReplace(ReplaceBuf buf, String why) throws InterruptedException {
        if (buf == null)
            return;
        log.warn("tsdb sink shard {}: aborting incomplete {} group for {} ({}); never committing partial range",
                index, buf.snapshot ? "snapshot" : "replace", Point.brief(buf.series), why);
        releaseReplaceBudget(buf);
        if (!buf.parts.isEmpty()) {
            List<Part> done = new ArrayList<>(buf.parts);
            buf.parts.clear();
            settleAll(done);
        }
    }

    private void processChange(Part part) throws InterruptedException {
        if (part.isBarrierWait()) {
            if (filters != null && !filters.isEmpty())
                flushPendingFilters(false);
            part.barrierPrior.countDown();
            part.barrierRelease.await();
            return;
        }
        ChangeOp op = part.change;
        if (filters != null && !filters.isEmpty()) {
            if (op.series != null) {
                flushPendingFilterFor(op.series);
                if (op.kind == ChangeOp.Kind.DELETE || op.kind == ChangeOp.Kind.REPLACE_BEGIN
                        || op.kind == ChangeOp.Kind.SNAPSHOT_END)
                    filters.remove(op.series); /* clear anchor so post-delete/replace rows are not suppressed against old state */
            } else {
                flushPendingFilters(false);
            }
        }
        /* Abort any unclosed replace/snapshot buffer for this series if a non-continuing event arrives (e.g. retried
         * REPLACE_BEGIN/snapshotBegin after source crash): never commit partial rows as a full-range replaceRange. */
        if (op.series != null && activeReplaces.containsKey(op.series)) {
            ReplaceBuf cur = activeReplaces.get(op.series);
            boolean continues = (op.kind == ChangeOp.Kind.REPLACE_ROWS || op.kind == ChangeOp.Kind.SNAPSHOT_END)
                    && cur.snapshot == op.snapshot
                    && (!cur.snapshot || (op.event == cur.event && op.feedId == cur.feedId));
            if (!continues)
                abortReplace(activeReplaces.remove(op.series), "superseded by " + op.kind);
        }
        switch (op.kind) {
        case DELETE:
            execChange(part, () -> {
                SeriesCache.Entry entry = resolveForMirror(op.series, op.type, false);
                if (entry != null)
                    conn.deleteRange(entry.id, op.start, op.end);
            });
            settleAll(List.of(part));
            return;
        case RETENTION:
            if (part.barrierPrior != null) {
                try {
                    part.barrierPrior.await();
                    execChange(part, () -> conn.setRetentionAll(op.limitMs));
                    settleAll(List.of(part));
                } finally {
                    if (part.barrierRelease != null)
                        part.barrierRelease.countDown();
                }
                return;
            }
            execChange(part, () -> {
                if (op.series != null) {
                    SeriesCache.Entry entry = resolveForMirror(op.series, op.type, false);
                    if (entry != null)
                        conn.setRetention(entry.id, op.limitMs);
                } else {
                    conn.setRetentionAll(op.limitMs);
                }
            });
            settleAll(List.of(part));
            return;
        case REPLACE_BEGIN: {
            ReplaceBuf buf = new ReplaceBuf(op, part);
            if (!op.snapshot && Long.compareUnsigned(op.event, op.groupLast) >= 0) {
                /* Empty replace (0 replacement rows): execute delete immediately and settle. */
                finishReplace(buf);
            } else {
                activeReplaces.put(op.series, buf);
                if (heldBudget != null && !heldBudget.tryReserve(part.bytes)) {
                    /* Tight in-flight budget (e.g. maxInFlightRecords == 1): stream non-atomically to never deadlock. */
                    switchNonAtomic(buf, buf.type);
                } else if (heldBudget != null) {
                    buf.reservedBytes.add(part.bytes);
                }
            }
            return;
        }
        case REPLACE_ROWS: {
            ReplaceBuf buf = activeReplaces.get(op.series);
            if (buf == null) {
                /* Orphan replace/snapshot rows (e.g. consumer started mid-group): write as regular rows. */
                Part plain = new Part(part.pending, op.points, part.bytes);
                process(List.of(plain));
                return;
            }
            if (!buf.snapshot && buf.hasRowEvent && Long.compareUnsigned(op.event, buf.lastRowEvent) <= 0) {
                /* Duplicate/redelivered event inside an open replace group: ignore duplicate. */
                settleAll(List.of(part));
                return;
            }
            if (!buf.nonAtomic) {
                boolean overRows = (long) buf.rows.size() + op.points.size() > c.maxReplaceRows;
                boolean reserved = !overRows && (heldBudget == null || heldBudget.tryReserve(part.bytes));
                if (overRows || !reserved) {
                    switchNonAtomic(buf, op.type);
                } else {
                    if (heldBudget != null)
                        buf.reservedBytes.add(part.bytes);
                    buf.parts.add(part);
                    buf.rows.addAll(op.points);
                }
            }
            buf.hasRowEvent = true;
            buf.lastRowEvent = op.event;
            if (buf.nonAtomic) {
                if (!op.points.isEmpty()) {
                    execChange(part, () -> {
                        SeriesCache.Entry entry = resolveForMirror(buf.series,
                                buf.type != null ? buf.type : op.type, true);
                        sendMirrorRows(entry, op.points);
                    });
                }
                settleAll(List.of(part));
            }
            if (!buf.snapshot && Long.compareUnsigned(op.event, buf.groupLast) >= 0) {
                activeReplaces.remove(op.series);
                finishReplace(buf);
            }
            return;
        }
        case SNAPSHOT_END: {
            ReplaceBuf buf = activeReplaces.remove(op.series);
            if (buf == null || buf.nonAtomic) {
                if (op.feedId != 0L)
                    counterCursors.put(op.series, new CounterCursor(op.feedId, op.event));
                settleAll(List.of(part));
            } else {
                buf.parts.add(part);
                finishReplace(buf);
                if (!part.pending.isPoison() && op.feedId != 0L)
                    counterCursors.put(op.series, new CounterCursor(op.feedId, op.event));
            }
            return;
        }
        default:
            settleAll(List.of(part));
        }
    }

    private void finishReplace(ReplaceBuf buf) throws InterruptedException {
        if (buf == null)
            return;
        try {
            if (!buf.nonAtomic) {
                ValueType vt = buf.type;
                if (vt == null && !buf.rows.isEmpty())
                    vt = buf.rows.get(0).type;
                ValueType finalVt = vt;
                execChange(buf.parts.get(0), () -> {
                    SeriesCache.Entry entry = resolveForMirror(buf.series, finalVt, !buf.rows.isEmpty());
                    if (entry == null)
                        return;
                    if (buf.rows.isEmpty()) {
                        conn.deleteRange(entry.id, buf.start, buf.end);
                    } else {
                        Rows rows = new Rows(entry.type);
                        for (Point pt : buf.rows)
                            rows.add(new Resolved(pt, entry, pt.ts, convert(pt, entry), null));
                        long[] ts = new long[rows.rows.size()];
                        Column col = rows.buildColumn(ts);
                        conn.replaceRange(entry.id, buf.start, buf.end, ts, col);
                    }
                });
                if (buf.parts.get(0).pending.isPoison()) {
                    String reason = buf.parts.get(0).pending.reason();
                    int st = buf.parts.get(0).pending.status();
                    for (int i = 1; i < buf.parts.size(); i++)
                        buf.parts.get(i).pending.poison(reason, st);
                }
            }
            if (!buf.parts.get(0).pending.isPoison() && buf.feedId != 0L)
                counterCursors.put(buf.series, new CounterCursor(buf.feedId, buf.groupLast));
        } finally {
            releaseReplaceBudget(buf);
        }
        backoff.reset();
        if (!buf.parts.isEmpty())
            settleAll(buf.parts);
    }

    private SeriesCache.Entry resolveForMirror(String series, ValueType type, boolean createIfMissing)
            throws Exception {
        SeriesCache.Entry entry = cache.get(series);
        if (entry != null) {
            if (type != null && type != entry.type)
                throw new PoisonException("series " + Point.brief(series) + " is " + entry.type
                        + ", the record says " + type, Status.ERR_INVALID);
            return entry;
        }
        entry = conn.lookup(series);
        if (entry != null) {
            cache.put(series, entry);
            if (type != null && type != entry.type)
                throw new PoisonException("series " + Point.brief(series) + " is " + entry.type
                        + ", the record says " + type, Status.ERR_INVALID);
            return entry;
        }
        if (!createIfMissing)
            return null;
        /* When createIfMissing is true, resolveEntry throws PoisonException(ERR_NOTFOUND) if autoCreate=false. */
        entry = resolveEntry(series, type);
        if (type != null && type != entry.type)
            throw new PoisonException("series " + Point.brief(series) + " is " + entry.type
                    + ", the record says " + type, Status.ERR_INVALID);
        return entry;
    }

    private void sendMirrorRows(SeriesCache.Entry entry, List<Point> pts) throws Exception {
        Rows rows = new Rows(entry.type);
        for (Point pt : pts)
            rows.add(new Resolved(pt, entry, pt.ts, convert(pt, entry), null));
        rows.send(conn);
        conn.await();
    }

    @FunctionalInterface
    private interface MirrorAction {
        void run() throws Exception;
    }

    private void execChange(Part part, MirrorAction action) throws InterruptedException {
        boolean retried = false;
        while (true) {
            try {
                if (conn == null)
                    conn = factory.connect();
                action.run();
                backoff.reset();
                return;
            } catch (PoisonException pe) {
                if (!retried && pe.status() == Status.ERR_NOTFOUND) {
                    retried = true;
                    cache.clear();
                    continue;
                }
                part.pending.poison(pe.getMessage(), pe.status());
                return;
            } catch (Exception e) {
                if (classifier.classify(e) == ErrorClassifier.Kind.PERMANENT) {
                    cache.clear();
                    if (!retried) {
                        retried = true;
                        continue;
                    }
                    int st = e instanceof TsdbException te ? te.status() : Status.ERR_INVALID;
                    part.pending.poison(DeadLetter.reasonFor(st, "tsdb refused mirror op: " + e.getMessage()), st);
                    return;
                }
                handleRetryable(e, 1);
            }
        }
    }

    private void settleAll(List<Part> list) throws InterruptedException {
        for (Part p : list) {
            try {
                settler.settled(p);
            } catch (RuntimeException e) {
                log.error("tsdb sink shard {}: settling a written record failed: {}", index, e.toString());
            }
        }
    }

    /** Errors of a server that is up but will not write now, where another endpoint may. */
    static boolean refusesWrites(Exception e) {
        if (!(e instanceof TsdbException))
            return false;
        int s = ((TsdbException) e).status();
        return s == Status.ERR_READONLY || s == Status.ERR_LOCKED || s == Status.ERR_STOPPED;
    }

    private void warnUnflushedPending() {
        if (filters == null)
            return;
        int n = 0;
        for (FilterSlot s : filters.values()) {
            if (s.filter.hasPending())
                n++;
        }
        if (n > 0)
            log.warn("tsdb sink shard {}: close deadline passed with {} pending filtered point(s) unflushed; "
                    + "their records are left unacknowledged for redelivery", index, n);
    }

    private void flushPendingFilterFor(String series) throws InterruptedException {
        if (filters == null)
            return;
        FilterSlot slot = filters.get(series);
        if (slot == null || !slot.filter.hasPending())
            return;
        List<Evicted> flushed = new ArrayList<>(1);
        Point pp = slot.pendingPoint;
        Part hp = slot.heldPart;
        slot.filter.flush((t, v, isNull) -> flushed.add(new Evicted(pp, hp, t)));
        if (slot.budgetCharged && heldBudget != null) {
            heldBudget.release(slot.heldBytes);
            slot.budgetCharged = false;
            slot.heldBytes = 0;
        }
        slot.heldPart = null;
        slot.pendingPoint = null;
        if (!flushed.isEmpty() && writeEvicted(flushed, false, false)) {
            for (Evicted ev : flushed) {
                if (ev.heldPart != null) {
                    try {
                        settler.settled(ev.heldPart);
                    } catch (RuntimeException re) {
                        log.error("tsdb sink shard {}: settling flushed pending record failed: {}", index,
                                re.toString());
                    }
                }
            }
        }
    }

    private void flushPendingFilters(boolean closingFlush) throws InterruptedException {
        if (filters == null || filters.isEmpty())
            return;
        List<Evicted> flushed = new ArrayList<>();
        for (FilterSlot slot : filters.values()) {
            if (!slot.filter.hasPending())
                continue;
            Point pp = slot.pendingPoint;
            Part hp = slot.heldPart;
            slot.filter.flush((t, v, isNull) -> flushed.add(new Evicted(pp, hp, t)));
            if (slot.budgetCharged && heldBudget != null) {
                heldBudget.release(slot.heldBytes);
                slot.budgetCharged = false;
                slot.heldBytes = 0;
            }
            slot.heldPart = null;
            slot.pendingPoint = null;
        }
        if (flushed.isEmpty())
            return;
        if (writeEvicted(flushed, closingFlush, false)) {
            for (Evicted ev : flushed) {
                if (ev.heldPart != null) {
                    try {
                        settler.settled(ev.heldPart);
                    } catch (RuntimeException re) {
                        log.error("tsdb sink shard {}: settling flushed pending record failed: {}", index,
                                re.toString());
                    }
                }
            }
        } else {
            log.warn("tsdb sink shard {}: close deadline passed while flushing {} pending filtered point(s); "
                    + "their records are left unacknowledged for redelivery", index, flushed.size());
        }
    }

    /** Writes evicted/flushed pending points in their own durable batch. Returns true if handled. */
    private boolean writeEvicted(List<Evicted> items, boolean closingFlush, boolean retriedFreshEv)
            throws InterruptedException {
        while (true) {
            if (closingFlush && pastDeadline())
                return false;
            try {
                if (conn == null)
                    conn = factory.connect();
                Map<ValueType, Rows> byType = new HashMap<>();
                for (Evicted ev : items) {
                    if (ev.heldPart != null && ev.heldPart.pending.isPoison())
                        continue;
                    try {
                        SeriesCache.Entry entry = resolveEntry(ev.point.series, ev.point.type);
                        if (ev.point.type != null && ev.point.type != entry.type)
                            throw new PoisonException("series " + Point.brief(ev.point.series) + " is " + entry.type
                                    + ", the record says " + ev.point.type, Status.ERR_INVALID);
                        byType.computeIfAbsent(entry.type, Rows::new)
                                .add(new Resolved(ev.point, entry, ev.ts, convert(ev.point, entry), ev.heldPart));
                    } catch (PoisonException pe) {
                        if (ev.heldPart != null)
                            ev.heldPart.pending.poison(pe.getMessage(), pe.status());
                        else
                            log.warn("tsdb sink shard {}: dropping evicted pending point of {}: {}",
                                    index, Point.brief(ev.point.series), pe.getMessage());
                    }
                }
                if (byType.isEmpty())
                    return true;
                for (Rows r : byType.values())
                    r.send(conn);
                conn.await();
                return true;
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (conn != null && refusesWrites(e)) {
                    conn.closeAndRotate();
                    conn = null;
                } else if (conn != null && !conn.isOpen()) {
                    conn.close();
                    conn = null;
                }
                if (Thread.currentThread().isInterrupted() || (closing && pastDeadline()))
                    return false;
                if (classifier.classify(e) == ErrorClassifier.Kind.PERMANENT) {
                    cache.clear();
                    int status = e instanceof TsdbException ? ((TsdbException) e).status() : Status.ERR_INVALID;
                    if (items.size() == 1) {
                        if (!retriedFreshEv)
                            return writeEvicted(items, closingFlush, true);
                        Evicted ev = items.get(0);
                        if (ev.heldPart != null)
                            ev.heldPart.pending.poison(
                                    DeadLetter.reasonFor(status, "tsdb refused the record: " + e.getMessage()), status);
                        else
                            log.warn("tsdb sink shard {}: dropping refused evicted pending point of {}: {}",
                                    index, Point.brief(ev.point.series), e.getMessage());
                        return true;
                    }
                    int half = items.size() / 2;
                    return writeEvicted(items.subList(0, half), closingFlush, false)
                            && writeEvicted(items.subList(half, items.size()), closingFlush, false);
                }
                long d = backoff.next();
                metrics.retry(d);
                log.warn("tsdb sink shard {}: flushing {} pending filtered point(s) failed, retrying in {} ms: {}",
                        index, items.size(), d, e.toString());
                if (closing)
                    d = Math.min(d, Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
                Thread.sleep(d);
            }
        }
    }

    /**
     * Writes the parts that are not poison and waits for tsdb's acknowledgement (unfiltered path). Parts found to be
     * poison are marked so; the caller settles every part after this returns. Throws for retryable failures.
     *
     * @return rows written
     */
    long write(List<Part> parts) throws Exception {
        if (conn == null)
            conn = factory.connect();
        Map<ValueType, Rows> byType = new HashMap<>();
        List<Part> live = new ArrayList<>();
        long n = 0;
        Map<String, CounterCursor> batchCounters = null;
        for (Part p : parts) {
            if (p.pending.isPoison())
                continue;
            List<Resolved> rs = new ArrayList<>(p.points.size());
            Map<String, CounterCursor> partCounters = null;
            try {
                for (Point pt : p.points) {
                    Resolved r = resolve(pt);
                    if (r.entry.type == ValueType.COUNTER && pt.hasEventId) {
                        CounterCursor prev = batchCounters != null ? batchCounters.get(pt.series) : null;
                        if (prev == null)
                            prev = counterCursors.get(pt.series);
                        if (prev != null && prev.feedId == pt.eventFeedId
                                && Long.compareUnsigned(pt.eventNo, prev.lastEvent) <= 0) {
                            continue; /* already applied this COUNTER event; skip replay duplicate */
                        }
                        if (partCounters == null)
                            partCounters = new HashMap<>();
                        CounterCursor cur = partCounters.get(pt.series);
                        if (cur == null || cur.feedId != pt.eventFeedId
                                || Long.compareUnsigned(pt.eventNo, cur.lastEvent) > 0) {
                            partCounters.put(pt.series, new CounterCursor(pt.eventFeedId, pt.eventNo));
                        }
                    }
                    rs.add(r);
                }
            } catch (PoisonException e) {
                p.pending.poison(e.getMessage(), e.status());
                continue;
            }
            if (partCounters != null) {
                if (batchCounters == null)
                    batchCounters = new HashMap<>();
                batchCounters.putAll(partCounters);
            }
            for (Resolved r : rs)
                byType.computeIfAbsent(r.entry.type, Rows::new).add(r);
            live.add(p);
            n += rs.size();
        }
        if (live.isEmpty())
            return 0;
        if (byType.isEmpty())
            return 0;
        try {
            for (Rows r : byType.values())
                r.send(conn);
            conn.await();
            if (batchCounters != null)
                counterCursors.putAll(batchCounters);
            return n;
        } catch (TsdbException | IllegalArgumentException e) {
            if (classifier.classify(e) != ErrorClassifier.Kind.PERMANENT)
                throw e;
            cache.clear();
            int status = e instanceof TsdbException ? ((TsdbException) e).status() : Status.ERR_INVALID;
            if (live.size() == 1) {
                if (retriedFresh) {
                    retriedFresh = false;
                    live.get(0).pending.poison(
                            DeadLetter.reasonFor(status, "tsdb refused the record: " + e.getMessage()), status);
                    return 0;
                }
                retriedFresh = true;
                try {
                    return write(live);
                } finally {
                    retriedFresh = false;
                }
            }
            int half = live.size() / 2;
            return write(new ArrayList<>(live.subList(0, half)))
                    + write(new ArrayList<>(live.subList(half, live.size())));
        }
    }

    /** Set while a single record is retried once with a fresh cache before it is declared poison. */
    private boolean retriedFresh;

    /** A point with its series resolved and value converted. */
    private static final class Resolved {
        final Point point;
        final SeriesCache.Entry entry;
        final long ts;
        final Object value; /* Double, Float, Long, Boolean, Integer (state code), or null */
        final Part owner;

        Resolved(Point point, SeriesCache.Entry entry, long ts, Object value, Part owner) {
            this.point = point;
            this.entry = entry;
            this.ts = ts;
            this.value = value;
            this.owner = owner;
        }
    }

    /** Volume paths tsdbd refused, to log each once at error level (every dead letter names the path anyway). */
    private final Set<String> missingVolumes = new HashSet<>();

    private SeriesCache.Entry resolveEntry(String seriesName, ValueType requestedType) throws Exception {
        SeriesCache.Entry e = cache.get(seriesName);
        if (e == null) {
            String volume = null;
            try {
                e = conn.lookup(seriesName);
                if (e != null) {
                    if (filterConfig != null && isFloat(e.type))
                        conn.declareFilter(e.id, filterConfig);
                } else {
                    if (!c.autoCreate)
                        throw new PoisonException("series " + Point.brief(seriesName) + " does not exist",
                                Status.ERR_NOTFOUND);
                    volume = c.selection().volumeFor(seriesName);
                    ValueType vt = requestedType != null ? requestedType : defaultType;
                    e = (filterConfig != null && isFloat(vt))
                            ? conn.createFiltered(seriesName, vt, volume, filterConfig)
                            : conn.create(seriesName, vt, volume);
                }
            } catch (TsdbException | IllegalArgumentException x) {
                if (volume != null && x instanceof TsdbException && ((TsdbException) x).status() == Status.ERR_NOTFOUND
                        && classifier.classify(x) == ErrorClassifier.Kind.PERMANENT) {
                    String why = "volume " + Point.clip(volume) + " for series " + Point.brief(seriesName)
                            + " is not known to tsdbd; an operator must add it first (tsdb DIR volume add PATH)";
                    if (missingVolumes.add(volume))
                        log.error("tsdb sink shard {}: {}; messages for series mapped to it are dead-lettered until "
                                + "it is added", index, why);
                    throw new PoisonException(why, Status.ERR_NOTFOUND);
                }
                if (classifier.classify(x) == ErrorClassifier.Kind.PERMANENT)
                    throw new PoisonException("series " + Point.brief(seriesName) + ": " + x.getMessage(),
                            x instanceof TsdbException ? ((TsdbException) x).status() : Status.ERR_INVALID);
                throw x;
            }
            cache.put(seriesName, e);
        }
        return e;
    }

    private Resolved resolve(Point p) throws Exception {
        SeriesCache.Entry e = resolveEntry(p.series, p.type);
        if (p.type != null && p.type != e.type)
            throw new PoisonException("series " + Point.brief(p.series) + " is " + e.type + ", the record says " + p.type,
                    Status.ERR_INVALID);
        return new Resolved(p, e, p.ts, convert(p, e), null);
    }

    private Object convert(Point p, SeriesCache.Entry e) throws Exception {
        Object v = p.value;
        if (v == null)
            return null;
        switch (e.type) {
        case FLOAT64:
            if (v instanceof Number) {
                double d = ((Number) v).doubleValue();
                if (Double.doubleToRawLongBits(d) == NULL_F64_BITS)
                    throw reservedNull(p, e);
                return d;
            }
            break;
        case FLOAT32:
            if (v instanceof Number) {
                double d = ((Number) v).doubleValue();
                float f = (float) d;
                if (Float.isInfinite(f) && !Double.isInfinite(d))
                    throw new PoisonException("value " + Point.clip(v) + " out of float32 range for " + Point.brief(p.series),
                            Status.ERR_INVALID);
                if (Float.floatToRawIntBits(f) == NULL_F32_BITS)
                    throw reservedNull(p, e);
                return f;
            }
            break;
        case INT64:
        case COUNTER:
            Long l = null;
            if (v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte)
                l = ((Number) v).longValue();
            else if (v instanceof BigInteger && ((BigInteger) v).bitLength() < 64)
                l = ((BigInteger) v).longValue();
            else if (v instanceof Double || v instanceof Float || v instanceof BigDecimal) {
                double d = ((Number) v).doubleValue();
                if (d == Math.rint(d) && Math.abs(d) < 9.2e18)
                    l = (long) d;
            }
            if (l != null && l == Long.MIN_VALUE)
                throw reservedNull(p, e);
            if (l != null)
                return l;
            break;
        case BOOL:
            if (v instanceof Boolean)
                return v;
            break;
        case STATE:
            if (v instanceof String) {
                Integer code = cache.state(e, (String) v);
                if (code == null) {
                    try {
                        code = conn.state(e.id, (String) v);
                    } catch (TsdbException | IllegalArgumentException x) {
                        if (classifier.classify(x) == ErrorClassifier.Kind.PERMANENT)
                            throw new PoisonException("state " + Point.clip(v) + " of " + Point.brief(p.series) + ": " + x.getMessage(),
                                    Status.ERR_INVALID);
                        throw x;
                    }
                    cache.putState(e, (String) v, code);
                }
                return code;
            }
            break;
        default:
            break;
        }
        throw new PoisonException("value " + Point.clip(v) + " (" + v.getClass().getSimpleName() + ") does not fit " + Point.brief(p.series)
                + " of type " + e.type, Status.ERR_INVALID);
    }

    /* tsdb stores null as one reserved value per type (TSDB_NULL_* in tsdb.h, Column in client/java) */
    private static final long NULL_F64_BITS = 0x7ff8000000001001L;
    private static final int NULL_F32_BITS = 0x7fc01001;

    private static PoisonException reservedNull(Point p, SeriesCache.Entry e) {
        return new PoisonException("value of " + Point.brief(p.series) + " is the bit pattern tsdb reserves for null in "
                + e.type + " (send null instead)", Status.ERR_INVALID);
    }

    /** The rows of one type of a batch, in arrival order. */
    private static final class Rows {
        final ValueType type;
        final List<Resolved> rows = new ArrayList<>();

        Rows(ValueType type) {
            this.type = type;
        }

        void add(Resolved r) {
            rows.add(r);
        }

        Column buildColumn(long[] tsOut) {
            int n = rows.size();
            BitSet nulls = new BitSet();
            for (int i = 0; i < n; i++) {
                tsOut[i] = rows.get(i).ts;
                if (rows.get(i).value == null)
                    nulls.set(i);
            }
            Column col;
            switch (type) {
            case FLOAT64: {
                double[] a = new double[n];
                for (int i = 0; i < n; i++)
                    a[i] = nulls.get(i) ? 0 : (Double) rows.get(i).value;
                col = Column.ofDoubles(a);
                break;
            }
            case FLOAT32: {
                float[] a = new float[n];
                for (int i = 0; i < n; i++)
                    a[i] = nulls.get(i) ? 0 : (Float) rows.get(i).value;
                col = Column.ofFloats(a);
                break;
            }
            case INT64: {
                long[] a = new long[n];
                for (int i = 0; i < n; i++)
                    a[i] = nulls.get(i) ? 0 : (Long) rows.get(i).value;
                col = Column.ofLongs(a);
                break;
            }
            case COUNTER: {
                long[] a = new long[n];
                for (int i = 0; i < n; i++)
                    a[i] = nulls.get(i) ? 0 : (Long) rows.get(i).value;
                col = Column.ofCounters(a);
                break;
            }
            case BOOL: {
                boolean[] a = new boolean[n];
                for (int i = 0; i < n; i++)
                    a[i] = !nulls.get(i) && (Boolean) rows.get(i).value;
                col = Column.ofBools(a);
                break;
            }
            default: {
                int[] a = new int[n];
                for (int i = 0; i < n; i++)
                    a[i] = nulls.get(i) ? 0 : (Integer) rows.get(i).value;
                col = Column.ofStates(a);
                break;
            }
            }
            if (!nulls.isEmpty())
                col = col.withNulls(nulls);
            return col;
        }

        void send(TsdbConnection conn) throws TsdbException {
            int n = rows.size();
            long[] ids = new long[n];
            long[] ts = new long[n];
            for (int i = 0; i < n; i++)
                ids[i] = rows.get(i).entry.id;
            Column col = buildColumn(ts);
            conn.insertAsync(ids, ts, col, n);
        }
    }
}
