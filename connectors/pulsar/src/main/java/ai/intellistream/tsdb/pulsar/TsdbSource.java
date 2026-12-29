// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.ConnectOptions;
import ai.intellistream.tsdb.FeedCursor;
import ai.intellistream.tsdb.FeedEvent;
import ai.intellistream.tsdb.FeedInfo;
import ai.intellistream.tsdb.FeedOptions;
import ai.intellistream.tsdb.FeedSlotInfo;
import ai.intellistream.tsdb.FeedSlotSpec;
import ai.intellistream.tsdb.Selector;
import ai.intellistream.tsdb.SeriesInfo;
import ai.intellistream.tsdb.SeriesListPage;
import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.SourceContext;
import org.apache.pulsar.io.core.annotations.Connector;
import org.apache.pulsar.io.core.annotations.IOType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Pulsar IO source (Pulsar 5.0) that streams tsdb's change feed into Pulsar topics using a durable tsdb change-feed
 * slot (docs/design-cdc.md §4).
 *
 * <p><b>Contract.</b> The durable slot is advanced ({@code FEED_ADVANCE}) only after Pulsar acknowledges
 * ({@link Record#ack()}) every record up to that position. On {@link Record#fail()}, {@code FEED_GONE} (when
 * {@code onGone=fail}), or {@code FEED_RESET} (when {@code onReset=fail}), the source stops and throws from
 * {@link #read()} so the runtime restarts or alerts without skipping events.
 */
@Connector(name = "tsdb", type = IOType.SOURCE,
        help = "Streams tsdb change-feed events into Pulsar topics with durable slot tracking",
        configClass = TsdbSourceConfig.class)
public class TsdbSource implements Source<GenericRecord> {
    private TsdbSourceConfig config;
    private SourceMetrics metrics;
    private VolumeTracker tracker;
    private InFlightLimiter limiter;
    private Logger log = LoggerFactory.getLogger(TsdbSource.class);
    private int instanceId;
    private int numInstances = 1;
    private final LinkedBlockingQueue<Record<GenericRecord>> ready = new LinkedBlockingQueue<>();
    private final AtomicReference<Throwable> fatal = new AtomicReference<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final FeedEventRecord.StateNameCache stateCache = new FeedEventRecord.StateNameCache(65_536);
    private volatile TsdbClient activeStreamClient;
    private volatile int[] currentAssignedVols = new int[0];
    private volatile boolean currentSlotAllVolumes;
    private volatile long lastAdvanceMs;
    private Thread readerThread;
    private Thread advancerThread;

    /** Creates a source; Pulsar calls {@link #open} next. */
    public TsdbSource() {
    }

    /**
     * Opens the source, validates {@code ATLEAST_ONCE} guarantees, and starts background feed and slot-advance
     * threads.
     *
     * @param map source configuration ({@link TsdbSourceConfig})
     * @param ctx Pulsar source context (may be null in unit tests)
     */
    @Override
    public void open(Map<String, Object> map, SourceContext ctx) {
        open(TsdbSourceConfig.load(map, ctx), ctx, ctx != null ? ctx.getInstanceId() : 0,
                ctx != null ? Math.max(1, ctx.getNumInstances()) : 1);
    }

    void open(TsdbSourceConfig c, SourceContext ctx, int instanceId, int numInstances) {
        this.config = c;
        this.instanceId = Math.max(0, instanceId);
        this.numInstances = Math.max(1, numInstances);
        if (ctx != null && ctx.getLogger() != null)
            this.log = ctx.getLogger();
        SourceConfig sc = ctx != null ? ctx.getSourceConfig() : null;
        ProcessingGuarantees g = sc != null ? sc.getProcessingGuarantees() : null;
        if (g != null && g != ProcessingGuarantees.ATLEAST_ONCE)
            throw new IllegalArgumentException("the tsdb source runs only with --processing-guarantees ATLEAST_ONCE "
                    + "(the default), not " + g + ": ATLEAST_ONCE keeps the durable slot exact");
        this.metrics = new SourceMetrics(ctx);
        this.tracker = new VolumeTracker();
        this.limiter = new InFlightLimiter(c.maxInFlightRecords, c.maxInFlightBytes);
        this.lastAdvanceMs = System.currentTimeMillis();
        /* High-water topic scan is unavailable when running outside a Pulsar reader capable of time-seek; record metric. */
        this.metrics.seenUnchecked(true);
        this.readerThread = new Thread(this::runReader, "tsdb-source-reader-" + this.instanceId);
        this.readerThread.setDaemon(true);
        this.advancerThread = new Thread(this::runAdvancer, "tsdb-source-advancer-" + this.instanceId);
        this.advancerThread.setDaemon(true);
        this.readerThread.start();
        this.advancerThread.start();
        log.info("tsdb source: instance {}/{} slot {} hosts {} topic {} format {}",
                this.instanceId, this.numInstances, c.slot, c.hosts, c.topic, c.format);
    }

    /**
     * Returns the next change-feed record, blocking until one is available or throwing if a fatal error occurred.
     *
     * @return the next record, or {@code null} after {@link #close()}
     * @throws Exception on fatal stream, slot, or broker failure
     */
    @Override
    public Record<GenericRecord> read() throws Exception {
        while (true) {
            Throwable f = fatal.get();
            if (f != null) {
                if (f instanceof Exception ex)
                    throw ex;
                throw new RuntimeException(f);
            }
            if (closed.get() && ready.isEmpty())
                return null;
            Record<GenericRecord> rec = ready.poll(100, TimeUnit.MILLISECONDS);
            if (rec != null)
                return rec;
        }
    }

    /** Closes the source, cancels the active stream, and sends one best-effort final {@code FEED_ADVANCE}. */
    @Override
    public void close() throws Exception {
        if (!closed.compareAndSet(false, true))
            return;
        limiter.shutdown();
        TsdbClient sc = activeStreamClient;
        if (sc != null) {
            try {
                sc.close();
            } catch (Exception ignored) {
            }
        }
        if (readerThread != null)
            readerThread.interrupt();
        if (advancerThread != null)
            advancerThread.interrupt();
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.closeTimeoutMs);
        joinUntil(readerThread, end);
        joinUntil(advancerThread, end);
        try {
            flushAdvancesOnce();
        } catch (Exception ignored) {
        }
    }

    SourceMetrics metrics() {
        return metrics;
    }

    private void runReader() {
        Backoff backoff = new Backoff(config.retryInitialMs, config.retryMaxMs, config.retryJitter);
        boolean[] hadStream = {false};
        while (!closed.get() && fatal.get() == null) {
            try {
                streamOnce(backoff, hadStream);
            } catch (InterruptedException e) {
                if (closed.get())
                    break;
            } catch (FatalSourceException e) {
                failFatal(e);
                break;
            } catch (Exception e) {
                if (closed.get() || fatal.get() != null)
                    break;
                if (e instanceof TsdbException te && te.status() == Status.ERR_AUTH) {
                    failFatal(new FatalSourceException("tsdb source authentication failed: " + te.getMessage(), te));
                    break;
                }
                if (e instanceof TsdbException te && te.status() == Status.ERR_DENIED) {
                    metrics.rightsChange();
                    if ("fail".equals(config.onRightsChange)) {
                        failFatal(new FatalSourceException("tsdb source authorization denied (onRightsChange=fail): "
                                + te.getMessage(), te));
                        break;
                    }
                    log.warn("tsdb source: authorization denied (onRightsChange={}), retrying: {}",
                            config.onRightsChange, te.getMessage());
                }
                long d = backoff.next();
                log.warn("tsdb source: stream interrupted, retrying in {} ms: {}", d, e.toString());
                try {
                    Thread.sleep(d);
                } catch (InterruptedException ie) {
                    if (closed.get())
                        break;
                }
            }
        }
    }

    private record SlotCoverage(boolean allVolumes, Set<Integer> explicitVolumes, FeedSlotInfo existing) {
    }

    private boolean allowsResyncResume() {
        return "resync".equals(config.onGone) || "resync".equals(config.onReset)
                || "resync".equals(config.onRightsChange);
    }

    private void streamOnce(Backoff backoff, boolean[] hadStream) throws Exception {
        int[] assignedVols;
        SlotCoverage cov;
        Set<Integer> resyncVols = new HashSet<>();
        try (TsdbClient ctrl = connectTo(config.slotEndpoints(), config.connectOptions())) {
            List<FeedInfo> infos = ctrl.feedInfo();
            cov = ensureSlotCoverage(ctrl);
            assignedVols = selectVolumes(infos, cov);
            currentAssignedVols = assignedVols;
            currentSlotAllVolumes = cov.allVolumes();
            checkSlotResyncing(cov.existing(), assignedVols, resyncVols);
            updateLagMetrics(infos, assignedVols);
        }

        if (assignedVols.length == 0) {
            /* Idle instance when --parallelism exceeds feed-enabled volumes (or no covered volume has feed enabled yet):
             * never subscribe with nvolumes=0 (which would duplicate every volume); poll without counting reconnects. */
            backoff.reset();
            Thread.sleep(Math.min(5000L, Math.max(500L, config.advanceMs)));
            return;
        }

        if (hadStream[0])
            metrics.reconnect();
        hadStream[0] = true;

        if (!resyncVols.isEmpty()) {
            for (int v : resyncVols)
                performResync(v);
        }

        try (TsdbClient stream = connectTo(config.endpoints(), config.streamConnectOptions());
                TsdbClient meta = connectTo(config.endpoints(), config.connectOptions())) {
            activeStreamClient = stream;
            FeedOptions opts = FeedOptions.defaults();
            /* When numInstances == 1 on an ALL_VOLUMES slot, omit opts.volumes so tsdb_feed_open_slot keeps
             * f->all_volumes=true and automatically streams newly added volumes without a reconnect. */
            if (!(numInstances == 1 && cov.allVolumes()))
                opts = opts.volumes(assignedVols);
            Selector[] sels = config.serverSelectors();
            if (sels.length > 0)
                opts = opts.select(sels);
            List<FeedCursor> recon = tracker.reconnectCursors();
            if (!recon.isEmpty()) {
                Set<Integer> mine = new HashSet<>();
                for (int v : assignedVols)
                    mine.add(v);
                List<FeedCursor> filteredRecon = new ArrayList<>();
                for (FeedCursor rc : recon)
                    if (mine.contains(rc.volume()))
                        filteredRecon.add(rc);
                if (!filteredRecon.isEmpty())
                    opts = opts.cursors(filteredRecon);
            }
            if (config.replicaOk)
                opts = opts.replicaOk(true);

            AtomicReference<Integer> goneVol = new AtomicReference<>();
            AtomicReference<Integer> resyncingVol = new AtomicReference<>();
            AtomicReference<Integer> resetVol = new AtomicReference<>();
            AtomicReference<Integer> deniedVol = new AtomicReference<>();
            AtomicReference<Exception> cbErr = new AtomicReference<>();

            backoff.reset();
            stream.feedSlot(config.slot, opts, ev -> {
                if (closed.get() || fatal.get() != null)
                    return false;
                try {
                    return handleEvent(ev, meta, goneVol, resyncingVol, resetVol, deniedVol);
                } catch (Exception ex) {
                    cbErr.set(ex);
                    return false;
                }
            });
            activeStreamClient = null;
            if (cbErr.get() != null)
                throw cbErr.get();
            if (goneVol.get() != null) {
                int v = goneVol.get();
                if ("resync".equals(config.onGone)) {
                    performResync(v);
                } else {
                    throw new FatalSourceException("volume " + v + " returned FEED_GONE (onGone=fail)", null);
                }
            } else if (resyncingVol.get() != null) {
                int v = resyncingVol.get();
                if (allowsResyncResume()) {
                    performResync(v);
                } else {
                    throw new FatalSourceException("volume " + v + " slot is RESYNCING (no resync policy enabled)", null);
                }
            } else if (resetVol.get() != null) {
                int v = resetVol.get();
                if ("resync".equals(config.onReset)) {
                    performResync(v);
                } else {
                    throw new FatalSourceException("volume " + v + " returned FEED_RESET (onReset=fail)", null);
                }
            } else if (deniedVol.get() != null) {
                int v = deniedVol.get();
                metrics.rightsChange();
                if ("resync".equals(config.onRightsChange)) {
                    performResync(v);
                } else if ("ignore".equals(config.onRightsChange)) {
                    log.warn("tsdb source: volume {} ended with ERR_DENIED (onRightsChange=ignore); reconnecting", v);
                } else {
                    throw new FatalSourceException("volume " + v + " ended with ERR_DENIED (onRightsChange=fail)", null);
                }
            }
        } finally {
            activeStreamClient = null;
        }
    }

    private boolean handleEvent(FeedEvent ev, TsdbClient meta, AtomicReference<Integer> goneVol,
            AtomicReference<Integer> resyncingVol, AtomicReference<Integer> resetVol,
            AtomicReference<Integer> deniedVol) throws Exception {
        if (ev.kind() == FeedEvent.Kind.POSITION) {
            if ((ev.slotFlags() & FeedEvent.EV_SLOT_RESYNCING) != 0) {
                resyncingVol.set(ev.cursor().volume());
                return false;
            }
            /* Only advance receivedPos/ackableCursor on group boundaries so a crash/reconnect never resumes mid-group. */
            if (ev.completesGroup())
                tracker.posReceived(ev.cursor());
            return !closed.get();
        }
        if (ev.kind() == FeedEvent.Kind.END) {
            int st = ev.status();
            int vol = ev.cursor().volume();
            if (st == Status.ERR_FEED_GONE || (ev.slotFlags() & (FeedEvent.END_SLOT_INVALID | FeedEvent.END_SLOT_MISSING)) != 0) {
                goneVol.set(vol);
                return false;
            }
            if (st == Status.ERR_FEED_RESET) {
                resetVol.set(vol);
                return false;
            }
            if (st == Status.ERR_DENIED) {
                deniedVol.set(vol);
                return false;
            }
            if (st == Status.ERR_MOVED || st == Status.ERR_UNAVAILABLE || st == Status.ERR_STOPPED)
                return false; /* reconnect */
            throw new TsdbException(st, "feed volume " + vol + " ended with status " + st, null);
        }
        if (ev.kind() == FeedEvent.Kind.ROWS || ev.kind() == FeedEvent.Kind.DELETE
                || (ev.kind() == FeedEvent.Kind.RETENTION && ev.name() != null)) {
            if (!config.matchesSeries(ev.name())) {
                if (ev.completesGroup())
                    tracker.eventSeen(ev.cursor());
                return true;
            }
        }
        List<FeedEventRecord.EventData> chunks = FeedEventRecord.fromFeedEvent(ev, meta, stateCache);
        boolean groupEnd = ev.completesGroup();
        for (int i = 0; i < chunks.size(); i++) {
            boolean lastChunk = (i == chunks.size() - 1);
            /* Advance durable slot only at the final chunk of a completed write group so a crash mid-replace
             * replays from REPLACE_BEGIN rather than duplicating/splitting mid-group rows. */
            emitEventData(chunks.get(i), ev.cursor(), lastChunk && groupEnd, null);
        }
        return !closed.get() && fatal.get() == null;
    }

    private void emitEventData(FeedEventRecord.EventData d, FeedCursor cursorForTracker, boolean advanceOnAck,
            Runnable onSettle) throws InterruptedException {
        long estBytes = d.estimatedBytes();
        if (!limiter.acquire(estBytes))
            return;
        VolumeTracker.Entry trackEntry = cursorForTracker != null
                ? tracker.recordSent(cursorForTracker, estBytes, advanceOnAck)
                : null;
        metrics.inflight(tracker.totalInflight());
        String destTopic = d.series != null ? config.topicFor(d.series) : config.topic;
        FeedEventRecord rec = FeedEventRecord.build(d, config.isAvro(), destTopic, () -> {
            limiter.release(estBytes);
            if (trackEntry != null)
                metrics.inflight(tracker.recordAcked(trackEntry));
            if (onSettle != null)
                onSettle.run();
        }, reason -> {
            limiter.release(estBytes);
            if (onSettle != null)
                onSettle.run();
            failFatal(new FatalSourceException(reason, null));
        });
        metrics.event(rec.rowCount, estBytes, rec.commitMs);
        ready.put(rec);
    }

    /**
     * F20 resync sequence (docs/design-cdc.md §2.6, §4.2):
     * 1) RESET slot for {@code volume} alone to get new head H and feedId;
     * 2) emit {@code resync} message;
     * 3) stream a {@code snapshot} group (begin + chunks + closing sentinel) for every selected series in the volume at
     *    H, bounded by {@link #limiter} so heap stays O(maxInFlightBytes);
     * 4) wait for Pulsar to ack every snapshot message;
     * 5) send {@code FEED_ADVANCE(..., TSDB_FEED_SLOT_RESYNCED)} and reset tracker to H.
     */
    private void performResync(int volume) throws Exception {
        metrics.resync();
        log.warn("tsdb source: starting resync for slot {} volume {}", config.slot, volume);
        /* Suspend advancer for this volume and clear cached state names BEFORE sending RESET so concurrent
         * advancerThread ticks never send pre-resync cursors (stalling sibling volumes) or clobber lastAdvanced. */
        tracker.beginResync(volume);
        stateCache.clear();
        FeedCursor head = null;
        try (TsdbClient ctrl = connectTo(config.slotEndpoints(), config.connectOptions())) {
            FeedSlotSpec spec = new FeedSlotSpec(config.slot, null, new int[] {volume}, 0, 0);
            List<FeedCursor> heads = ctrl.feedSlotCreate(spec, FeedSlotSpec.RESET);
            for (FeedCursor hc : heads) {
                if (hc.volume() == volume) {
                    head = hc;
                    break;
                }
            }
        }
        if (head == null)
            throw new FatalSourceException("slot RESET returned no cursor for volume " + volume, null);

        long nowMs = System.currentTimeMillis();
        AtomicInteger pendingAcks = new AtomicInteger(1); /* 1 = producer's own permit, dropped after loop */
        CountDownLatch allDone = new CountDownLatch(1);
        Runnable settleOne = () -> {
            if (pendingAcks.decrementAndGet() == 0)
                allDone.countDown();
        };
        FeedCursor finalHead = head;

        pendingAcks.incrementAndGet();
        emitEventData(FeedEventRecord.resyncEvent(volume, head.event(), head.feedId(), nowMs), null, false, settleOne);

        /* Snapshot from slotEndpoints (the writer where RESET obtained head H), never a potentially lagging follower. */
        try (TsdbClient q = connectTo(config.slotEndpoints(), config.connectOptions());
                TsdbClient meta = connectTo(config.slotEndpoints(), config.connectOptions())) {
            long cursor = 0;
            while (!closed.get() && fatal.get() == null) {
                SeriesListPage page = q.seriesList("", 4096, cursor);
                for (SeriesInfo si : page.series()) {
                    if (closed.get() || fatal.get() != null)
                        break;
                    int svol = (int) ((si.id() >>> 32) - 1L);
                    if (svol != volume)
                        continue;
                    if (!config.matchesSeries(si.name()))
                        continue;
                    long snapEv = finalHead.event();
                    if (si.type() == ai.intellistream.tsdb.ValueType.COUNTER) {
                        /* For COUNTER series, read the volume's current lastEvent before queryValues: if no write lands
                         * concurrently, snapEv == postEv tells the mirror sink the exact event cut already included in
                         * the snapshot sum so events in (H, postEv] are not double-counted when live streaming resumes. */
                        long preEv = volumeLastEvent(meta, volume, snapEv);
                        pendingAcks.incrementAndGet();
                        emitEventData(FeedEventRecord.snapshotBegin(si.name(), si.type(), volume, preEv,
                                finalHead.feedId(), nowMs), null, false, settleOne);
                        AtomicReference<Exception> streamErr = new AtomicReference<>();
                        q.queryValues(si.id(), Long.MIN_VALUE, Long.MAX_VALUE, (ts, col, n) -> {
                            if (closed.get() || fatal.get() != null)
                                return false;
                            try {
                                for (int off = 0; off < n; off += FeedEventRecord.MAX_CHUNK_ROWS) {
                                    if (closed.get() || fatal.get() != null)
                                        return false;
                                    int end = Math.min(n, off + FeedEventRecord.MAX_CHUNK_ROWS);
                                    FeedEventRecord.EventData chunk = FeedEventRecord.snapshotRowsChunk(si.name(),
                                            si.id(), si.type(), ts, col, off, end, volume, preEv, finalHead.feedId(),
                                            nowMs, meta, stateCache);
                                    pendingAcks.incrementAndGet();
                                    emitEventData(chunk, null, false, settleOne);
                                }
                                return true;
                            } catch (Exception ex) {
                                streamErr.set(ex);
                                return false;
                            }
                        });
                        if (streamErr.get() != null)
                            throw streamErr.get();
                        if (closed.get() || fatal.get() != null)
                            break;
                        long postEv = volumeLastEvent(meta, volume, preEv);
                        long cutEv = (postEv == preEv) ? preEv : finalHead.event();
                        pendingAcks.incrementAndGet();
                        emitEventData(FeedEventRecord.snapshotEnd(si.name(), si.type(), volume, cutEv,
                                finalHead.feedId(), nowMs), null, false, settleOne);
                        continue;
                    }
                    pendingAcks.incrementAndGet();
                    emitEventData(FeedEventRecord.snapshotBegin(si.name(), si.type(), volume, snapEv,
                            finalHead.feedId(), nowMs), null, false, settleOne);
                    AtomicReference<Exception> streamErr = new AtomicReference<>();
                    q.queryValues(si.id(), Long.MIN_VALUE, Long.MAX_VALUE, (ts, col, n) -> {
                        if (closed.get() || fatal.get() != null)
                            return false;
                        try {
                            for (int off = 0; off < n; off += FeedEventRecord.MAX_CHUNK_ROWS) {
                                if (closed.get() || fatal.get() != null)
                                    return false;
                                int end = Math.min(n, off + FeedEventRecord.MAX_CHUNK_ROWS);
                                FeedEventRecord.EventData chunk = FeedEventRecord.snapshotRowsChunk(si.name(), si.id(),
                                        si.type(), ts, col, off, end, volume, finalHead.event(), finalHead.feedId(),
                                        nowMs, meta, stateCache);
                                pendingAcks.incrementAndGet();
                                emitEventData(chunk, null, false, settleOne);
                            }
                            return true;
                        } catch (Exception ex) {
                            streamErr.set(ex);
                            return false;
                        }
                    });
                    if (streamErr.get() != null)
                        throw streamErr.get();
                    if (closed.get() || fatal.get() != null)
                        break;
                    pendingAcks.incrementAndGet();
                    emitEventData(FeedEventRecord.snapshotEnd(si.name(), si.type(), volume, finalHead.event(),
                            finalHead.feedId(), nowMs), null, false, settleOne);
                }
                if (page.nextCursor() == 0)
                    break;
                cursor = page.nextCursor();
            }
        }

        /* Release producer's own permit and await all emitted snapshot records. */
        settleOne.run();
        while (!allDone.await(100, TimeUnit.MILLISECONDS)) {
            if (closed.get() || fatal.get() != null)
                return;
        }
        if (closed.get() || fatal.get() != null)
            return;

        try (TsdbClient ctrl = connectTo(config.slotEndpoints(), config.connectOptions())) {
            ctrl.feedAdvance(config.slot, List.of(head), FeedSlotSpec.RESYNCED);
        }
        tracker.resetVolume(head);
        log.info("tsdb source: resync completed for slot {} volume {} at head event {}",
                config.slot, volume, head.event());
    }

    private int[] selectVolumes(List<FeedInfo> infos, SlotCoverage cov) {
        List<Integer> list = new ArrayList<>();
        for (FeedInfo fi : infos) {
            if (!fi.on())
                continue;
            if (!cov.allVolumes() && !cov.explicitVolumes().contains(fi.volume()))
                continue;
            if (numInstances <= 1 || Math.floorMod(fi.volume(), numInstances) == instanceId)
                list.add(fi.volume());
        }
        int[] out = new int[list.size()];
        for (int i = 0; i < list.size(); i++)
            out[i] = list.get(i);
        return out;
    }

    private SlotCoverage ensureSlotCoverage(TsdbClient ctrl) throws TsdbException {
        List<FeedSlotInfo> slots = ctrl.feedSlotList();
        FeedSlotInfo existing = null;
        for (FeedSlotInfo s : slots) {
            if (config.slot.equals(s.name())) {
                existing = s;
                break;
            }
        }
        if (existing == null) {
            if (!config.createSlot)
                throw new FatalSourceException("slot " + config.slot + " does not exist and createSlot=false", null);
            /* Always create the shared slot with ALL_VOLUMES so every --parallelism N instance submits the exact same
             * idempotent spec and covers volumes added later. */
            int flags = FeedSlotSpec.ALL_VOLUMES;
            if ("oldest".equals(config.start))
                flags |= FeedSlotSpec.FROM_OLDEST;
            FeedSlotSpec spec = new FeedSlotSpec(config.slot, null, null, 0, 0);
            ctrl.feedSlotCreate(spec, flags);
            return new SlotCoverage(true, Set.of(), null);
        }
        boolean all = (existing.flags() & FeedSlotSpec.ALL_VOLUMES) != 0;
        Set<Integer> explicit = new HashSet<>();
        if (!all) {
            for (FeedSlotInfo.VolInfo v : existing.volumes())
                explicit.add(v.volume());
        }
        return new SlotCoverage(all, explicit, existing);
    }

    private static long volumeLastEvent(TsdbClient c, int volume, long fallback) {
        try {
            for (FeedInfo fi : c.feedInfo())
                if (fi.volume() == volume && fi.on())
                    return fi.lastEvent();
        } catch (Exception ignored) {
        }
        return fallback;
    }

    private void checkSlotResyncing(FeedSlotInfo existing, int[] assignedVols, Set<Integer> resyncVols) {
        if (existing == null || assignedVols.length == 0)
            return;
        Set<Integer> mine = new HashSet<>();
        for (int v : assignedVols)
            mine.add(v);
        for (FeedSlotInfo.VolInfo v : existing.volumes()) {
            if (!mine.contains(v.volume()))
                continue;
            if (v.state() == FeedSlotInfo.STATE_INVALID) {
                if ("resync".equals(config.onGone))
                    resyncVols.add(v.volume());
                else
                    throw new FatalSourceException("slot " + config.slot + " volume " + v.volume()
                            + " is INVALID (onGone=fail)", null);
            } else if (v.state() == FeedSlotInfo.STATE_RESYNCING) {
                if (allowsResyncResume())
                    resyncVols.add(v.volume());
                else
                    throw new FatalSourceException("slot " + config.slot + " volume " + v.volume()
                            + " is RESYNCING (no resync policy enabled)", null);
            }
        }
    }

    private void updateLagMetrics(List<FeedInfo> infos, int[] assignedVols) {
        if (assignedVols == null || assignedVols.length == 0)
            return;
        Set<Integer> mine = new HashSet<>();
        for (int v : assignedVols)
            mine.add(v);
        long maxLag = 0;
        long minMargin = Long.MAX_VALUE;
        boolean haveMargin = false;
        for (FeedInfo fi : infos) {
            if (!fi.on() || !mine.contains(fi.volume()))
                continue;
            long pos = tracker.receivedEvent(fi.volume());
            if (pos < 0)
                continue;
            long head = fi.lastEvent();
            long lag = Long.compareUnsigned(head, pos) > 0 ? head - pos : 0;
            if (lag > maxLag)
                maxLag = lag;
            long oldest = fi.floorEvent();
            long margin = Long.compareUnsigned(pos, oldest) >= 0 ? pos - oldest : 0;
            if (margin < minMargin) {
                minMargin = margin;
                haveMargin = true;
            }
        }
        metrics.lagEvents(maxLag);
        if (haveMargin)
            metrics.retentionMarginEvents(minMargin);
    }

    private void runAdvancer() {
        while (!closed.get() && fatal.get() == null) {
            try {
                Thread.sleep(config.advanceMs);
                flushAdvancesOnce();
            } catch (InterruptedException e) {
                if (closed.get())
                    break;
            } catch (Exception e) {
                if (!closed.get())
                    log.warn("tsdb source: slot advance failed (will retry): {}", e.toString());
            }
        }
    }

    private void flushAdvancesOnce() throws TsdbException {
        VolumeTracker.AdvanceBatch batch = tracker.pendingAdvanceBatch();
        metrics.advanceAgeMs(System.currentTimeMillis() - lastAdvanceMs);
        boolean checkNewVols = numInstances > 1 && currentSlotAllVolumes && activeStreamClient != null;
        if (batch.isEmpty() && !checkNewVols)
            return;
        try (TsdbClient ctrl = connectTo(config.slotEndpoints(), config.connectOptions())) {
            if (!batch.isEmpty()) {
                List<FeedCursor> due = batch.cursors();
                List<FeedCursor> ok = new ArrayList<>(due.size());
                try {
                    ctrl.feedAdvance(config.slot, due, 0);
                    ok.addAll(due);
                } catch (TsdbException te) {
                    if (due.size() > 1 && (te.status() == Status.ERR_FEED_RESET || te.status() == Status.ERR_FEED_GONE)) {
                        /* One volume reset/gone must not stall healthy sibling volumes' slot advances. */
                        for (FeedCursor cur : due) {
                            try {
                                ctrl.feedAdvance(config.slot, List.of(cur), 0);
                                ok.add(cur);
                            } catch (TsdbException ignored) {
                            }
                        }
                    } else {
                        throw te;
                    }
                }
                if (!ok.isEmpty()) {
                    tracker.markAdvanced(batch, ok);
                    lastAdvanceMs = System.currentTimeMillis();
                    metrics.advanceAgeMs(0);
                }
            }
            try {
                List<FeedInfo> infos = ctrl.feedInfo();
                updateLagMetrics(infos, currentAssignedVols);
                if (checkNewVols) {
                    int[] latest = selectVolumes(infos, new SlotCoverage(true, Set.of(), null));
                    if (!java.util.Arrays.equals(latest, currentAssignedVols)) {
                        TsdbClient sc = activeStreamClient;
                        if (sc != null) {
                            try {
                                sc.close();
                            } catch (Exception ignored) {
                            }
                        }
                    }
                }
            } catch (Exception ignored) {
            }
        }
    }

    private TsdbClient connectTo(List<Map.Entry<String, Integer>> endpoints, ConnectOptions opts) throws TsdbException {
        TsdbException last = null;
        for (Map.Entry<String, Integer> ep : endpoints) {
            try {
                return TsdbClient.connect(ep.getKey(), ep.getValue(), opts);
            } catch (TsdbException e) {
                if (last == null || last.status() != Status.ERR_AUTH)
                    last = e;
            }
        }
        throw last != null ? last : new TsdbException(Status.ERR_IO, "no endpoints", null);
    }

    private void failFatal(Throwable t) {
        if (fatal.compareAndSet(null, t)) {
            log.error("tsdb source: fatal error: {}", t.toString());
            TsdbClient sc = activeStreamClient;
            if (sc != null) {
                try {
                    sc.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private static void joinUntil(Thread t, long deadlineNanos) {
        if (t == null)
            return;
        long leftMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
        try {
            t.join(leftMs);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class FatalSourceException extends RuntimeException {
        FatalSourceException(String msg, Throwable cause) {
            super(msg, cause);
        }
    }
}
