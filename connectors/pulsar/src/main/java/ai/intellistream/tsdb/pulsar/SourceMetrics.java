// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.pulsar.io.core.SourceContext;

/**
 * Counters and gauges of {@link TsdbSource}, reported via {@link SourceContext#recordMetric} under the
 * {@code tsdb_source_} prefix (docs/design-cdc.md §4.8).
 */
public final class SourceMetrics {
    private final SourceContext ctx;
    final AtomicLong events = new AtomicLong();
    final AtomicLong rows = new AtomicLong();
    final AtomicLong bytes = new AtomicLong();
    final AtomicLong inflight = new AtomicLong();
    final AtomicLong reconnects = new AtomicLong();
    final AtomicLong resyncs = new AtomicLong();
    final AtomicLong rightsChanges = new AtomicLong();
    final AtomicLong seenUnchecked = new AtomicLong();

    SourceMetrics(SourceContext ctx) {
        this.ctx = ctx;
    }

    private void record(String name, double v) {
        if (ctx != null)
            ctx.recordMetric("tsdb_source_" + name, v);
    }

    void event(long rowCount, long byteCount, long commitMs) {
        events.incrementAndGet();
        record("events", 1);
        if (rowCount > 0) {
            rows.addAndGet(rowCount);
            record("rows", rowCount);
        }
        if (byteCount > 0) {
            bytes.addAndGet(byteCount);
            record("bytes", byteCount);
        }
        if (commitMs > 0) {
            long lag = Math.max(0L, System.currentTimeMillis() - commitMs);
            record("lag_ms", lag);
        }
    }

    void inflight(long count) {
        inflight.set(count);
        record("inflight", count);
    }

    void lagEvents(long lag) {
        record("lag_events", Math.max(0L, lag));
    }

    void retentionMarginEvents(long margin) {
        record("retention_margin_events", Math.max(0L, margin));
    }

    void reconnect() {
        reconnects.incrementAndGet();
        record("reconnects", 1);
    }

    void resync() {
        resyncs.incrementAndGet();
        record("resyncs", 1);
    }

    void rightsChange() {
        rightsChanges.incrementAndGet();
        record("rights_changes", 1);
    }

    void advanceAgeMs(long ms) {
        record("advance_age_ms", Math.max(0L, ms));
    }

    void seenUnchecked(boolean on) {
        seenUnchecked.set(on ? 1L : 0L);
        record("seen_unchecked", on ? 1.0 : 0.0);
    }

    /** Total events emitted since open. */
    public long events() {
        return events.get();
    }

    /** Total rows emitted since open. */
    public long rows() {
        return rows.get();
    }

    /** Total reconnects since open. */
    public long reconnects() {
        return reconnects.get();
    }

    /** Total resyncs since open. */
    public long resyncs() {
        return resyncs.get();
    }
}
