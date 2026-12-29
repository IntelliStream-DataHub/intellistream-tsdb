// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.ValueType;
import java.util.List;

/**
 * A parsed change-feed mirror operation (docs/design-cdc.md §4.7) decoded by {@link PointParser#parseEvent(Object)}.
 * Plain row batches stay on the existing {@link Point} list path with zero extra wrapping.
 */
final class ChangeOp {
    enum Kind {
        DELETE,
        REPLACE_BEGIN,
        REPLACE_ROWS,
        SNAPSHOT_END,
        RETENTION,
        DROP,
        RESYNC
    }

    final Kind kind;
    final String series;
    final ValueType type;
    final List<Point> points;
    final long start;
    final long end;
    final long limitMs;
    final long before;
    final int volume;
    final long event;
    final long groupLast;
    final long feedId;
    final boolean snapshot;

    ChangeOp(Kind kind, String series, ValueType type, List<Point> points, long start, long end, long limitMs,
            long before, int volume, long event, long groupLast, long feedId, boolean snapshot) {
        this.kind = kind;
        this.series = series;
        this.type = type;
        this.points = points;
        this.start = start;
        this.end = end;
        this.limitMs = limitMs;
        this.before = before;
        this.volume = volume;
        this.event = event;
        this.groupLast = groupLast;
        this.feedId = feedId;
        this.snapshot = snapshot;
    }

    long estimatedBytes() {
        long b = 128L + (series != null ? series.length() * 2L : 0L);
        if (points != null)
            for (Point p : points)
                b += p.size();
        return b;
    }

    /** Result of {@link PointParser#parseEvent(Object)}: either normal points or a {@link ChangeOp}. */
    static final class Parsed {
        final List<Point> points;
        final ChangeOp change;

        Parsed(List<Point> points, ChangeOp change) {
            this.points = points;
            this.change = change;
        }
    }
}
