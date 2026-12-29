// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.FeedCursor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-volume cursor and in-flight acknowledgement bookkeeping for {@link TsdbSource}.
 *
 * <p>Guarantees that the durable slot cursor never advances past an unacknowledged Pulsar record, even when Pulsar
 * acknowledges records out of order across topics or keys.
 */
final class VolumeTracker {
    static final class Entry {
        final int volume;
        final FeedCursor cursor;
        final long bytes;
        final boolean advanceOnAck;
        boolean acked;

        Entry(int volume, FeedCursor cursor, long bytes, boolean advanceOnAck) {
            this.volume = volume;
            this.cursor = cursor;
            this.bytes = bytes;
            this.advanceOnAck = advanceOnAck;
        }
    }

    private static final class PosMark {
        final FeedCursor cursor;
        final long seq;

        PosMark(FeedCursor cursor, long seq) {
            this.cursor = cursor;
            this.seq = seq;
        }
    }

    /** Snapshot of cursors due for {@code FEED_ADVANCE} together with each volume's reset generation. */
    record AdvanceBatch(List<FeedCursor> cursors, Map<Integer, Long> gens) {
        boolean isEmpty() {
            return cursors.isEmpty();
        }
    }

    private static final class VolState {
        final Deque<Entry> inflight = new ArrayDeque<>();
        final Deque<Long> entrySeqs = new ArrayDeque<>();
        final Deque<PosMark> posMarks = new ArrayDeque<>();
        long nextSeq = 1;
        long ackedSeq = 0;
        long resetGen = 0;
        boolean resyncing = false;
        FeedCursor receivedPos;
        FeedCursor ackableCursor;
        FeedCursor lastAdvanced;
        long seenEvent;
    }

    private final Map<Integer, VolState> vols = new HashMap<>();
    private long totalInflight;

    synchronized Entry recordSent(FeedCursor cursor, long bytes) {
        return recordSent(cursor, bytes, true);
    }

    /**
     * Records a chunk emitted for {@code cursor}. For multi-chunk events, pass {@code advanceOnAck = false} on all
     * chunks except the last so the durable slot never advances past an unacknowledged tail chunk.
     */
    synchronized Entry recordSent(FeedCursor cursor, long bytes, boolean advanceOnAck) {
        VolState s = vols.computeIfAbsent(cursor.volume(), k -> new VolState());
        Entry e = new Entry(cursor.volume(), cursor, bytes, advanceOnAck);
        long seq = s.nextSeq++;
        s.inflight.addLast(e);
        s.entrySeqs.addLast(seq);
        if (advanceOnAck)
            advanceReceived(s, cursor);
        if (Long.compareUnsigned(cursor.event(), s.seenEvent) > 0)
            s.seenEvent = cursor.event();
        totalInflight++;
        return e;
    }

    /** Records an event skipped by client-side filtering so reconnect never rewinds behind it. */
    synchronized void eventSeen(FeedCursor cursor) {
        if (cursor == null || cursor.feedId() == 0)
            return;
        VolState s = vols.computeIfAbsent(cursor.volume(), k -> new VolState());
        advanceReceived(s, cursor);
        if (Long.compareUnsigned(cursor.event(), s.seenEvent) > 0)
            s.seenEvent = cursor.event();
    }

    synchronized void posReceived(FeedCursor pos) {
        VolState s = vols.computeIfAbsent(pos.volume(), k -> new VolState());
        advanceReceived(s, pos);
        long seq = s.nextSeq - 1;
        if (s.inflight.isEmpty()) {
            advanceAckable(s, pos);
        } else {
            s.posMarks.addLast(new PosMark(pos, seq));
        }
    }

    synchronized long recordAcked(Entry e) {
        if (e.acked)
            return totalInflight;
        e.acked = true;
        totalInflight = Math.max(0L, totalInflight - 1);
        VolState s = vols.get(e.volume);
        if (s == null)
            return totalInflight;
        while (!s.inflight.isEmpty() && s.inflight.peekFirst().acked) {
            Entry head = s.inflight.removeFirst();
            s.ackedSeq = s.entrySeqs.removeFirst();
            if (head.advanceOnAck && head.cursor.feedId() != 0)
                advanceAckable(s, head.cursor);
        }
        while (!s.posMarks.isEmpty() && s.posMarks.peekFirst().seq <= s.ackedSeq) {
            PosMark pm = s.posMarks.removeFirst();
            advanceAckable(s, pm.cursor);
        }
        return totalInflight;
    }

    /** Returns cursors whose acked position has moved past the last sent {@code FEED_ADVANCE}. */
    synchronized List<FeedCursor> pendingAdvances() {
        return pendingAdvanceBatch().cursors();
    }

    synchronized AdvanceBatch pendingAdvanceBatch() {
        List<FeedCursor> out = new ArrayList<>();
        Map<Integer, Long> gens = new HashMap<>();
        for (Map.Entry<Integer, VolState> me : vols.entrySet()) {
            VolState s = me.getValue();
            if (s.resyncing || s.ackableCursor == null || s.ackableCursor.feedId() == 0)
                continue;
            if (s.lastAdvanced == null || s.lastAdvanced.feedId() != s.ackableCursor.feedId()
                    || Long.compareUnsigned(s.ackableCursor.event(), s.lastAdvanced.event()) > 0) {
                out.add(s.ackableCursor);
                gens.put(me.getKey(), s.resetGen);
            }
        }
        return new AdvanceBatch(out, gens);
    }

    synchronized void markAdvanced(List<FeedCursor> sent) {
        for (FeedCursor c : sent) {
            VolState s = vols.get(c.volume());
            if (s != null && !s.resyncing && (s.lastAdvanced == null || s.lastAdvanced.feedId() != c.feedId()
                    || Long.compareUnsigned(c.event(), s.lastAdvanced.event()) > 0)) {
                s.lastAdvanced = c;
            }
        }
    }

    synchronized void markAdvanced(AdvanceBatch batch, List<FeedCursor> succeeded) {
        for (FeedCursor c : succeeded) {
            VolState s = vols.get(c.volume());
            Long gen = batch.gens().get(c.volume());
            if (s == null || s.resyncing || gen == null || s.resetGen != gen.longValue())
                continue;
            if (s.lastAdvanced == null || s.lastAdvanced.feedId() != c.feedId()
                    || Long.compareUnsigned(c.event(), s.lastAdvanced.event()) > 0) {
                s.lastAdvanced = c;
            }
        }
    }

    /**
     * Suspends slot advances for {@code volume} and clears pre-resync in-flight entries BEFORE sending {@code RESET},
     * so concurrent {@code advancerThread} ticks never send stale pre-resync cursors or stall sibling volumes.
     */
    synchronized void beginResync(int volume) {
        VolState s = vols.computeIfAbsent(volume, k -> new VolState());
        for (Entry e : s.inflight) {
            if (!e.acked) {
                e.acked = true;
                totalInflight = Math.max(0L, totalInflight - 1);
            }
        }
        s.inflight.clear();
        s.entrySeqs.clear();
        s.posMarks.clear();
        s.resyncing = true;
        s.resetGen++;
        s.receivedPos = null;
        s.ackableCursor = null;
    }

    /** Resets tracking state for a volume after a resync to {@code head}. */
    synchronized void resetVolume(FeedCursor head) {
        VolState s = vols.computeIfAbsent(head.volume(), k -> new VolState());
        for (Entry e : s.inflight) {
            if (!e.acked) {
                e.acked = true;
                totalInflight = Math.max(0L, totalInflight - 1);
            }
        }
        s.inflight.clear();
        s.entrySeqs.clear();
        s.posMarks.clear();
        s.resyncing = false;
        s.resetGen++;
        s.receivedPos = head;
        s.ackableCursor = head;
        s.lastAdvanced = head;
        s.seenEvent = head.event();
    }

    /** Returns in-memory received positions for seamless reconnect (never behind {@code ackableCursor}). */
    synchronized List<FeedCursor> reconnectCursors() {
        List<FeedCursor> out = new ArrayList<>();
        for (VolState s : vols.values()) {
            FeedCursor c = newerOf(s.receivedPos, newerOf(s.ackableCursor, s.lastAdvanced));
            if (c != null && c.feedId() != 0)
                out.add(c);
        }
        return out;
    }

    synchronized long receivedEvent(int volume) {
        VolState s = vols.get(volume);
        if (s == null)
            return -1L;
        FeedCursor c = newerOf(s.receivedPos, s.ackableCursor);
        return c != null ? c.event() : -1L;
    }

    synchronized long totalInflight() {
        return totalInflight;
    }

    private static FeedCursor newerOf(FeedCursor a, FeedCursor b) {
        if (a == null || a.feedId() == 0)
            return b;
        if (b == null || b.feedId() == 0)
            return a;
        if (a.feedId() != b.feedId())
            return a;
        return Long.compareUnsigned(a.event(), b.event()) >= 0 ? a : b;
    }

    private static void advanceReceived(VolState s, FeedCursor c) {
        if (c == null || c.feedId() == 0)
            return;
        if (s.receivedPos == null || s.receivedPos.feedId() != c.feedId()
                || Long.compareUnsigned(c.event(), s.receivedPos.event()) > 0) {
            s.receivedPos = c;
        }
    }

    private static void advanceAckable(VolState s, FeedCursor c) {
        if (c == null || c.feedId() == 0)
            return;
        if (s.ackableCursor == null || s.ackableCursor.feedId() != c.feedId()
                || Long.compareUnsigned(c.event(), s.ackableCursor.event()) > 0) {
            s.ackableCursor = c;
        }
    }
}
