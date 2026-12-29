// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.tsdb.FeedCursor;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link VolumeTracker} cursor advancement under out-of-order Pulsar acknowledgements. */
class VolumeTrackerTest {
    @Test
    void outOfOrderAcksNeverAdvancePastUnackedRecords() {
        VolumeTracker t = new VolumeTracker();
        FeedCursor c1 = new FeedCursor(100L, 10L, 1, 0);
        FeedCursor c2 = new FeedCursor(100L, 20L, 2, 0);
        FeedCursor c3 = new FeedCursor(100L, 30L, 3, 0);
        FeedCursor pos = new FeedCursor(100L, 35L, 4, 0);

        VolumeTracker.Entry e1 = t.recordSent(c1, 64);
        VolumeTracker.Entry e2 = t.recordSent(c2, 64);
        VolumeTracker.Entry e3 = t.recordSent(c3, 64);
        t.posReceived(pos);
        assertEquals(3, t.totalInflight());
        assertTrue(t.pendingAdvances().isEmpty());

        /* Acking e3 and e2 out of order must NOT advance past e1. */
        assertEquals(2, t.recordAcked(e3));
        assertTrue(t.pendingAdvances().isEmpty());
        assertEquals(1, t.recordAcked(e2));
        assertTrue(t.pendingAdvances().isEmpty());

        /* Acking e1 unblocks e1, e2, e3, and the trailing POS at event 35. */
        assertEquals(0, t.recordAcked(e1));
        List<FeedCursor> adv = t.pendingAdvances();
        assertEquals(1, adv.size());
        assertEquals(35L, adv.get(0).event());
        t.markAdvanced(adv);
        assertTrue(t.pendingAdvances().isEmpty());

        /* Quiet volume POS with no in-flight records advances immediately. */
        FeedCursor pos2 = new FeedCursor(100L, 50L, 5, 0);
        t.posReceived(pos2);
        List<FeedCursor> adv2 = t.pendingAdvances();
        assertEquals(1, adv2.size());
        assertEquals(50L, adv2.get(0).event());
    }

    @Test
    void resetVolumeClearsInflightAndIgnoresLatePreResyncAcks() {
        VolumeTracker t = new VolumeTracker();
        VolumeTracker.Entry pre = t.recordSent(new FeedCursor(100L, 10L, 1, 1), 64);
        VolumeTracker.Entry otherVol = t.recordSent(new FeedCursor(100L, 11L, 2, 2), 64);
        assertEquals(2, t.totalInflight());
        FeedCursor head = new FeedCursor(200L, 1000L, 0, 1);
        t.resetVolume(head);
        assertEquals(1, t.totalInflight());
        /* Late ack of pre-resync entry must NOT double-decrement totalInflight against volume 2. */
        assertEquals(1, t.recordAcked(pre));
        assertEquals(0, t.recordAcked(otherVol));
        assertTrue(t.pendingAdvances().stream().noneMatch(c -> c.volume() == 1));
        List<FeedCursor> rec = t.reconnectCursors();
        assertTrue(rec.stream().anyMatch(c -> c.volume() == 1 && c.feedId() == 200L && c.event() == 1000L));
    }

    @Test
    void multiChunkEventAdvancesOnlyOnLastChunkAndReconnectNeverRewinds() {
        VolumeTracker t = new VolumeTracker();
        FeedCursor ev10 = new FeedCursor(100L, 10L, 1, 0);
        FeedCursor ev20 = new FeedCursor(100L, 20L, 2, 0);

        /* Event 10 split into 2 chunks: acking chunk 0 must NOT advance slot cursor while chunk 1 is in flight. */
        VolumeTracker.Entry c0 = t.recordSent(ev10, 64, false);
        VolumeTracker.Entry c1 = t.recordSent(ev10, 64, true);
        t.recordAcked(c0);
        assertTrue(t.pendingAdvances().isEmpty(), "slot must not advance after only first chunk is acked");
        t.recordAcked(c1);
        List<FeedCursor> adv = t.pendingAdvances();
        assertEquals(1, adv.size());
        assertEquals(10L, adv.get(0).event());
        t.markAdvanced(adv);

        /* Even without a POSITION frame, reconnectCursors must be >= event 20 (never rewind to stale POS). */
        t.posReceived(new FeedCursor(100L, 5L, 0, 0));
        t.eventSeen(ev20);
        List<FeedCursor> recon = t.reconnectCursors();
        assertEquals(1, recon.size());
        assertEquals(20L, recon.get(0).event());
    }

    @Test
    void beginResyncSuspendsVolumeAndPreventsStaleMarkAdvancedClobber() {
        VolumeTracker t = new VolumeTracker();
        VolumeTracker.Entry e0 = t.recordSent(new FeedCursor(100L, 10L, 1, 0), 64);
        VolumeTracker.Entry e1 = t.recordSent(new FeedCursor(100L, 11L, 2, 1), 64);
        t.recordAcked(e0);
        t.recordAcked(e1);

        /* Snapshot batch before resync starts on volume 0. */
        VolumeTracker.AdvanceBatch staleBatch = t.pendingAdvanceBatch();
        assertEquals(2, staleBatch.cursors().size());

        /* Volume 0 begins resync: volume 1 must still appear in pendingAdvances while volume 0 is suspended. */
        t.beginResync(0);
        VolumeTracker.AdvanceBatch during = t.pendingAdvanceBatch();
        assertEquals(1, during.cursors().size());
        assertEquals(1, during.cursors().get(0).volume());

        /* Volume 0 finishes resync to new feedId 200, event 500. */
        t.resetVolume(new FeedCursor(200L, 500L, 0, 0));

        /* Late markAdvanced from the pre-resync batch must NOT overwrite volume 0's (200, 500) back to (100, 10). */
        t.markAdvanced(staleBatch, staleBatch.cursors());
        assertTrue(t.pendingAdvances().isEmpty());
        List<FeedCursor> rec = t.reconnectCursors();
        assertTrue(rec.stream().anyMatch(c -> c.volume() == 0 && c.feedId() == 200L && c.event() == 500L));
    }
}
