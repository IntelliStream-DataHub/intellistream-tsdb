// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * A position in one volume's change feed: every event of {@code volume} up to {@code event} is behind it. Store all of
 * it ({@link #toBytes()}, 24 bytes that every client reads back) with what the events were applied to.
 *
 * @param feedId the history the numbers belong to; a position of another one ends in {@link Status#ERR_FEED_RESET}
 * @param event the last event behind the position
 * @param check the check of the record that holds {@code event} (0: none)
 * @param volume the volume
 */
public record FeedCursor(long feedId, long event, int check, int volume) {
    /** The length of {@link #toBytes()}. */
    public static final int BYTES = 24;

    /**
     * The position as bytes, the same in every client: feed id, event, check and volume, little endian.
     *
     * @return {@link #BYTES} bytes
     */
    public byte[] toBytes() {
        ByteBuffer b = ByteBuffer.allocate(BYTES).order(ByteOrder.LITTLE_ENDIAN);
        put(b);
        return b.array();
    }

    void put(ByteBuffer b) {
        b.putLong(feedId).putLong(event).putInt(check).putInt(volume);
    }

    /**
     * The position that {@link #toBytes()} wrote.
     *
     * @param bytes {@link #BYTES} bytes
     * @return the position
     * @throws IllegalArgumentException for another length
     */
    public static FeedCursor fromBytes(byte[] bytes) {
        if (bytes.length != BYTES)
            throw new IllegalArgumentException("a feed position has " + BYTES + " bytes, not " + bytes.length);
        ByteBuffer b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        return new FeedCursor(b.getLong(), b.getLong(), b.getInt(), b.getInt());
    }
}
