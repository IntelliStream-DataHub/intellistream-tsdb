// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.List;

/**
 * Metadata and per-volume positions of a durable change-feed slot (Protocol 19 / F4).
 *
 * @param name slot name
 * @param owner owner username (empty if none)
 * @param slotId monotonic slot id
 * @param state {@link #STATE_ACTIVE}, {@link #STATE_RESYNCING}, or {@link #STATE_INVALID}
 * @param flags {@link FeedSlotSpec#ALL_VOLUMES}
 * @param invReason {@link #INV_NONE}, {@link #INV_AGE}, {@link #INV_BYTES}, or {@link #INV_FREE}
 * @param maxAgeS lag age cap in seconds
 * @param maxBytes held bytes cap per volume
 * @param volumes per-volume positions and lag/held metrics
 */
public record FeedSlotInfo(String name, String owner, long slotId, int state, int flags, int invReason,
        long maxAgeS, long maxBytes, List<VolInfo> volumes) {
    /** Slot state: active. */
    public static final int STATE_ACTIVE = 0;
    /** Slot state: resyncing after reset. */
    public static final int STATE_RESYNCING = 1;
    /** Slot state: invalidated by cleaner cap. */
    public static final int STATE_INVALID = 2;
    /** Invalidation reason: none. */
    public static final int INV_NONE = 0;
    /** Invalidation reason: exceeded max_age_s. */
    public static final int INV_AGE = 1;
    /** Invalidation reason: exceeded max_bytes. */
    public static final int INV_BYTES = 2;
    /** Invalidation reason: volume free-space pressure. */
    public static final int INV_FREE = 3;

    /**
     * Per-volume durable slot status.
     *
     * @param volume volume number
     * @param state {@code STATE_*}
     * @param invReason {@code INV_*}
     * @param check cursor check
     * @param feedId volume feed history id
     * @param event durable event position
     * @param lagEvents unread events behind head
     * @param lagMs unread lag age in ms
     * @param heldBytes bytes held past base retention
     */
    public record VolInfo(int volume, int state, int invReason, int check, long feedId, long event,
            long lagEvents, long lagMs, long heldBytes) {
    }
}
