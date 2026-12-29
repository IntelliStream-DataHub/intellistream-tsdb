// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Arrays;
import java.util.Objects;

/**
 * Specification for creating or resetting a durable change-feed slot (Protocol 19 / F4).
 *
 * @param name unique slot name (1..128 bytes)
 * @param owner optional owner username (null or empty for default/none)
 * @param volumes explicit volume numbers, or null/empty for all volumes
 * @param maxAgeS max lag age in seconds (0: server default)
 * @param maxBytes max retained bytes per volume (0: server default)
 */
public record FeedSlotSpec(String name, String owner, int[] volumes, long maxAgeS, long maxBytes) {
    /** Flag: reset an existing slot to current heads in RESYNCING state ({@code TSDB_FEED_SLOT_RESET}). */
    public static final int RESET = 1;
    /** Flag: cover all current and future volumes ({@code TSDB_FEED_SLOT_ALL_VOLUMES}). */
    public static final int ALL_VOLUMES = 2;
    /** Flag: start a new slot at each volume's oldest retained event ({@code TSDB_FEED_SLOT_FROM_OLDEST}). */
    public static final int FROM_OLDEST = 4;
    /** Flag for {@link TsdbClient#feedAdvance}: transition RESYNCING -> ACTIVE ({@code TSDB_FEED_SLOT_RESYNCED}). */
    public static final int RESYNCED = 1;

    public FeedSlotSpec {
        Objects.requireNonNull(name, "name");
        volumes = volumes == null ? null : Arrays.copyOf(volumes, volumes.length);
    }

    @Override
    public int[] volumes() {
        return volumes == null ? null : Arrays.copyOf(volumes, volumes.length);
    }
}
