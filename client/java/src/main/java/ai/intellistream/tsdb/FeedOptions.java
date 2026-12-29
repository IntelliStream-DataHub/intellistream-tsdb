// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Collection;
import java.util.List;

/**
 * What to follow in the change feed and from where ({@link TsdbClient#feed}). Immutable; each method returns a changed
 * copy. The defaults follow every series the user may read, from now on. A selection that is given must not be empty: an
 * empty list would otherwise mean everything.
 */
public final class FeedOptions {
    private static final FeedOptions DEFAULTS =
            new FeedOptions(new long[0], List.of(), new int[0], List.of(), false, false);

    private final long[] ids;
    private final List<Selector> selectors;
    private final int[] volumes;
    private final List<FeedCursor> cursors;
    private final boolean fromOldest;
    private final boolean replicaOk;

    private FeedOptions(long[] ids, List<Selector> selectors, int[] volumes, List<FeedCursor> cursors,
                        boolean fromOldest, boolean replicaOk) {
        this.ids = ids;
        this.selectors = selectors;
        this.volumes = volumes;
        this.cursors = cursors;
        this.fromOldest = fromOldest;
        this.replicaOk = replicaOk;
    }

    /**
     * Every series the user may read, from now on.
     *
     * @return the default options
     */
    public static FeedOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Only these series, and those {@link #select} matches.
     *
     * @param ids series ids, at least one and at most 1,048,576
     * @return a changed copy
     * @throws IllegalArgumentException without an id
     */
    public FeedOptions series(long... ids) {
        given(ids.length, "series");
        return new FeedOptions(ids.clone(), selectors, volumes, cursors, fromOldest, replicaOk);
    }

    /**
     * Only the series whose name one of these matches, and those of {@link #series}. Series created later count too.
     *
     * @param selectors at least one and at most 1,024, each of at most 1,024 bytes
     * @return a changed copy
     * @throws IllegalArgumentException without a selector
     */
    public FeedOptions select(Selector... selectors) {
        given(selectors.length, "selectors");
        return new FeedOptions(ids, List.of(selectors), volumes, cursors, fromOldest, replicaOk);
    }

    /**
     * Only these volumes; by default every one, also those added later.
     *
     * @param volumes volume numbers, at least one
     * @return a changed copy
     * @throws IllegalArgumentException without a volume
     */
    public FeedOptions volumes(int... volumes) {
        given(volumes.length, "volumes");
        return new FeedOptions(ids, selectors, volumes.clone(), cursors, fromOldest, replicaOk);
    }

    /** Without ids and selectors, and without volumes, the wire says "all of them": the opposite of an empty list here. */
    private static void given(int n, String what) {
        if (n == 0)
            throw new IllegalArgumentException("no " + what + " given: leave them out to follow all of them");
    }

    /**
     * Goes on right behind these positions, at most one per volume. Store and pass those of every volume, also of the
     * quiet ones: a volume left out while others are given starts at its first event, and ends with
     * {@link Status#ERR_FEED_GONE} when some of its events were removed already. With no position at all, every volume
     * starts at now, or at its oldest event with {@link #fromOldest}.
     *
     * @param cursors stored positions ({@link FeedEvent#cursor()}); empty for none yet
     * @return a changed copy
     */
    public FeedOptions cursors(Collection<FeedCursor> cursors) {
        return new FeedOptions(ids, selectors, volumes, List.copyOf(cursors), fromOldest, replicaOk);
    }

    /**
     * Whether a volume without a position starts at the oldest event that is still kept, whatever was removed before it.
     *
     * @param fromOldest true for the oldest
     * @return a changed copy
     */
    public FeedOptions fromOldest(boolean fromOldest) {
        return new FeedOptions(ids, selectors, volumes, cursors, fromOldest, replicaOk);
    }

    /**
     * Whether a cluster subscription may stream from an in-sync replica rather than only the volume leader
     * ({@code TSDB_FEED_REPLICA_OK}, Protocol 19).
     *
     * @param replicaOk true to allow ISR replica streaming
     * @return a changed copy
     */
    public FeedOptions replicaOk(boolean replicaOk) {
        return new FeedOptions(ids, selectors, volumes, cursors, fromOldest, replicaOk);
    }

    /**
     * The series ids.
     *
     * @return a copy
     */
    public long[] series() {
        return ids.clone();
    }

    /**
     * The selectors.
     *
     * @return an unmodifiable list
     */
    public List<Selector> selectors() {
        return selectors;
    }

    /**
     * The volumes; empty for every one.
     *
     * @return a copy
     */
    public int[] volumes() {
        return volumes.clone();
    }

    /**
     * The positions to go on from.
     *
     * @return an unmodifiable list
     */
    public List<FeedCursor> cursors() {
        return cursors;
    }

    /**
     * Whether volumes without a position start at their oldest event.
     *
     * @return true for the oldest
     */
    public boolean fromOldest() {
        return fromOldest;
    }

    /**
     * Whether streaming from an in-sync replica is permitted in cluster mode.
     *
     * @return true if {@code TSDB_FEED_REPLICA_OK} is enabled
     */
    public boolean replicaOk() {
        return replicaOk;
    }
}
