// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * One event of the change feed. Apply the events of a volume in order, each once, and the copy holds what the database
 * holds. A delete removes its range. What rows do depends on their series:
 * <ul>
 * <li>{@link #uniqueTimestamps()}: a row replaces the row of the same time. Applying an event twice changes nothing.</li>
 * <li>without it, the default: a time may hold several rows, so rows are added and never replace one.</li>
 * <li>a {@link ValueType#COUNTER} series: the values are what to add, and those of one time add up.</li>
 * </ul>
 * The last two must not get an event twice: store {@link #cursor()} in the same transaction as what the event did. An
 * event is the receiver's to keep.
 *
 * @see TsdbClient#feed(FeedOptions, FeedConsumer)
 */
public final class FeedEvent {
    /** What happened. */
    public enum Kind {
        /** Rows of one series were written: {@link FeedEvent#timestamps()} and {@link FeedEvent#values()}. */
        ROWS,
        /** {@code [start, end)} of the series was deleted (origin REPLACE: its new rows follow). */
        DELETE,
        /** The retention limit of the series changed, or with series 0 the volume's default. */
        RETENTION,
        /** The partitions wholly before {@link FeedEvent#end()} are gone, of every series. */
        DROP,
        /** The volume's feed ended with {@link FeedEvent#status()}; the others go on. */
        END,
        /** Everything selected up to {@link FeedEvent#cursor()} has been delivered: store the position. */
        POSITION
    }

    /** The write behind ROWS and DELETE. */
    public enum Origin {
        /** A small insert, through the log. */
        WAL,
        /** A large insert. */
        BULK,
        /** A replaced range. */
        REPLACE,
        /** A deleted range. */
        DELETE,
        /** One that a later server added. */
        UNKNOWN;

        private static final Origin[] ALL = values();

        /**
         * The origin with number {@code code} on the wire.
         *
         * @param code the number
         * @return the origin, {@link #UNKNOWN} for one this client does not know
         */
        public static Origin of(int code) {
            return code >= 0 && code < UNKNOWN.ordinal() ? ALL[code] : UNKNOWN;
        }
    }

    /** Durable slot event flag: volume's slot is invalidated ({@code TSDB_FEED_END_SLOT_INVALID}). */
    public static final int END_SLOT_INVALID = 1;
    /** Durable slot event flag: volume lacks the slot ({@code TSDB_FEED_END_SLOT_MISSING}). */
    public static final int END_SLOT_MISSING = 2;
    /** Durable slot event flag: slot is resyncing ({@code TSDB_FEED_EV_SLOT_RESYNCING}). */
    public static final int EV_SLOT_RESYNCING = 4;

    private final Kind kind;
    private final Origin origin;
    private final FeedCursor cursor;
    private final long groupLast, commitMs, series, start, end;
    private final String name;
    private final ValuePoints rows;
    private final int status, seriesFlags, slotFlags;

    /** Backward-compatible 12-argument constructor (slotFlags = 0). */
    public FeedEvent(Kind kind, Origin origin, FeedCursor cursor, long groupLast, long commitMs, long series,
                     String name, ValuePoints rows, long start, long end, int status, int seriesFlags) {
        this(kind, origin, cursor, groupLast, commitMs, series, name, rows, start, end, status, seriesFlags, 0);
    }

    /**
     * An event (for implementations of the API, such as the embedded database).
     *
     * @param kind the kind
     * @param origin the write behind ROWS and DELETE; null for other kinds
     * @param cursor the position behind it
     * @param groupLast the last event of the write it belongs to
     * @param commitMs when the write was logged
     * @param series the series, or 0
     * @param name the series' name, or null
     * @param rows the rows of ROWS, else null
     * @param start DELETE: the first time; RETENTION: the limit
     * @param end DELETE and DROP: the first time that is left
     * @param status the status of END, else 0
     * @param seriesFlags the flags of the series, 0 without one
     * @param slotFlags durable slot flags ({@link #END_SLOT_INVALID}, {@link #END_SLOT_MISSING}, {@link #EV_SLOT_RESYNCING})
     */
    public FeedEvent(Kind kind, Origin origin, FeedCursor cursor, long groupLast, long commitMs, long series,
                     String name, ValuePoints rows, long start, long end, int status, int seriesFlags, int slotFlags) {
        this.kind = kind;
        this.origin = origin;
        this.cursor = cursor;
        this.groupLast = groupLast;
        this.commitMs = commitMs;
        this.series = series;
        this.name = name;
        this.rows = rows;
        this.start = start;
        this.end = end;
        this.status = status;
        this.seriesFlags = seriesFlags;
        this.slotFlags = slotFlags;
    }

    /**
     * Durable slot event flags ({@link #END_SLOT_INVALID}, {@link #END_SLOT_MISSING}, {@link #EV_SLOT_RESYNCING}).
     *
     * @return the slot flags, 0 for non-slot events
     */
    public int slotFlags() {
        return slotFlags;
    }

    /**
     * What happened.
     *
     * @return the kind
     */
    public Kind kind() {
        return kind;
    }

    /**
     * The write behind ROWS and DELETE.
     *
     * @return the origin; null for other kinds
     */
    public Origin origin() {
        return origin;
    }

    /**
     * The position right behind this event: store it with what the event was applied to. Not that of an END: nothing
     * is applied with it, and for a volume that could not be reached it is no position at all ({@code feedId} 0), which
     * {@link TsdbClient#feed} refuses with {@link Status#ERR_INVALID}.
     *
     * @return the position
     */
    public FeedCursor cursor() {
        return cursor;
    }

    /**
     * Whether the large insert or replace this event belongs to is complete with it (a small write always is). A
     * {@link Kind#POSITION} or {@link Kind#END} can come in the middle of one: then it is not.
     *
     * @return true for the last event of its write
     */
    public boolean completesGroup() {
        return Long.compareUnsigned(cursor.event(), groupLast) >= 0;
    }

    /**
     * The last event number of the write group this event belongs to.
     *
     * @return the group's last event number
     */
    public long groupLast() {
        return groupLast;
    }

    /**
     * The server's clock when the write was logged.
     *
     * @return ms since the epoch
     */
    public long commitMs() {
        return commitMs;
    }

    /**
     * The series.
     *
     * @return its id; 0 for DROP, END, POSITION and a volume's default retention
     */
    public long series() {
        return series;
    }

    /**
     * The name of the series.
     *
     * @return the name; null where {@link #series()} is 0
     */
    public String name() {
        return name;
    }

    /**
     * The flags of the series, as {@link TsdbClient#seriesFlags(long)} gives them. They never change.
     *
     * @return the bits, such as {@link TsdbClient#SERIES_UNIQUE_TS}; 0 where {@link #series()} is 0
     */
    public int seriesFlags() {
        return seriesFlags;
    }

    /**
     * Whether the series holds one row per time, so that a row replaces an earlier one of its time. Without it, rows
     * are added.
     *
     * @return true if {@link TsdbClient#SERIES_UNIQUE_TS} is set in {@link #seriesFlags()}
     */
    public boolean uniqueTimestamps() {
        return (seriesFlags & TsdbClient.SERIES_UNIQUE_TS) != 0;
    }

    /**
     * The timestamps of ROWS, as they were written. A time may be there twice: with {@link #uniqueTimestamps()} the
     * later row counts, without it both do.
     *
     * @return ms since the epoch; null for other kinds
     */
    public long[] timestamps() {
        return rows == null ? null : rows.timestamps();
    }

    /**
     * The values of ROWS, with their type and nulls, in the positions of {@link #timestamps()}.
     *
     * @return the values; null for other kinds
     */
    public Column values() {
        return rows == null ? null : rows.values();
    }

    /**
     * The first deleted time of DELETE.
     *
     * @return ms since the epoch; 0 for other kinds
     */
    public long start() {
        return kind == Kind.DELETE ? start : 0;
    }

    /**
     * DELETE, DROP: the first time that is left.
     *
     * @return ms since the epoch; 0 for other kinds
     */
    public long end() {
        return end;
    }

    /**
     * The new limit of RETENTION.
     *
     * @return ms; 0 for no limit, and for other kinds
     */
    public long limitMs() {
        return kind == Kind.RETENTION ? start : 0;
    }

    /**
     * Why the volume's feed ended, for END: {@link Status#ERR_FEED_GONE} when what follows the position is no longer
     * kept, {@link Status#ERR_FEED_RESET} when the position belongs to another history (in both cases copy the volume
     * again), or another code of {@link Status}.
     *
     * @return the status; 0 for other kinds
     */
    public int status() {
        return status;
    }

    @Override
    public String toString() {
        StringBuilder s = new StringBuilder("FeedEvent[").append(kind);
        if (name != null)
            s.append(' ').append(name);
        switch (kind) {
        case ROWS -> s.append(' ').append(origin).append(" n=").append(rows.size());
        case DELETE -> s.append(' ').append(origin).append(" [").append(start).append(", ").append(end).append(')');
        case RETENTION -> s.append(" limit=").append(start);
        case DROP -> s.append(" before ").append(end);
        case END -> s.append(" status=").append(status);
        default -> { }
        }
        return s.append(" volume=").append(cursor.volume()).append(" event=")
                .append(Long.toUnsignedString(cursor.event())).append(']').toString();
    }
}
