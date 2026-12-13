// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.Objects;

/**
 * Metadata of one series returned by {@link TsdbClient#seriesList(String, int, long)}.
 *
 * @param id the series id
 * @param type the series' value type
 * @param flags immutable series flags bitmask (see {@link TsdbClient#SERIES_UNIQUE_TS})
 * @param name the series name
 */
public record SeriesInfo(long id, ValueType type, int flags, String name) {
    /** Validates non-null fields. */
    public SeriesInfo {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(name, "name");
    }

    /**
     * Whether this series enforces unique timestamps (last-write-wins).
     *
     * @return {@code true} if {@link TsdbClient#SERIES_UNIQUE_TS} is set
     */
    public boolean uniqueTimestamps() {
        return (flags & TsdbClient.SERIES_UNIQUE_TS) != 0;
    }
}
