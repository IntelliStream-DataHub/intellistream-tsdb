// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.util.List;
import java.util.Objects;

/**
 * One page returned by {@link TsdbClient#seriesList(String, int, long)}.
 *
 * @param series the series in ascending {@code (volume, local_id)} order
 * @param nextCursor cursor to pass to the next call, or {@code 0} when no more series remain
 */
public record SeriesListPage(List<SeriesInfo> series, long nextCursor) {
    /** Copies the list defensively. */
    public SeriesListPage {
        series = List.copyOf(Objects.requireNonNull(series, "series"));
    }
}
