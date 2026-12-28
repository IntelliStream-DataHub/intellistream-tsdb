// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * The change feed of one volume: whether it is on, what it keeps and its newest event, which tells a consumer how far
 * behind it is.
 *
 * @param volume the volume
 * @param on whether this volume has the feed on; if not, the rest is 0
 * @param feedId the history the event numbers belong to
 * @param floorEvent every event up to it has been removed
 * @param lastEvent the newest event on disk
 * @param retentionS how long events are kept, seconds
 * @param minFreePct below this share of free disk space the oldest events go whatever their age
 * @param maxBytes the most bytes kept
 * @param retainedSegments the log files kept
 * @param retainedBytes their size
 */
public record FeedInfo(int volume, boolean on, long feedId, long floorEvent, long lastEvent, int retentionS,
                       int minFreePct, long maxBytes, long retainedSegments, long retainedBytes) {
}
