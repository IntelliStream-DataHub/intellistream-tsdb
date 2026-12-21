// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Snapshot of a {@link TsdbSpool}'s queue depth, counters, and connection state.
 *
 * @param queuedRecords records currently buffered (memory + disk) awaiting server acknowledgement
 * @param queuedBytes framed bytes currently buffered (memory + disk)
 * @param memBytes framed bytes currently in the in-memory ring
 * @param diskBytes unread framed bytes currently on disk
 * @param diskSegments on-disk segment files currently present
 * @param drainedRecords records successfully acknowledged by the server since open
 * @param drainedBytes framed bytes successfully acknowledged by the server since open
 * @param droppedRecords records dropped due to {@link SpoolPolicy#DROP_OLDEST}
 * @param droppedBytes framed bytes dropped due to {@link SpoolPolicy#DROP_OLDEST}
 * @param rejectedRecords records permanently rejected by the server ({@link Status#ERR_DROPPED},
 *     {@link Status#ERR_SUMMARIZED}, or {@link Status#ERR_INVALID}); other server/network errors retry with backoff and appear in {@code lastError}
 * @param corruptFrames corrupt or truncated tail frames recovered on open
 * @param reconnects successful connections established by the drainer
 * @param connected whether the drainer currently holds a live connection
 * @param lastErrorCode last {@link Status} error code observed by the drainer (0 when healthy)
 * @param lastError human-readable description of the last drainer error, or {@code null}
 * @param failed an fsync (or a segment write) failed: the spool stopped until it is closed and opened again,
 *     which recovers from what is on disk
 */
public record SpoolStats(
        long queuedRecords,
        long queuedBytes,
        long memBytes,
        long diskBytes,
        long diskSegments,
        long drainedRecords,
        long drainedBytes,
        long droppedRecords,
        long droppedBytes,
        long rejectedRecords,
        long corruptFrames,
        long reconnects,
        boolean connected,
        int lastErrorCode,
        String lastError,
        boolean failed) {
}
