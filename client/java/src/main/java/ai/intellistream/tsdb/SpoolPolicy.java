// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Overflow policy for {@link TsdbSpool} when total queued bytes (in-memory ring plus on-disk spool segments)
 * would exceed {@link SpoolOptions#maxBytes()}.
 */
public enum SpoolPolicy {
    /** Drop the oldest queued records so writes never block. */
    DROP_OLDEST,
    /** Block writers until the background drainer frees space or {@link TsdbSpool#close()} is called. */
    BLOCK
}
