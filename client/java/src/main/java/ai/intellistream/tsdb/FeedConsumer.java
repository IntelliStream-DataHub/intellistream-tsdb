// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

/**
 * Receives the events of the change feed, one by one.
 *
 * @see TsdbClient#feed(FeedOptions, FeedConsumer)
 */
@FunctionalInterface
public interface FeedConsumer {
    /**
     * Takes one event, which is the caller's to keep. The callback must not call the client that runs the feed. An
     * exception it throws ends the feed and is rethrown.
     *
     * @param event the event
     * @return {@code true} to go on, {@code false} to stop the feed
     */
    boolean accept(FeedEvent event);
}
