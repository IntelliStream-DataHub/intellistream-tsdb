// SPDX-License-Identifier: Apache-2.0
/**
 * Runnable example for the Java 22+ Panama FFM native client ({@code tsdb-client-native}):
 * {@link ai.intellistream.tsdb.ffm.example.NativeExample} connects over TCP or RDMA verbs, creates regular,
 * {@code UNIQUE_TS}, and {@code COUNTER} series, writes batches, and runs range, aggregate, latest, and counter
 * queries.
 *
 * <pre>{@code
 * java --enable-native-access=ALL-UNNAMED \
 *   -cp target/tsdb-client-native-0.12.0.jar \
 *   ai.intellistream.tsdb.ffm.example.NativeExample 127.0.0.1 7070 admin /tmp/tsdb-demo/password
 * }</pre>
 */
package ai.intellistream.tsdb.ffm.example;
