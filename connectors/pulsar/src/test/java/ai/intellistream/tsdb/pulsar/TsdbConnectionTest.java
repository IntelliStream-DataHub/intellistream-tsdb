// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.intellistream.tsdb.Status;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValueType;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link TsdbConnection.ClientConnection#create} series-flag semantics against a real {@code tsdbd}:
 * non-counter series are created with {@link TsdbClient#SERIES_UNIQUE_TS}, {@link ValueType#COUNTER} series with
 * {@code 0}, and pre-existing series with different flags are accepted if and only if their value type matches.
 */
class TsdbConnectionTest {
    private Path dir;
    private Tsdbd server;

    @BeforeEach
    void start() throws Exception {
        dir = Tsdbd.scratch("tsdb-pulsar-conn-");
        server = Tsdbd.start(dir);
    }

    @AfterEach
    void stop() throws Exception {
        if (server != null)
            server.close();
        Tsdbd.delete(dir);
    }

    @Test
    void createSetsUniqueTsForNonCountersZeroForCounterAndFallsBackOnExistingFlags() throws Exception {
        TsdbSinkConfig cfg = new TsdbSinkConfig();
        cfg.port = server.port;
        cfg.connectTimeoutMs = 1000;
        cfg.validate();

        long preDupF64;
        long preDupI64;
        long preUniqueF64;
        try (TsdbClient admin = server.client()) {
            /* Pre-create series with default flags (0, no SERIES_UNIQUE_TS) and with SERIES_UNIQUE_TS. */
            preDupF64 = admin.seriesCreateEx("pre.dup.f64", ValueType.FLOAT64, null, 0);
            preDupI64 = admin.seriesCreateEx("pre.dup.i64", ValueType.INT64, null, 0);
            preUniqueF64 = admin.seriesCreateEx("pre.unique.f64", ValueType.FLOAT64, null, TsdbClient.SERIES_UNIQUE_TS);
        }

        try (TsdbConnection conn = TsdbConnection.client(cfg).connect(); TsdbClient check = server.client()) {
            /* Every non-counter type created by the sink must carry SERIES_UNIQUE_TS. */
            for (ValueType vt : new ValueType[] {
                    ValueType.FLOAT32, ValueType.FLOAT64, ValueType.INT64, ValueType.BOOL, ValueType.STATE}) {
                String name = "created." + vt.name().toLowerCase();
                SeriesCache.Entry e = conn.create(name, vt, null);
                assertEquals(vt, e.type);
                assertEquals(TsdbClient.SERIES_UNIQUE_TS, check.seriesFlags(e.id),
                        "expected SERIES_UNIQUE_TS for " + vt);
            }

            /* COUNTER series must be created with flags == 0 (additive counters disallow UNIQUE_TS). */
            SeriesCache.Entry ctr = conn.create("created.counter", ValueType.COUNTER, null);
            assertEquals(ValueType.COUNTER, ctr.type);
            assertEquals(0, check.seriesFlags(ctr.id), "expected flags == 0 for COUNTER");

            /* Existing non-counter series pre-created without SERIES_UNIQUE_TS: fallback accepts matching type. */
            SeriesCache.Entry fallback = conn.create("pre.dup.f64", ValueType.FLOAT64, null);
            assertEquals(preDupF64, fallback.id);
            assertEquals(ValueType.FLOAT64, fallback.type);
            assertEquals(0, check.seriesFlags(fallback.id), "existing series flags must remain unchanged");

            /* Existing series already carrying SERIES_UNIQUE_TS: succeeds directly with matching id and flags. */
            SeriesCache.Entry sameFlags = conn.create("pre.unique.f64", ValueType.FLOAT64, null);
            assertEquals(preUniqueF64, sameFlags.id);
            assertEquals(ValueType.FLOAT64, sameFlags.type);
            assertEquals(TsdbClient.SERIES_UNIQUE_TS, check.seriesFlags(sameFlags.id));

            /* Existing series with a different type must still be rejected with ERR_INVALID. */
            TsdbException mismatch = assertThrows(TsdbException.class,
                    () -> conn.create("pre.dup.i64", ValueType.FLOAT64, null));
            assertEquals(Status.ERR_INVALID, mismatch.status());
            assertEquals(0, check.seriesFlags(preDupI64));
        }
    }
}
