// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.intellistream.tsdb.CompressionTest.FakeServer;

/**
 * Protocol 19 is the minimum supported version (v1.0.0 floor), so a server that answers HELLO with a lower version
 * cannot be spoken to: the connect fails before any request is sent, and says why.
 */
class ProtocolVersionTest {
    @Test
    void serversBelow19AreRefusedAtConnect() throws Exception {
        for (int version = 0; version < 19; version++) {
            try (FakeServer f = new FakeServer(version)) {
                TsdbException e = assertThrows(TsdbException.class,
                        () -> TsdbClient.connect("127.0.0.1", f.port()), "version " + version);
                assertEquals(Status.ERR_INVALID, e.status(), "version " + version);
                assertTrue(e.getMessage().contains("tsdbd speaks protocol " + version
                        + "; this client needs 19: upgrade the server"), e.getMessage());
                assertEquals(List.of((int) Protocol.OP_HELLO), f.ops(), "HELLO is the only frame sent, version "
                        + version);
            }
        }
    }

    @Test
    void version19IsAccepted() throws Exception {
        try (FakeServer f = new FakeServer(19); TsdbClient c = TsdbClient.connect("127.0.0.1", f.port())) {
            assertEquals(19, c.hello());
            assertTrue(c.isOpen());
        }
    }

    @Test
    void aNewerServerIsAccepted() throws Exception {
        /* tsdbd answers the lower of both versions, so this is only a server that lies; the client does not mind */
        try (FakeServer f = new FakeServer(20); TsdbClient c = TsdbClient.connect("127.0.0.1", f.port())) {
            assertEquals(20, c.hello());
        }
    }
}
