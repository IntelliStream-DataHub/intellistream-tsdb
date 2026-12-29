// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link TsdbSourceConfig} validation, topic prefix routing, and selector parity. */
class TsdbSourceConfigTest {
    @Test
    void validatesRequiredFieldsAndRejectsPlainPassword() {
        assertThrows(IllegalArgumentException.class, () -> TsdbSourceConfig.load(Map.of("topic", "topic://a")));
        assertThrows(IllegalArgumentException.class, () -> TsdbSourceConfig.load(Map.of("slot", "s1")));
        assertThrows(IllegalArgumentException.class, () -> TsdbSourceConfig.load(Map.of(
                "slot", "s1", "topic", "topic://a", "user", "u", "password", "plaintext")));
        assertThrows(IllegalArgumentException.class, () -> TsdbSourceConfig.load(Map.of(
                "slot", "s1", "topic", "topic://a", "format", "parquet")));
        assertThrows(IllegalArgumentException.class, () -> TsdbSourceConfig.load(Map.of(
                "slot", "s1", "topic", "topic://a", "onGone", "skip")));
    }

    @Test
    void longestPrefixWinsForTopicsAndSelectionWorks() {
        TsdbSourceConfig c = TsdbSourceConfig.load(Map.of(
                "slot", "mirror",
                "topic", "topic://default",
                "topics", Map.of("acme.", "topic://acme", "acme.pump.", "topic://acme-pumps"),
                "seriesPrefixes", java.util.List.of("acme."),
                "seriesGlobs", java.util.List.of("beta.*.temp"),
                "format", "json",
                "onGone", "resync",
                "onReset", "resync",
                "onRightsChange", "ignore"));
        assertEquals("topic://acme-pumps", c.topicFor("acme.pump.1"));
        assertEquals("topic://acme", c.topicFor("acme.valve.1"));
        assertEquals("topic://default", c.topicFor("other.1"));
        assertFalse(c.isAvro());
        assertTrue(c.matchesSeries("acme.pump.1"));
        assertTrue(c.matchesSeries("beta.line1.temp"));
        assertFalse(c.matchesSeries("globex.valve.1"), "seriesGlobs without seriesPattern must NOT match unrelated series");
        assertTrue(TsdbSourceConfig.globMatches("beta.*.temp", "beta.line1.temp"));
        assertFalse(TsdbSourceConfig.globMatches("beta.*.temp", "beta.line1.press"));
        assertTrue(TsdbSourceConfig.globMatches("a\\*b\\?c\\\\d", "a*b?c\\d"));
        assertFalse(TsdbSourceConfig.globMatches("a\\*b", "axxxb"));
    }
}
