// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.tsdb.ValueType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.common.schema.SchemaType;
import org.junit.jupiter.api.Test;

/**
 * Validates {@code Event.avsc} against Apache Avro {@link Schema.Parser} and {@code FULL_TRANSITIVE} compatibility
 * rules (docs/design-cdc.md §4.3), JSON {@code change} wrapper safety against legacy parsers, and {@code UNKNOWN} op
 * dead-lettering.
 */
class EventSchemaTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void avscParsesAndFollowsFullTransitiveEvolutionRules() {
        Schema v1 = new Schema.Parser().parse(FeedEventRecord.avroSchemaText());
        assertEquals("ai.intellistream.tsdb.feed.Event", v1.getFullName());
        assertNotNull(v1.getDoc());
        assertEquals(15, v1.getFields().size());

        /* Every field has a default so new readers can read old writers and old readers can read new writers. */
        for (Schema.Field f : v1.getFields()) {
            assertTrue(f.hasDefaultValue(), "field " + f.name() + " must have a default for FULL_TRANSITIVE");
        }

        /* Every enum has UNKNOWN as its default symbol. */
        Schema opEnum = v1.getField("op").schema();
        assertEquals("UNKNOWN", opEnum.getEnumDefault());
        Schema originEnum = v1.getField("origin").schema();
        assertEquals("UNKNOWN", originEnum.getEnumDefault());
        Schema typeEnum = v1.getField("type").schema().getTypes().get(1);
        assertEquals("UNKNOWN", typeEnum.getEnumDefault());

        /* Simulated v2 schema appending an enum symbol and adding a nullable defaulted field must be FULL_TRANSITIVE
         * compatible in BOTH directions with v1. */
        String v2Json = FeedEventRecord.avroSchemaText()
                .replace("\"snapshot\"", "\"snapshot\", \"futureOp\"")
                .replace("\"commitMs\",", "\"extraNote\", \"type\": [\"null\", \"string\"], \"default\": null}, {\"name\": \"commitMs\",");
        Schema v2 = new Schema.Parser().parse(v2Json);
        assertEquals(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE,
                SchemaCompatibility.checkReaderWriterCompatibility(v2, v1).getType(),
                "v2 reader must read v1 writer");
        assertEquals(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE,
                SchemaCompatibility.checkReaderWriterCompatibility(v1, v2).getType(),
                "v1 reader must read v2 writer");
    }

    @Test
    void jsonChangeWrapperProtectsOldSinksAndMirrorParsesAllOps() throws Exception {
        TsdbSinkConfig cfg = new TsdbSinkConfig();
        cfg.validate();
        PointParser parser = new PointParser(cfg);

        /* Plain WAL rows have top-level series/ts/value so existing consumers and mirror sinks both accept them. */
        FeedEventRecord.EventData plainRows = new FeedEventRecord.EventData("rows", "pump.flow", "float64",
                List.of(1000L, 2000L), List.of(1.5d, 2.5d), null, null, null, null, 0, 10L, 10L, 42L, "WAL", 5000L);
        byte[] plainBytes = FeedEventRecord.encodeJson(plainRows);
        JsonNode plainNode = JSON.readTree(plainBytes);
        assertTrue(plainNode.has("series"));
        assertTrue(!plainNode.has("change"));
        assertEquals(2, parser.parse(plainBytes).size());
        ChangeOp.Parsed plainParsed = parser.parseEvent(plainBytes);
        assertEquals(2, plainParsed.points.size());

        /* Non-plain records (delete, replace, snapshot, replace-rows, retention, drop, resync) are wrapped in "change"
         * with NO top-level series so legacy PointParser.parse() rejects them as poison (missing field series). */
        List<FeedEventRecord.EventData> wrapped = List.of(
                new FeedEventRecord.EventData("delete", "pump.flow", "float64", List.of(), List.of(), 1000L, 2000L,
                        null, null, 0, 11L, 11L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("replace", "pump.flow", "float64", List.of(), List.of(), 1000L, 2000L,
                        null, null, 0, 12L, 13L, 42L, "REPLACE", 5000L),
                new FeedEventRecord.EventData("rows", "pump.flow", "float64", List.of(1500L), List.of(9.0d), null, null,
                        null, null, 0, 13L, 13L, 42L, "REPLACE", 5000L),
                new FeedEventRecord.EventData("snapshot", "pump.flow", "float64", List.of(), List.of(), Long.MIN_VALUE,
                        Long.MAX_VALUE, null, null, 0, 14L, 14L, 42L, "SNAPSHOT", 5000L),
                new FeedEventRecord.EventData("retention", "pump.flow", null, List.of(), List.of(), null, null, 86400L,
                        null, 0, 15L, 15L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("drop", null, null, List.of(), List.of(), null, null, null, 500L, 0, 16L,
                        16L, 42L, "WAL", 5000L),
                FeedEventRecord.resyncEvent(0, 17L, 42L, 5000L));

        for (FeedEventRecord.EventData d : wrapped) {
            byte[] j = FeedEventRecord.encodeJson(d);
            JsonNode n = JSON.readTree(j);
            assertTrue(n.has("change"), "op " + d.op + " must be wrapped in change");
            assertTrue(!n.has("series"), "op " + d.op + " must not expose top-level series");
            assertThrows(PoisonException.class, () -> parser.parse(j), "legacy parser must reject " + d.op);
            ChangeOp.Parsed p = parser.parseEvent(j);
            assertNotNull(p.change, "mirror parser must decode " + d.op);
        }

        /* UNKNOWN op (e.g. from a future source) must be dead-lettered by mirror parser too. */
        byte[] unk = "{\"change\":{\"op\":\"UNKNOWN\",\"volume\":0,\"event\":99}}".getBytes(StandardCharsets.UTF_8);
        assertThrows(PoisonException.class, () -> parser.parseEvent(unk));

        /* Avro wire encode() + decode() round-trip across every op, enum, nullable union, counter, and null value. */
        List<FeedEventRecord.EventData> avroEvents = List.of(
                new FeedEventRecord.EventData("rows", "pump.flow", "float64", List.of(1000L, 2000L),
                        java.util.Arrays.asList(1.5d, null), null, null, null, null, 0, 1L, 1L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("rows", "pump.ctr", "counter", List.of(1000L), List.of(7L), null, null,
                        null, null, 0, 2L, 2L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("rows", "pump.mode", "state", List.of(1000L), List.of("run"), null, null,
                        null, null, 0, 3L, 3L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("delete", "pump.flow", null, List.of(), List.of(), 1000L, 2000L, null,
                        null, 0, 4L, 4L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("replace", "pump.flow", null, List.of(), List.of(), 1000L, 2000L, null,
                        null, 0, 5L, 6L, 42L, "REPLACE", 5000L),
                new FeedEventRecord.EventData("rows", "pump.flow", "float64", List.of(1500L), List.of(9.0d), null, null,
                        null, null, 0, 6L, 6L, 42L, "REPLACE", 5000L),
                FeedEventRecord.snapshotBegin("pump.flow", ValueType.FLOAT64, 0, 7L, 42L, 5000L),
                FeedEventRecord.snapshotEnd("pump.flow", ValueType.FLOAT64, 0, 7L, 42L, 5000L),
                new FeedEventRecord.EventData("retention", "pump.flow", null, List.of(), List.of(), null, null, 86400L,
                        null, 0, 8L, 8L, 42L, "WAL", 5000L),
                new FeedEventRecord.EventData("drop", null, null, List.of(), List.of(), null, null, null, 500L, 0, 9L,
                        9L, 42L, "WAL", 5000L),
                FeedEventRecord.resyncEvent(0, 10L, 42L, 5000L));
        for (FeedEventRecord.EventData d : avroEvents) {
            FeedEventRecord rec = FeedEventRecord.build(d, true, "topic://t", () -> {}, s -> {});
            assertEquals(SchemaType.AVRO, rec.getSchema().getSchemaInfo().getType());
            byte[] wire = rec.getSchema().encode(rec.getValue());
            assertTrue(wire.length > 0, "encoded Avro payload must be non-empty for " + d.op);
            @SuppressWarnings("unchecked")
            GenericSchema<GenericRecord> gs = (GenericSchema<GenericRecord>) rec.getSchema();
            GenericRecord decoded = gs.decode(wire);
            ChangeOp.Parsed parsed = parser.parseEvent(decoded);
            if (d.isPlainRows()) {
                assertNotNull(parsed.points, "plain Avro rows must decode to points for " + d.type);
                if ("counter".equals(d.type))
                    assertEquals(ValueType.COUNTER, parsed.points.get(0).type);
            } else {
                assertNotNull(parsed.change, "non-plain Avro op must decode to ChangeOp for " + d.op);
            }
        }

        /* Avro GenericRecord with op=UNKNOWN must survive wire encode/decode and raise PoisonException. */
        FeedEventRecord.EventData unkData = new FeedEventRecord.EventData("UNKNOWN", null, null, List.of(), List.of(),
                null, null, null, null, 0, 99L, 99L, 42L, "UNKNOWN", 5000L);
        FeedEventRecord rec = FeedEventRecord.build(unkData, true, "topic://t", () -> {}, s -> {});
        byte[] unkWire = rec.getSchema().encode(rec.getValue());
        @SuppressWarnings("unchecked")
        GenericRecord decodedUnk = ((GenericSchema<GenericRecord>) rec.getSchema()).decode(unkWire);
        assertThrows(PoisonException.class, () -> parser.parseEvent(decodedUnk));

        /* JSON-format FeedEventRecord uses schemaless SchemaType.BYTES (never an invalid Avro SchemaType.JSON). */
        FeedEventRecord jsonRec = FeedEventRecord.build(plainRows, false, "topic://t", () -> {}, s -> {});
        assertEquals(SchemaType.BYTES, jsonRec.getSchema().getSchemaInfo().getType());
        assertEquals(0, jsonRec.getSchema().getSchemaInfo().getSchema().length);

        /* Schemaless JSON point record with a user-defined "op" field must NOT be hijacked as a ChangeOp. */
        byte[] userOpJson = "{\"series\":\"pump.x\",\"ts\":1000,\"value\":42.5,\"op\":\"custom_user_op\"}"
                .getBytes(StandardCharsets.UTF_8);
        ChangeOp.Parsed userOpParsed = parser.parseEvent(userOpJson);
        assertNotNull(userOpParsed.points);
        assertEquals(1, userOpParsed.points.size());
        assertEquals("pump.x", userOpParsed.points.get(0).series);
    }
}
