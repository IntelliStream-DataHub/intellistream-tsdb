// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.pulsar;

import ai.intellistream.tsdb.Column;
import ai.intellistream.tsdb.FeedEvent;
import ai.intellistream.tsdb.TsdbClient;
import ai.intellistream.tsdb.TsdbException;
import ai.intellistream.tsdb.ValuePoints;
import ai.intellistream.tsdb.ValueType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.Field;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericRecordBuilder;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.functions.api.Record;

/**
 * Encodes {@link FeedEvent} / snapshot / resync records into Pulsar {@link Record}{@code <GenericRecord>} instances in
 * either Avro ({@code Event.avsc}) or JSON format (docs/design-cdc.md §4.3–§4.4).
 */
final class FeedEventRecord implements Record<GenericRecord> {
    static final String AVRO_SCHEMA_RESOURCE = "/avro/Event.avsc";
    static final String AVRO_SCHEMA_NAME = "ai.intellistream.tsdb.feed.Event";
    static final int MAX_CHUNK_ROWS = 8192;

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String AVRO_SCHEMA_TEXT = loadSchemaResource();
    private static final byte[] AVRO_SCHEMA_BYTES = AVRO_SCHEMA_TEXT.getBytes(StandardCharsets.UTF_8);

    private static final List<Field> EVENT_FIELDS = List.of(
            new Field("op", 0),
            new Field("series", 1),
            new Field("type", 2),
            new Field("ts", 3),
            new Field("value", 4),
            new Field("start", 5),
            new Field("end", 6),
            new Field("limitMs", 7),
            new Field("before", 8),
            new Field("volume", 9),
            new Field("event", 10),
            new Field("groupLast", 11),
            new Field("feedId", 12),
            new Field("origin", 13),
            new Field("commitMs", 14));

    private static final SchemaInfo AVRO_SCHEMA_INFO =
            buildSchemaInfo(AVRO_SCHEMA_NAME, SchemaType.AVRO, AVRO_SCHEMA_BYTES);

    /* JSON format emits two distinct top-level shapes on the same topic (plain rows vs {"change": {...}} wrapper per
     * docs/design-cdc.md §4.3-§4.4), so it uses schemaless BYTES rather than SchemaType.JSON (which requires a single
     * Avro record schema in Pulsar 5). */
    private static final SchemaInfo JSON_SCHEMA_INFO =
            buildSchemaInfo(AVRO_SCHEMA_NAME, SchemaType.BYTES, new byte[0]);

    private static SchemaInfo buildSchemaInfo(String name, SchemaType type, byte[] schemaBytes) {
        try {
            return SchemaInfo.builder()
                    .name(name)
                    .type(type)
                    .schema(schemaBytes)
                    .properties(Map.of())
                    .build();
        } catch (Throwable t) {
            return new SimpleSchemaInfo(name, type, schemaBytes);
        }
    }

    private static final class SimpleSchemaInfo implements SchemaInfo {
        private final String name;
        private final SchemaType type;
        private final byte[] schema;

        SimpleSchemaInfo(String name, SchemaType type, byte[] schema) {
            this.name = name;
            this.type = type;
            this.schema = schema.clone();
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public byte[] getSchema() {
            return schema.clone();
        }

        @Override
        public SchemaType getType() {
            return type;
        }

        @Override
        public Map<String, String> getProperties() {
            return Map.of();
        }

        @Override
        public long getTimestamp() {
            return 0L;
        }

        @Override
        public String getSchemaDefinition() {
            return new String(schema, StandardCharsets.UTF_8);
        }
    }

    /** Lazily resolved Pulsar runtime Avro GenericSchema (null outside a Pulsar broker/client-impl classpath). */
    private static volatile Throwable pulsarAvroInitError;
    private static final GenericSchema<GenericRecord> PULSAR_AVRO_SCHEMA = tryPulsarGenericAvro();
    private static final Map<String, Object> AVRO_OP_ENUMS = buildAvroEnumMap(PULSAR_AVRO_SCHEMA, "op", false);
    private static final Map<String, Object> AVRO_TYPE_ENUMS = buildAvroEnumMap(PULSAR_AVRO_SCHEMA, "type", true);
    private static final Map<String, Object> AVRO_ORIGIN_ENUMS = buildAvroEnumMap(PULSAR_AVRO_SCHEMA, "origin", false);

    private static final Schema<GenericRecord> JSON_RECORD_SCHEMA = new EventGenericSchema(JSON_SCHEMA_INFO);

    /** Bounded LRU cache of {@code (seriesId, stateCode) -> stateName} to avoid per-row RPCs on STATE series. */
    static final class StateNameCache {
        private final int maxEntries;
        private final Map<StateKey, String> map;

        private record StateKey(long seriesId, int code) {
        }

        StateNameCache(int maxEntries) {
            this.maxEntries = Math.max(16, maxEntries);
            this.map = new LinkedHashMap<>(256, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<StateKey, String> eldest) {
                    return size() > StateNameCache.this.maxEntries;
                }
            };
        }

        synchronized String resolve(long seriesId, int code, TsdbClient metaClient) throws TsdbException {
            if (metaClient == null)
                return Integer.toString(code);
            StateKey key = new StateKey(seriesId, code);
            String cached = map.get(key);
            if (cached != null)
                return cached;
            String name = metaClient.stateName(seriesId, code);
            if (name != null)
                map.put(key, name);
            return name;
        }

        synchronized void clear() {
            map.clear();
        }
    }

    /** Normalized change-feed payload prior to Avro or JSON record construction. */
    static final class EventData {
        final String op;
        final String series;
        final String type;
        final List<Long> ts;
        final List<Object> value;
        final Long start;
        final Long end;
        final Long limitMs;
        final Long before;
        final int volume;
        final long event;
        final long groupLast;
        final long feedId;
        final String origin;
        final long commitMs;

        EventData(String op, String series, String type, List<Long> ts, List<Object> value, Long start, Long end,
                Long limitMs, Long before, int volume, long event, long groupLast, long feedId, String origin,
                long commitMs) {
            this.op = op;
            this.series = series;
            this.type = type;
            this.ts = ts;
            this.value = value;
            this.start = start;
            this.end = end;
            this.limitMs = limitMs;
            this.before = before;
            this.volume = volume;
            this.event = event;
            this.groupLast = groupLast;
            this.feedId = feedId;
            this.origin = origin;
            this.commitMs = commitMs;
        }

        /** True when this record is a plain write of rows (safe for pre-F9 JSON consumers without "change" wrapper). */
        boolean isPlainRows() {
            return "rows".equals(op) && !"REPLACE".equals(origin) && !"SNAPSHOT".equals(origin);
        }

        long estimatedBytes() {
            long b = 128L + (series != null ? series.length() * 2L : 0L);
            if (ts != null)
                b += ts.size() * 24L;
            return b;
        }
    }

    private final String destinationTopic;
    private final String key;
    private final GenericRecord value;
    private final Schema<GenericRecord> schema;
    private final long eventTime;
    private final Map<String, String> properties;
    private final Runnable onAck;
    private final Consumer<String> onFail;
    private final AtomicBoolean settled = new AtomicBoolean();
    final long estimatedBytes;
    final int rowCount;
    final int volume;
    final long eventNo;
    final long commitMs;

    private FeedEventRecord(String destinationTopic, String key, GenericRecord value, Schema<GenericRecord> schema,
            long eventTime, Map<String, String> properties, long estimatedBytes, int rowCount, int volume, long eventNo,
            long commitMs, Runnable onAck, Consumer<String> onFail) {
        this.destinationTopic = destinationTopic;
        this.key = key;
        this.value = value;
        this.schema = schema;
        this.eventTime = eventTime;
        this.properties = properties;
        this.estimatedBytes = estimatedBytes;
        this.rowCount = rowCount;
        this.volume = volume;
        this.eventNo = eventNo;
        this.commitMs = commitMs;
        this.onAck = onAck;
        this.onFail = onFail;
    }

    static String avroSchemaText() {
        return AVRO_SCHEMA_TEXT;
    }

    static FeedEventRecord build(EventData data, boolean avro, String topic, Runnable onAck, Consumer<String> onFail) {
        String key = data.series != null ? data.series : ("tsdb:" + data.volume);
        Map<String, String> props = Map.of(
                "tsdb-volume", Integer.toString(data.volume),
                "tsdb-event", Long.toUnsignedString(data.event),
                "tsdb-feed-id", Long.toUnsignedString(data.feedId));
        GenericRecord rec;
        Schema<GenericRecord> sch;
        if (avro) {
            if (PULSAR_AVRO_SCHEMA == null)
                throw new IllegalStateException("Pulsar Avro GenericSchema runtime is unavailable; "
                        + "cannot emit Avro records without pulsar-client runtime", pulsarAvroInitError);
            Object opVal = AVRO_OP_ENUMS.getOrDefault(data.op, AVRO_OP_ENUMS.get("UNKNOWN"));
            Object typeVal = data.type == null ? null
                    : AVRO_TYPE_ENUMS.getOrDefault(data.type, AVRO_TYPE_ENUMS.get("UNKNOWN"));
            Object originVal = AVRO_ORIGIN_ENUMS.getOrDefault(data.origin, AVRO_ORIGIN_ENUMS.get("UNKNOWN"));
            GenericRecordBuilder b = PULSAR_AVRO_SCHEMA.newRecordBuilder()
                    .set("op", opVal)
                    .set("series", data.series)
                    .set("type", typeVal)
                    .set("ts", data.ts)
                    .set("value", data.value)
                    .set("start", data.start)
                    .set("end", data.end)
                    .set("limitMs", data.limitMs)
                    .set("before", data.before)
                    .set("volume", data.volume)
                    .set("event", data.event)
                    .set("groupLast", data.groupLast)
                    .set("feedId", data.feedId)
                    .set("origin", originVal)
                    .set("commitMs", data.commitMs);
            rec = b.build();
            sch = PULSAR_AVRO_SCHEMA;
        } else {
            byte[] jsonBytes = encodeJson(data);
            rec = toMapGenericRecord(data, SchemaType.BYTES, jsonBytes);
            sch = JSON_RECORD_SCHEMA;
        }
        int rows = data.ts != null ? data.ts.size() : 0;
        return new FeedEventRecord(topic, key, rec, sch, data.commitMs, props, data.estimatedBytes(), rows,
                data.volume, data.event, data.commitMs, onAck, onFail);
    }

    /** Encodes an {@link EventData} as UTF-8 JSON per docs/design-cdc.md §4.3–§4.4 (non-plain rows wrapped in "change"). */
    static byte[] encodeJson(EventData d) {
        ObjectNode inner = JSON.createObjectNode();
        inner.put("op", d.op);
        if (d.series != null)
            inner.put("series", d.series);
        if (d.type != null)
            inner.put("type", d.type);
        if (d.ts != null && (!d.ts.isEmpty() || "rows".equals(d.op))) {
            ArrayNode ta = inner.putArray("ts");
            for (Long t : d.ts)
                ta.add(t.longValue());
            ArrayNode va = inner.putArray("value");
            if (d.value != null) {
                for (Object v : d.value) {
                    if (v == null)
                        va.addNull();
                    else if (v instanceof Double dv)
                        va.add(dv.doubleValue());
                    else if (v instanceof Float fv)
                        va.add(fv.floatValue());
                    else if (v instanceof Long lv)
                        va.add(lv.longValue());
                    else if (v instanceof Integer iv)
                        va.add(iv.intValue());
                    else if (v instanceof Boolean bv)
                        va.add(bv.booleanValue());
                    else
                        va.add(v.toString());
                }
            }
        }
        if (d.start != null)
            inner.put("start", d.start.longValue());
        if (d.end != null)
            inner.put("end", d.end.longValue());
        if (d.limitMs != null)
            inner.put("limitMs", d.limitMs.longValue());
        if (d.before != null)
            inner.put("before", d.before.longValue());
        inner.put("volume", d.volume);
        inner.put("event", d.event);
        inner.put("groupLast", d.groupLast);
        inner.put("feedId", d.feedId);
        inner.put("origin", d.origin);
        inner.put("commitMs", d.commitMs);
        ObjectNode root;
        if (d.isPlainRows()) {
            root = inner;
        } else {
            root = JSON.createObjectNode();
            root.set("change", inner);
        }
        try {
            return JSON.writeValueAsBytes(root);
        } catch (IOException e) {
            throw new IllegalStateException("failed to encode event JSON", e);
        }
    }

    /** Converts a {@link FeedEvent} into one or more {@link EventData} chunks (at most {@link #MAX_CHUNK_ROWS} rows each). */
    static List<EventData> fromFeedEvent(FeedEvent ev, TsdbClient metaClient) throws TsdbException {
        return fromFeedEvent(ev, metaClient, null);
    }

    static List<EventData> fromFeedEvent(FeedEvent ev, TsdbClient metaClient, StateNameCache stateCache)
            throws TsdbException {
        int vol = ev.cursor().volume();
        long eventNo = ev.cursor().event();
        long feedId = ev.cursor().feedId();
        long commitMs = ev.commitMs();
        long groupLast = ev.groupLast();
        switch (ev.kind()) {
        case ROWS: {
            long[] ts = ev.timestamps();
            Column col = ev.values();
            if (ts == null || col == null || ts.length == 0)
                return List.of();
            ValueType vt = col.type();
            String typeName = typeNameOf(vt);
            String origin = originNameOf(ev.origin());
            int n = ts.length;
            List<EventData> out = new ArrayList<>((n + MAX_CHUNK_ROWS - 1) / MAX_CHUNK_ROWS);
            for (int off = 0; off < n; off += MAX_CHUNK_ROWS) {
                int end = Math.min(n, off + MAX_CHUNK_ROWS);
                List<Long> tlist = new ArrayList<>(end - off);
                List<Object> vlist = new ArrayList<>(end - off);
                for (int i = off; i < end; i++) {
                    tlist.add(ts[i]);
                    vlist.add(extractValue(ev.series(), vt, col, i, metaClient, stateCache));
                }
                out.add(new EventData("rows", ev.name(), typeName, tlist, vlist, null, null, null, null, vol, eventNo,
                        groupLast, feedId, origin, commitMs));
            }
            return out;
        }
        case DELETE: {
            boolean isReplace = ev.origin() == FeedEvent.Origin.REPLACE;
            String op = isReplace ? "replace" : "delete";
            String origin = isReplace ? "REPLACE" : "WAL";
            return List.of(new EventData(op, ev.name(), null, List.of(), List.of(), ev.start(), ev.end(), null, null,
                    vol, eventNo, groupLast, feedId, origin, commitMs));
        }
        case RETENTION: {
            return List.of(new EventData("retention", ev.name(), null, List.of(), List.of(), null, null, ev.limitMs(),
                    null, vol, eventNo, groupLast, feedId, "WAL", commitMs));
        }
        case DROP: {
            return List.of(new EventData("drop", null, null, List.of(), List.of(), null, null, null, ev.end(), vol,
                    eventNo, groupLast, feedId, "WAL", commitMs));
        }
        default:
            return List.of();
        }
    }

    /** Creates the informational {@code resync} record for a volume reset to {@code head}. */
    static EventData resyncEvent(int volume, long headEvent, long feedId, long commitMs) {
        return new EventData("resync", null, null, List.of(), List.of(), null, null, null, null, volume, headEvent,
                headEvent, feedId, "SNAPSHOT", commitMs);
    }

    /** Creates the opening {@code snapshot} range record for one series at reset head H. */
    static EventData snapshotBegin(String seriesName, ValueType type, int volume, long headEvent, long feedId,
            long commitMs) {
        return new EventData("snapshot", seriesName, typeNameOf(type), List.of(), List.of(), Long.MIN_VALUE,
                Long.MAX_VALUE, null, null, volume, headEvent, headEvent, feedId, "SNAPSHOT", commitMs);
    }

    /** Creates one {@code rows} (origin SNAPSHOT) chunk from a streamed query slice {@code [off, end)}. */
    static EventData snapshotRowsChunk(String seriesName, long seriesId, ValueType type, long[] ts, Column col, int off,
            int end, int volume, long headEvent, long feedId, long commitMs, TsdbClient metaClient,
            StateNameCache stateCache) throws TsdbException {
        List<Long> tlist = new ArrayList<>(end - off);
        List<Object> vlist = new ArrayList<>(end - off);
        for (int i = off; i < end; i++) {
            tlist.add(ts[i]);
            vlist.add(extractValue(seriesId, type, col, i, metaClient, stateCache));
        }
        return new EventData("rows", seriesName, typeNameOf(type), tlist, vlist, null, null, null, null, volume,
                headEvent, headEvent, feedId, "SNAPSHOT", commitMs);
    }

    /** Creates the deterministic closing empty {@code rows} (origin SNAPSHOT) sentinel for one series snapshot group. */
    static EventData snapshotEnd(String seriesName, ValueType type, int volume, long headEvent, long feedId,
            long commitMs) {
        return new EventData("rows", seriesName, typeNameOf(type), List.of(), List.of(), null, null, null, null, volume,
                headEvent, headEvent, feedId, "SNAPSHOT", commitMs);
    }

    /** Creates a complete {@code snapshot} group (begin + chunks + closing sentinel) from a materialized {@link ValuePoints}. */
    static List<EventData> snapshotGroup(String seriesName, long seriesId, ValuePoints vp, int volume, long headEvent,
            long feedId, long commitMs, TsdbClient metaClient) throws TsdbException {
        int n = vp.size();
        List<EventData> out = new ArrayList<>(2 + (n + MAX_CHUNK_ROWS - 1) / MAX_CHUNK_ROWS);
        out.add(snapshotBegin(seriesName, vp.type(), volume, headEvent, feedId, commitMs));
        long[] ts = vp.timestamps();
        Column col = vp.values();
        for (int off = 0; off < n; off += MAX_CHUNK_ROWS) {
            int end = Math.min(n, off + MAX_CHUNK_ROWS);
            out.add(snapshotRowsChunk(seriesName, seriesId, vp.type(), ts, col, off, end, volume, headEvent, feedId,
                    commitMs, metaClient, null));
        }
        out.add(snapshotEnd(seriesName, vp.type(), volume, headEvent, feedId, commitMs));
        return out;
    }

    static Object extractValue(long seriesId, ValueType type, Column col, int idx, TsdbClient metaClient,
            StateNameCache stateCache) throws TsdbException {
        if (col.isNull(idx))
            return null;
        switch (type) {
        case FLOAT64:
            return col.doubles()[idx];
        case FLOAT32:
            return col.floats()[idx];
        case INT64:
        case COUNTER:
            return col.longs()[idx];
        case BOOL:
            return col.bools()[idx];
        case STATE: {
            int code = col.states()[idx];
            if (stateCache != null)
                return stateCache.resolve(seriesId, code, metaClient);
            return metaClient != null ? metaClient.stateName(seriesId, code) : Integer.toString(code);
        }
        default:
            return null;
        }
    }

    static String typeNameOf(ValueType t) {
        if (t == null)
            return null;
        switch (t) {
        case FLOAT64:
            return "float64";
        case FLOAT32:
            return "float32";
        case INT64:
            return "int64";
        case COUNTER:
            return "counter";
        case BOOL:
            return "bool";
        case STATE:
            return "state";
        default:
            return "UNKNOWN";
        }
    }

    static String originNameOf(FeedEvent.Origin o) {
        if (o == null)
            return "UNKNOWN";
        switch (o) {
        case WAL:
            return "WAL";
        case BULK:
            return "BULK";
        case REPLACE:
            return "REPLACE";
        default:
            return "UNKNOWN";
        }
    }

    @Override
    public Optional<String> getDestinationTopic() {
        return Optional.of(destinationTopic);
    }

    @Override
    public Optional<String> getKey() {
        return Optional.ofNullable(key);
    }

    @Override
    public Schema<GenericRecord> getSchema() {
        return schema;
    }

    @Override
    public GenericRecord getValue() {
        return value;
    }

    @Override
    public Optional<Long> getEventTime() {
        return Optional.of(eventTime);
    }

    @Override
    public Map<String, String> getProperties() {
        return properties;
    }

    @Override
    public void ack() {
        if (settled.compareAndSet(false, true) && onAck != null)
            onAck.run();
    }

    @Override
    public void fail() {
        if (settled.compareAndSet(false, true) && onFail != null)
            onFail.accept("Pulsar failed record volume=" + volume + " event=" + eventNo);
    }

    private static GenericRecord toMapGenericRecord(EventData d, SchemaType schemaType, byte[] jsonBytes) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("op", d.op);
        m.put("series", d.series);
        m.put("type", d.type);
        m.put("ts", d.ts);
        m.put("value", d.value);
        m.put("start", d.start);
        m.put("end", d.end);
        m.put("limitMs", d.limitMs);
        m.put("before", d.before);
        m.put("volume", d.volume);
        m.put("event", d.event);
        m.put("groupLast", d.groupLast);
        m.put("feedId", d.feedId);
        m.put("origin", d.origin);
        m.put("commitMs", d.commitMs);
        return new MapGenericRecord(m, schemaType, jsonBytes);
    }

    static final class MapGenericRecord implements GenericRecord {
        private final Map<String, Object> fields;
        private final SchemaType schemaType;
        private final byte[] encodedJson;

        MapGenericRecord(Map<String, Object> fields, SchemaType schemaType, byte[] encodedJson) {
            this.fields = Collections.unmodifiableMap(fields);
            this.schemaType = schemaType;
            this.encodedJson = encodedJson;
        }

        byte[] encodedJson() {
            return encodedJson;
        }

        @Override
        public byte[] getSchemaVersion() {
            return null;
        }

        @Override
        public List<Field> getFields() {
            return EVENT_FIELDS;
        }

        @Override
        public Object getField(String fieldName) {
            return fields.get(fieldName);
        }

        @Override
        public SchemaType getSchemaType() {
            return schemaType;
        }

        @Override
        public Object getNativeObject() {
            return encodedJson != null ? encodedJson : fields;
        }
    }

    private static final class EventGenericSchema implements Schema<GenericRecord> {
        private final SchemaInfo info;

        EventGenericSchema(SchemaInfo info) {
            this.info = info;
        }

        @Override
        public byte[] encode(GenericRecord message) {
            if (message instanceof MapGenericRecord mgr && mgr.encodedJson() != null)
                return mgr.encodedJson();
            try {
                return JSON.writeValueAsBytes(message.getNativeObject());
            } catch (IOException e) {
                throw new IllegalStateException("failed to encode record", e);
            }
        }

        @Override
        public SchemaInfo getSchemaInfo() {
            return info;
        }

        @Override
        public Schema<GenericRecord> clone() {
            return new EventGenericSchema(info);
        }
    }

    private static GenericSchema<GenericRecord> tryPulsarGenericAvro() {
        try {
            return Schema.generic(AVRO_SCHEMA_INFO);
        } catch (Throwable t) {
            pulsarAvroInitError = t;
            /* pulsar-client runtime is provided by the broker, not present on standalone compile-only classpath */
            return null;
        }
    }

    /**
     * Builds Avro {@code GenericData.EnumSymbol} instances matching the runtime Avro classes used by Pulsar's
     * {@link GenericSchema} (whether shaded under {@code org.apache.pulsar.shade.org.apache.avro} or unshaded
     * {@code org.apache.avro}), so {@code GenericDatumWriter} encodes enum and nullable-enum-union fields natively.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> buildAvroEnumMap(GenericSchema<GenericRecord> schema, String fieldName,
            boolean nullableUnion) {
        if (schema == null)
            return Map.of();
        try {
            Optional<Object> opt = schema.getNativeSchema();
            if (opt.isEmpty())
                return Map.of();
            Object avroSchema = opt.get();
            ClassLoader cl = avroSchema.getClass().getClassLoader();
            String pkg = avroSchema.getClass().getPackageName();
            /* Resolve methods on public org.apache.avro.Schema / Schema$Field, not package-private RecordSchema. */
            Class<?> schemaCls = Class.forName(pkg + ".Schema", true, cl);
            Class<?> fieldCls = Class.forName(pkg + ".Schema$Field", true, cl);
            Object field = schemaCls.getMethod("getField", String.class).invoke(avroSchema, fieldName);
            Object fieldSchema = fieldCls.getMethod("schema").invoke(field);
            if (nullableUnion) {
                List<?> types = (List<?>) schemaCls.getMethod("getTypes").invoke(fieldSchema);
                fieldSchema = types.get(1);
            }
            List<String> symbols = (List<String>) schemaCls.getMethod("getEnumSymbols").invoke(fieldSchema);
            Class<?> enumSymCls = Class.forName(pkg + ".generic.GenericData$EnumSymbol", true, cl);
            Constructor<?> ctor = enumSymCls.getConstructor(schemaCls, String.class);
            Map<String, Object> out = new HashMap<>();
            for (String sym : symbols)
                out.put(sym, ctor.newInstance(fieldSchema, sym));
            return Collections.unmodifiableMap(out);
        } catch (Throwable t) {
            throw new IllegalStateException("cannot initialize Avro enum symbols for field " + fieldName, t);
        }
    }

    private static String loadSchemaResource() {
        try (InputStream in = FeedEventRecord.class.getResourceAsStream(AVRO_SCHEMA_RESOURCE)) {
            if (in == null)
                throw new IllegalStateException("missing resource " + AVRO_SCHEMA_RESOURCE);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + AVRO_SCHEMA_RESOURCE, e);
        }
    }
}
