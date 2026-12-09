package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.source.SourceRecord;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.Map;

/**
 * The ONLY place where {@link SourceRecord}s are created.
 *
 * <p><b>Single topic.</b> The destination (an Eventstream / Event Hubs entity) exposes exactly one topic, and topics
 * cannot be created by the connector. This factory binds the topic once, from the {@code topic} config; callers
 * cannot choose another one. Do not create {@code SourceRecord}s anywhere else and do not route records by topic
 * name (use the record key or a field in the value instead).</p>
 *
 * <p><b>Output format.</b> {@link #DATA_CONVERTER} declares how values are shaped, and it MUST match the package's
 * <i>Data converter</i> setting in Fabric (see README "Choose the output format"):</p>
 * <ul>
 *   <li>{@link DataConverter#JSON}: values are {@link Struct}s with a schema. Use for structured sources (database
 *       rows, API objects, parsed files). Fabric serializes them with {@code JsonConverter}.</li>
 *   <li>{@link DataConverter#PASS_THROUGH}: values are the source's original bytes ({@code BYTES} schema). Use for
 *       sources that already store opaque messages (Event Hubs, Kafka, Kinesis, MQTT, queues), including messages
 *       that happen to contain JSON. Fabric writes the bytes unchanged with {@code ByteArrayConverter}.</li>
 * </ul>
 */
public final class RecordFactory {

    /** Output format of record values. Must match the package's Data converter setting in Fabric. */
    public enum DataConverter {
        /** Structured {@link Struct} values, serialized by {@code JsonConverter}. Fabric: Data converter = JSON. */
        JSON,
        /** Raw bytes, written unchanged by {@code ByteArrayConverter}. Fabric: Data converter = None (pass-through). */
        PASS_THROUGH
    }

    /**
     * USGS returns structured GeoJSON, flattened into the {@link #STRUCT_VALUE_SCHEMA} struct: set the package's Data
     * converter in Fabric to JSON. Switch to {@link DataConverter#PASS_THROUGH} to deliver each USGS GeoJSON feature
     * unchanged with the default Data converter (None), for example to deploy with the REST API alone.
     */
    public static final DataConverter DATA_CONVERTER = DataConverter.JSON;

    public static final String PARTITION_KEY = "partition";
    public static final String POSITION_KEY = "position";

    private static final Schema OPTIONAL_TIMESTAMP_SCHEMA = Timestamp.builder().optional().build();

    /**
     * One earthquake, flattened from a USGS GeoJSON feature
     * (<a href="https://earthquake.usgs.gov/data/comcat/data-eventterms.php">field reference</a>).
     */
    static final Schema STRUCT_VALUE_SCHEMA = SchemaBuilder.struct()
            .name("com.contoso.earthquake.Earthquake")
            .field("id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("region", Schema.STRING_SCHEMA)
            .field("time", Timestamp.SCHEMA)
            .field("updated", OPTIONAL_TIMESTAMP_SCHEMA)
            .field("magnitude", Schema.OPTIONAL_FLOAT64_SCHEMA)
            .field("magnitudeType", Schema.OPTIONAL_STRING_SCHEMA)
            .field("place", Schema.OPTIONAL_STRING_SCHEMA)
            .field("latitude", Schema.OPTIONAL_FLOAT64_SCHEMA)
            .field("longitude", Schema.OPTIONAL_FLOAT64_SCHEMA)
            .field("depthKm", Schema.OPTIONAL_FLOAT64_SCHEMA)
            .field("significance", Schema.OPTIONAL_INT32_SCHEMA)
            .field("felt", Schema.OPTIONAL_INT32_SCHEMA)
            .field("alert", Schema.OPTIONAL_STRING_SCHEMA)
            .field("tsunami", Schema.OPTIONAL_BOOLEAN_SCHEMA)
            .field("status", Schema.OPTIONAL_STRING_SCHEMA)
            .field("network", Schema.OPTIONAL_STRING_SCHEMA)
            .field("eventType", Schema.OPTIONAL_STRING_SCHEMA)
            .field("title", Schema.OPTIONAL_STRING_SCHEMA)
            .field("url", Schema.OPTIONAL_STRING_SCHEMA)
            .build();

    private final String topic;
    private final DataConverter dataConverter;

    public RecordFactory(String topic) {
        this(topic, DATA_CONVERTER);
    }

    RecordFactory(String topic, DataConverter dataConverter) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must be set");
        }
        this.topic = topic;
        this.dataConverter = dataConverter;
    }

    public String topic() {
        return topic;
    }

    /** Source partition map used for offset storage. Must be stable for the lifetime of the connector. */
    public static Map<String, String> sourcePartition(String partition) {
        return Map.of(PARTITION_KEY, partition);
    }

    /** Source offset map. Keep values to String/Number/Boolean so they serialize into the offset store. */
    public static Map<String, String> sourceOffset(String position) {
        return Map.of(POSITION_KEY, position);
    }

    public SourceRecord create(String partition, SourceItem item) {
        Schema valueSchema;
        Object value;
        if (dataConverter == DataConverter.JSON) {
            valueSchema = STRUCT_VALUE_SCHEMA;
            value = toStruct(partition, item);
        } else {
            valueSchema = Schema.OPTIONAL_BYTES_SCHEMA;
            value = item.payload();
        }
        return new SourceRecord(
                sourcePartition(partition),
                sourceOffset(item.position()),
                topic,
                null, // let the producer pick the partition from the key
                Schema.OPTIONAL_STRING_SCHEMA,
                item.key(),
                valueSchema,
                value,
                item.timestamp().toEpochMilli());
    }

    private static Struct toStruct(String partition, SourceItem item) {
        Struct struct = new Struct(STRUCT_VALUE_SCHEMA)
                .put("id", item.key())
                .put("region", partition)
                .put("time", Date.from(item.timestamp()));

        JSONObject feature = parseFeature(item.payload());
        JSONObject p = feature.optJSONObject("properties");
        if (p != null) {
            Long updated = longOrNull(p, "updated");
            struct.put("updated", updated == null ? null : new Date(updated))
                    .put("magnitude", doubleOrNull(p, "mag"))
                    .put("magnitudeType", stringOrNull(p, "magType"))
                    .put("place", stringOrNull(p, "place"))
                    .put("significance", intOrNull(p, "sig"))
                    .put("felt", intOrNull(p, "felt"))
                    .put("alert", stringOrNull(p, "alert"))
                    .put("tsunami", p.isNull("tsunami") ? null : p.optInt("tsunami") != 0)
                    .put("status", stringOrNull(p, "status"))
                    .put("network", stringOrNull(p, "net"))
                    .put("eventType", stringOrNull(p, "type"))
                    .put("title", stringOrNull(p, "title"))
                    .put("url", stringOrNull(p, "url"));
        }
        JSONObject geometry = feature.optJSONObject("geometry");
        JSONArray coordinates = geometry == null ? null : geometry.optJSONArray("coordinates");
        if (coordinates != null) {
            // GeoJSON order: longitude, latitude, depth (km)
            struct.put("longitude", doubleOrNull(coordinates, 0))
                    .put("latitude", doubleOrNull(coordinates, 1))
                    .put("depthKm", doubleOrNull(coordinates, 2));
        }
        return struct;
    }

    private static JSONObject parseFeature(byte[] payload) {
        if (payload == null) {
            return new JSONObject();
        }
        try {
            return new JSONObject(new String(payload, StandardCharsets.UTF_8));
        } catch (JSONException e) {
            return new JSONObject();
        }
    }

    private static String stringOrNull(JSONObject o, String key) {
        return o.isNull(key) ? null : o.get(key).toString();
    }

    private static Double doubleOrNull(JSONObject o, String key) {
        double v = o.optDouble(key);
        return Double.isNaN(v) ? null : v;
    }

    private static Double doubleOrNull(JSONArray a, int index) {
        double v = a.optDouble(index);
        return Double.isNaN(v) ? null : v;
    }

    private static Long longOrNull(JSONObject o, String key) {
        return o.isNull(key) || !(o.get(key) instanceof Number n) ? null : n.longValue();
    }

    private static Integer intOrNull(JSONObject o, String key) {
        return o.isNull(key) || !(o.get(key) instanceof Number n) ? null : n.intValue();
    }
}
