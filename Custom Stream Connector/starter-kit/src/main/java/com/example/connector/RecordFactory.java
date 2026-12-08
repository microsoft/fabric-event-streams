package com.example.connector;

import com.example.connector.source.SourceItem;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.source.SourceRecord;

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

    /** TODO(you): pick the output format for your source. */
    public static final DataConverter DATA_CONVERTER = DataConverter.JSON;

    public static final String PARTITION_KEY = "partition";
    public static final String POSITION_KEY = "position";

    /** Value schema for {@link DataConverter#JSON}. TODO(you): replace with the fields of your data. */
    static final Schema STRUCT_VALUE_SCHEMA = SchemaBuilder.struct()
            .name("com.example.connector.Event")
            .field("id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("sourcePartition", Schema.STRING_SCHEMA)
            .field("eventTime", Timestamp.SCHEMA)
            .field("payload", Schema.OPTIONAL_STRING_SCHEMA)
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
        return new Struct(STRUCT_VALUE_SCHEMA)
                .put("id", item.key())
                .put("sourcePartition", partition)
                .put("eventTime", Date.from(item.timestamp()))
                .put("payload", item.payload() == null ? null : new String(item.payload(), StandardCharsets.UTF_8));
    }
}
