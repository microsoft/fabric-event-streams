package com.contoso.earthquake;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.converters.ByteArrayConverter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Executable version of the README "Platform constraints". These tests encode what the managed service
 * requires from ANY custom source connector. Keep them passing; do not weaken them to make a change compile.
 */
class PlatformContractTest {

    /** Eventstream's max event size is set per eventstream (1-20 MB); 4 MB is the assumed default. */
    private static final int MAX_EVENT_BYTES = 4 * 1024 * 1024;

    private static final Set<String> RESERVED_KEYS = Set.of(
            "name", "connector.class", "tasks.max", "key.converter", "value.converter", "header.converter",
            "transforms", "predicates", "config.action.reload", "exactly.once.support", "transaction.boundary",
            "offsets.storage.topic");

    private static final List<String> RESERVED_PREFIXES = List.of(
            "key.converter.", "value.converter.", "header.converter.", "transforms.", "predicates.", "errors.",
            "topic.creation.", "producer.override.", "consumer.override.", "admin.override.", "azure.connector.");

    private static final Pattern SECRET_LIKE = Pattern.compile(
            "(password|passwd|secret|token|api[._-]?key|access[._-]?key|private[._-]?key|credential|"
                    + "connection[._-]?string|sas)", Pattern.CASE_INSENSITIVE);

    @Test
    void connectorIsDiscoverableViaServiceLoader() {
        List<String> found = new ArrayList<>();
        ServiceLoader.load(SourceConnector.class).forEach(c -> found.add(c.getClass().getName()));
        assertTrue(found.contains(UsgsEarthquakeSourceConnector.class.getName()),
                "META-INF/services/org.apache.kafka.connect.source.SourceConnector must list the connector class. Found: " + found);
    }

    @Test
    void configDefIsAvailableWithoutStart() {
        ConfigDef def = new UsgsEarthquakeSourceConnector().config();
        assertNotNull(def, "config() must work on a freshly constructed connector");
        assertFalse(def.configKeys().isEmpty());
    }

    @Test
    void topicIsARequiredStringConfig() {
        ConfigDef.ConfigKey topic = new UsgsEarthquakeSourceConnector().config().configKeys().get(UsgsEarthquakeSourceConnectorConfig.TOPIC_CONFIG);
        assertNotNull(topic, "A 'topic' config is required: the service does not inject the destination topic");
        assertEquals(ConfigDef.Type.STRING, topic.type);
        assertEquals(ConfigDef.NO_DEFAULT_VALUE, topic.defaultValue, "'topic' must not have a default value");
    }

    @Test
    void doesNotDefinePlatformReservedKeys() {
        for (String key : new UsgsEarthquakeSourceConnector().config().names()) {
            assertFalse(RESERVED_KEYS.contains(key), "Config key is reserved by the platform: " + key);
            for (String prefix : RESERVED_PREFIXES) {
                assertFalse(key.startsWith(prefix), "Config key uses a platform-reserved prefix '" + prefix + "': " + key);
            }
        }
    }

    @Test
    void secretsAreDeclaredAsPassword() {
        for (ConfigDef.ConfigKey key : new UsgsEarthquakeSourceConnector().config().configKeys().values()) {
            if (SECRET_LIKE.matcher(key.name).find()) {
                assertEquals(ConfigDef.Type.PASSWORD, key.type,
                        "Config '" + key.name + "' looks like a secret and must be ConfigDef.Type.PASSWORD");
            }
        }
    }

    @Test
    void everyConfigHasDocumentationAndDisplayName() {
        for (ConfigDef.ConfigKey key : new UsgsEarthquakeSourceConnector().config().configKeys().values()) {
            assertTrue(key.documentation != null && !key.documentation.isBlank(), "Missing documentation: " + key.name);
            assertTrue(key.displayName != null && !key.displayName.equals(key.name), "Missing display name: " + key.name);
            assertNotNull(key.group, "Missing group: " + key.name);
        }
    }

    @Test
    void validateReportsErrorsInsteadOfThrowing() {
        Config result = new UsgsEarthquakeSourceConnector().validate(Map.of());
        ConfigValue topic = result.configValues().stream()
                .filter(v -> v.name().equals(UsgsEarthquakeSourceConnectorConfig.TOPIC_CONFIG))
                .findFirst().orElseThrow();
        assertFalse(topic.errorMessages().isEmpty(), "Missing 'topic' must be reported as a validation error");
    }

    @Test
    void validConfigPassesValidation() {
        Config result = new UsgsEarthquakeSourceConnector().validate(TestSupport.validConnectorProps());
        for (ConfigValue value : result.configValues()) {
            assertTrue(value.errorMessages().isEmpty(), value.name() + ": " + value.errorMessages());
        }
    }

    @Test
    void taskConfigsRespectMaxTasksAndAssignEachPartitionOnce() {
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector();
        connector.start(TestSupport.validConnectorProps());
        for (int maxTasks = 1; maxTasks <= 5; maxTasks++) {
            List<Map<String, String>> configs = connector.taskConfigs(maxTasks);
            assertTrue(configs.size() >= 1 && configs.size() <= maxTasks, "maxTasks=" + maxTasks + " got " + configs.size());

            List<String> assigned = new ArrayList<>();
            for (Map<String, String> c : configs) {
                assigned.addAll(new UsgsEarthquakeSourceTaskConfig(c).taskPartitions());
            }
            assertEquals(new HashSet<>(assigned).size(), assigned.size(), "A partition is assigned to more than one task");
            assertEquals(Set.of("p0", "p1", "p2"), new HashSet<>(assigned));
        }
        connector.stop();
    }

    @Test
    void allRecordsGoToTheSingleConfiguredTopicAndFitInAnEvent() throws Exception {
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector();
        connector.start(TestSupport.validConnectorProps());

        Converter converter = converterFor(RecordFactory.DATA_CONVERTER);

        List<SourceRecord> records = new ArrayList<>();
        for (Map<String, String> taskConfig : connector.taskConfigs(2)) {
            SourceTask task = (SourceTask) connector.taskClass().getDeclaredConstructor().newInstance();
            task.initialize(TestSupport.context(new HashMap<>()));
            task.start(taskConfig);
            long deadline = System.currentTimeMillis() + 1500;
            while (System.currentTimeMillis() < deadline) {
                List<SourceRecord> batch = task.poll();
                if (batch != null) {
                    records.addAll(batch);
                }
            }
            task.stop();
        }
        connector.stop();

        assertFalse(records.isEmpty(), "Expected the connector to produce records with the test config");
        for (SourceRecord record : records) {
            assertEquals(TestSupport.TEST_TOPIC, record.topic(),
                    "Every record must go to the configured topic; the destination has exactly one topic");
            assertNull(record.kafkaPartition(),
                    "Do not hard-code destination partitions; the partition count is owned by the destination. Use the record key.");
            assertOffsetMapIsSerializable("sourcePartition", record.sourcePartition());
            assertOffsetMapIsSerializable("sourceOffset", record.sourceOffset());
            assertValueShapeMatchesDataConverter(record);

            // Throws DataException on a mismatch, exactly like the managed runtime would.
            byte[] value = converter.fromConnectData(record.topic(), record.valueSchema(), record.value());
            assertTrue(value == null || value.length < MAX_EVENT_BYTES, "Serialized record exceeds 4 MB: " + value.length);
        }
    }

    @Test
    void fabricSourceDeclaresTheMatchingDataConverter() throws Exception {
        String expected = RecordFactory.DATA_CONVERTER == RecordFactory.DataConverter.JSON ? "JSON" : "None";
        JsonNode fabricSource = new ObjectMapper().readTree(Path.of("local/fabric-source.json").toFile());
        assertEquals(expected, fabricSource.path("dataConverter").asText(),
                "local/fabric-source.json dataConverter must be " + expected + " to match RecordFactory.DATA_CONVERTER="
                        + RecordFactory.DATA_CONVERTER + ". Set the package's Data converter component in Fabric to the same value.");
    }

    /** The value converter the service uses for each Data converter component setting. */
    static Converter converterFor(RecordFactory.DataConverter dataConverter) {
        Converter converter;
        Map<String, String> config = new HashMap<>();
        config.put("converter.type", "value");
        if (dataConverter == RecordFactory.DataConverter.JSON) {
            converter = new JsonConverter();
            config.put("schemas.enable", "true");
            config.put("decimal.format", "BASE64");
        } else {
            converter = new ByteArrayConverter();
        }
        converter.configure(config, false);
        return converter;
    }

    private static void assertValueShapeMatchesDataConverter(SourceRecord record) {
        Schema schema = record.valueSchema();
        if (RecordFactory.DATA_CONVERTER == RecordFactory.DataConverter.PASS_THROUGH) {
            assertTrue(schema == null || schema.type() == Schema.Type.BYTES,
                    "PASS_THROUGH requires byte[] values with a BYTES schema; ByteArrayConverter rejects " + schema);
        } else {
            assertNotNull(schema, "JSON requires a value schema");
            assertNotEquals(Schema.Type.BYTES, schema.type(),
                    "Raw bytes with the JSON converter arrive Base64-encoded. Use DataConverter.PASS_THROUGH for byte-oriented sources.");
        }
    }

    private static void assertOffsetMapIsSerializable(String what, Map<String, ?> map) {
        if (map == null || map.isEmpty()) {
            fail(what + " must be a non-empty map so the task can resume after a restart");
        }
        for (Map.Entry<String, ?> e : map.entrySet()) {
            Object v = e.getValue();
            assertTrue(v == null || v instanceof String || v instanceof Number || v instanceof Boolean,
                    what + "." + e.getKey() + " must be a String, Number or Boolean, got " + v.getClass());
        }
    }
}
