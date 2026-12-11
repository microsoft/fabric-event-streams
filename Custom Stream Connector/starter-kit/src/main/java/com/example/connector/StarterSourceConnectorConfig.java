package com.example.connector;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.util.List;
import java.util.Map;

/**
 * Connector configuration.
 *
 * <p>The {@link ConfigDef} returned by {@link #configDef()} is what the service shows to the user when they
 * create the connector: {@code displayName}, {@code group}, {@code orderInGroup}, {@code width} and
 * {@code documentation} are all surfaced, and {@link Type#PASSWORD} keys are treated as secrets. Fill them in
 * carefully.</p>
 *
 * <p>Platform rules (see README "Platform constraints"):</p>
 * <ul>
 *   <li>{@link #TOPIC_CONFIG} is required. The eventstream has exactly ONE topic and every record must be sent to
 *       it.</li>
 *   <li>Do not define keys that the platform owns: {@code name}, {@code connector.class}, {@code tasks.max},
 *       {@code key.converter*}, {@code value.converter*}, {@code header.converter*}, {@code transforms*},
 *       {@code predicates*}, {@code errors.*}, {@code topic.creation.*}, {@code producer.override.*},
 *       {@code consumer.override.*}, {@code admin.override.*}, {@code azure.connector.*}.</li>
 *   <li>Any credential (password, key, token, connection string) must be {@link Type#PASSWORD}.</li>
 * </ul>
 */
public class StarterSourceConnectorConfig extends AbstractConfig {

    private static final String GROUP_EVENTSTREAM = "Eventstream";
    private static final String GROUP_SOURCE = "Source";
    private static final String GROUP_PERFORMANCE = "Performance";

    // ---- Eventstream ----------------------------------------------------------------------------------------
    public static final String TOPIC_CONFIG = "topic";
    private static final String TOPIC_DOC =
            "Name of the eventstream topic (the eventstream's event hub). All records are written to this topic.";

    // ---- Source (TODO(you): replace with the settings your data source needs) --------------------------------
    public static final String SOURCE_ENDPOINT_CONFIG = "source.endpoint";
    private static final String SOURCE_ENDPOINT_DOC =
            "Endpoint of the data source. Use 'demo://' to run the built-in synthetic data generator.";

    public static final String SOURCE_API_KEY_CONFIG = "source.api.key";
    private static final String SOURCE_API_KEY_DOC =
            "Credential for the data source. Declared as PASSWORD so it is treated as a secret.";

    public static final String SOURCE_PARTITIONS_CONFIG = "source.partitions";
    private static final String SOURCE_PARTITIONS_DOC =
            "Comma-separated list of logical source partitions to read (for example table or shard names). "
                    + "Partitions are distributed across tasks. Must be stable across restarts. Ignored when the "
                    + "source can discover its partitions itself.";

    public static final String PARTITION_DISCOVERY_INTERVAL_MS_CONFIG = "partition.discovery.interval.ms";
    private static final String PARTITION_DISCOVERY_INTERVAL_MS_DOC =
            "How often the connector checks the source for added or removed partitions and rebalances the tasks. "
                    + "0 disables periodic discovery. Only used by sources that can discover their partitions.";
    public static final long PARTITION_DISCOVERY_INTERVAL_MS_DEFAULT = 60_000L;

    // ---- Performance ----------------------------------------------------------------------------------------
    public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
    private static final String POLL_INTERVAL_MS_DOC =
            "How long a task waits before polling the source again when the previous poll returned no data.";
    public static final long POLL_INTERVAL_MS_DEFAULT = 1000L;

    public static final String BATCH_MAX_RECORDS_CONFIG = "batch.max.records";
    private static final String BATCH_MAX_RECORDS_DOC =
            "Maximum number of records a task fetches per source partition in a single poll.";
    public static final int BATCH_MAX_RECORDS_DEFAULT = 100;

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOPIC_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, new ConfigDef.NonEmptyStringWithoutControlChars(),
                    Importance.HIGH, TOPIC_DOC, GROUP_EVENTSTREAM, 1, Width.MEDIUM, "Eventstream topic")
            .define(SOURCE_ENDPOINT_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, new ConfigDef.NonEmptyString(),
                    Importance.HIGH, SOURCE_ENDPOINT_DOC, GROUP_SOURCE, 1, Width.LONG, "Source endpoint")
            .define(SOURCE_API_KEY_CONFIG, Type.PASSWORD, null,
                    Importance.HIGH, SOURCE_API_KEY_DOC, GROUP_SOURCE, 2, Width.LONG, "Source API key")
            .define(SOURCE_PARTITIONS_CONFIG, Type.LIST, "p0,p1", nonEmptyList(),
                    Importance.MEDIUM, SOURCE_PARTITIONS_DOC, GROUP_SOURCE, 3, Width.LONG, "Source partitions")
            .define(PARTITION_DISCOVERY_INTERVAL_MS_CONFIG, Type.LONG, PARTITION_DISCOVERY_INTERVAL_MS_DEFAULT,
                    ConfigDef.Range.between(0L, 86_400_000L), Importance.LOW, PARTITION_DISCOVERY_INTERVAL_MS_DOC,
                    GROUP_SOURCE, 4, Width.SHORT, "Partition discovery interval (ms)")
            .define(POLL_INTERVAL_MS_CONFIG, Type.LONG, POLL_INTERVAL_MS_DEFAULT, ConfigDef.Range.between(10L, 3_600_000L),
                    Importance.LOW, POLL_INTERVAL_MS_DOC, GROUP_PERFORMANCE, 1, Width.SHORT, "Poll interval (ms)")
            .define(BATCH_MAX_RECORDS_CONFIG, Type.INT, BATCH_MAX_RECORDS_DEFAULT, ConfigDef.Range.between(1, 10_000),
                    Importance.LOW, BATCH_MAX_RECORDS_DOC, GROUP_PERFORMANCE, 2, Width.SHORT, "Max records per batch");

    public StarterSourceConnectorConfig(Map<String, String> props) {
        this(CONFIG_DEF, props);
    }

    protected StarterSourceConnectorConfig(ConfigDef definition, Map<String, String> props) {
        super(definition, props);
    }

    public static ConfigDef configDef() {
        return CONFIG_DEF;
    }

    public String topic() {
        return getString(TOPIC_CONFIG);
    }

    public String sourceEndpoint() {
        return getString(SOURCE_ENDPOINT_CONFIG);
    }

    /** May be {@code null}. Never log the value. */
    public Password sourceApiKey() {
        return getPassword(SOURCE_API_KEY_CONFIG);
    }

    public List<String> sourcePartitions() {
        return getList(SOURCE_PARTITIONS_CONFIG);
    }

    public long pollIntervalMs() {
        return getLong(POLL_INTERVAL_MS_CONFIG);
    }

    public long partitionDiscoveryIntervalMs() {
        return getLong(PARTITION_DISCOVERY_INTERVAL_MS_CONFIG);
    }

    public int batchMaxRecords() {
        return getInt(BATCH_MAX_RECORDS_CONFIG);
    }

    private static ConfigDef.Validator nonEmptyList() {
        return ConfigDef.LambdaValidator.with(
                (name, value) -> {
                    List<?> list = (List<?>) value;
                    if (list == null || list.isEmpty() || list.stream().anyMatch(v -> v.toString().isBlank())) {
                        throw new ConfigException(name, value, "Must be a non-empty list without blank entries.");
                    }
                },
                () -> "non-empty list");
    }
}
