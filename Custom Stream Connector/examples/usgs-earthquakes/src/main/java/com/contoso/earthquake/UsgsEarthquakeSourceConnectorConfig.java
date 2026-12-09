package com.contoso.earthquake;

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
 * Configuration of the USGS earthquake source connector.
 *
 * <p>Platform rules (see README "Platform constraints"):</p>
 * <ul>
 *   <li>{@link #TOPIC_CONFIG} is required. The destination has exactly ONE topic and every record must be sent to
 *       it.</li>
 *   <li>Do not define keys that the platform owns: {@code name}, {@code connector.class}, {@code tasks.max},
 *       {@code key.converter*}, {@code value.converter*}, {@code header.converter*}, {@code transforms*},
 *       {@code predicates*}, {@code errors.*}, {@code topic.creation.*}, {@code producer.override.*},
 *       {@code consumer.override.*}, {@code admin.override.*}, {@code azure.connector.*}.</li>
 *   <li>Any credential (password, key, token, connection string) must be {@link Type#PASSWORD}.</li>
 * </ul>
 */
public class UsgsEarthquakeSourceConnectorConfig extends AbstractConfig {

    private static final String GROUP_DESTINATION = "Destination";
    private static final String GROUP_SOURCE = "Source";
    private static final String GROUP_PERFORMANCE = "Performance";

    // ---- Destination ----------------------------------------------------------------------------------------
    public static final String TOPIC_CONFIG = "topic";
    private static final String TOPIC_DOC =
            "Name of the destination topic (the Eventstream's event hub). All records are written to this topic. "
                    + "In Fabric: ${es_topic}.";

    // ---- Source: USGS Earthquake Hazards Program FDSN event web service --------------------------------------
    public static final String SOURCE_ENDPOINT_CONFIG = "source.endpoint";
    private static final String SOURCE_ENDPOINT_DOC =
            "Base URL of the USGS FDSN event service, for example 'https://earthquake.usgs.gov' (in Fabric: "
                    + "${server}). Use 'demo://' to run the built-in synthetic earthquake generator.";

    public static final String SOURCE_API_KEY_CONFIG = "source.api.key";
    private static final String SOURCE_API_KEY_DOC =
            "Optional API key, sent as the 'X-API-Key' header. The public USGS service does not need one; set it to "
                    + "${key} only if your Fabric connection uses API key authentication or a gateway requires it.";

    public static final String SOURCE_PARTITIONS_CONFIG = "regions";
    private static final String SOURCE_PARTITIONS_DOC =
            "Comma-separated list of regions to read. Each region is an independent source partition with its own "
                    + "offset and is read by exactly one task. Supported: global, conus, alaska, hawaii, japan, "
                    + "indonesia, chile, mediterranean, newzealand. Regions may overlap (for example 'global' and "
                    + "'japan'); every record carries its region.";

    public static final String MIN_MAGNITUDE_CONFIG = "min.magnitude";
    private static final String MIN_MAGNITUDE_DOC = "Only earthquakes with at least this magnitude are emitted.";
    public static final double MIN_MAGNITUDE_DEFAULT = 2.5;

    public static final String START_LOOKBACK_MINUTES_CONFIG = "start.lookback.minutes";
    private static final String START_LOOKBACK_MINUTES_DOC =
            "On the very first start of a region (no committed offset yet), also emit earthquakes that happened up "
                    + "to this many minutes in the past. 0 emits new earthquakes only.";
    public static final int START_LOOKBACK_MINUTES_DEFAULT = 60;

    public static final String READ_DELAY_MINUTES_CONFIG = "read.delay.minutes";
    private static final String READ_DELAY_MINUTES_DOC =
            "Only read earthquakes that happened at least this many minutes ago. USGS often publishes an event "
                    + "minutes after it happened; the connector moves forward by event time, so an event published "
                    + "after the connector has passed its time would be missed. A larger delay misses fewer events "
                    + "but delivers them later. 0 reads up to now.";
    public static final int READ_DELAY_MINUTES_DEFAULT = 10;

    public static final String PARTITION_DISCOVERY_INTERVAL_MS_CONFIG = "partition.discovery.interval.ms";
    private static final String PARTITION_DISCOVERY_INTERVAL_MS_DOC =
            "How often the connector checks the source for added or removed partitions and rebalances the tasks. "
                    + "0 disables periodic discovery. Regions are a fixed list, so this is not used by the USGS source.";
    public static final long PARTITION_DISCOVERY_INTERVAL_MS_DEFAULT = 60_000L;

    // ---- Performance ----------------------------------------------------------------------------------------
    public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
    private static final String POLL_INTERVAL_MS_DOC =
            "How long a task waits before asking the source again when the previous request returned no new "
                    + "earthquakes. USGS refreshes its catalog about once a minute.";
    public static final long POLL_INTERVAL_MS_DEFAULT = 30_000L;

    public static final String BATCH_MAX_RECORDS_CONFIG = "batch.max.records";
    private static final String BATCH_MAX_RECORDS_DOC =
            "Maximum number of earthquakes a task fetches per region in a single request.";
    public static final int BATCH_MAX_RECORDS_DEFAULT = 200;

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOPIC_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, new ConfigDef.NonEmptyStringWithoutControlChars(),
                    Importance.HIGH, TOPIC_DOC, GROUP_DESTINATION, 1, Width.MEDIUM, "Destination topic")
            .define(SOURCE_ENDPOINT_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, new ConfigDef.NonEmptyString(),
                    Importance.HIGH, SOURCE_ENDPOINT_DOC, GROUP_SOURCE, 1, Width.LONG, "USGS service URL")
            .define(SOURCE_API_KEY_CONFIG, Type.PASSWORD, null,
                    Importance.LOW, SOURCE_API_KEY_DOC, GROUP_SOURCE, 2, Width.LONG, "API key (optional)")
            .define(SOURCE_PARTITIONS_CONFIG, Type.LIST, "global", nonEmptyList(),
                    Importance.HIGH, SOURCE_PARTITIONS_DOC, GROUP_SOURCE, 3, Width.LONG, "Regions")
            .define(MIN_MAGNITUDE_CONFIG, Type.DOUBLE, MIN_MAGNITUDE_DEFAULT, ConfigDef.Range.between(-2.0, 10.0),
                    Importance.MEDIUM, MIN_MAGNITUDE_DOC, GROUP_SOURCE, 4, Width.SHORT, "Minimum magnitude")
            .define(START_LOOKBACK_MINUTES_CONFIG, Type.INT, START_LOOKBACK_MINUTES_DEFAULT,
                    ConfigDef.Range.between(0, 43_200), Importance.MEDIUM, START_LOOKBACK_MINUTES_DOC,
                    GROUP_SOURCE, 5, Width.SHORT, "Initial lookback (minutes)")
            .define(READ_DELAY_MINUTES_CONFIG, Type.INT, READ_DELAY_MINUTES_DEFAULT,
                    ConfigDef.Range.between(0, 1_440), Importance.MEDIUM, READ_DELAY_MINUTES_DOC,
                    GROUP_SOURCE, 6, Width.SHORT, "Read delay (minutes)")
            .define(PARTITION_DISCOVERY_INTERVAL_MS_CONFIG, Type.LONG, PARTITION_DISCOVERY_INTERVAL_MS_DEFAULT,
                    ConfigDef.Range.between(0L, 86_400_000L), Importance.LOW, PARTITION_DISCOVERY_INTERVAL_MS_DOC,
                    GROUP_SOURCE, 7, Width.SHORT, "Partition discovery interval (ms)")
            .define(POLL_INTERVAL_MS_CONFIG, Type.LONG, POLL_INTERVAL_MS_DEFAULT, ConfigDef.Range.between(10L, 3_600_000L),
                    Importance.LOW, POLL_INTERVAL_MS_DOC, GROUP_PERFORMANCE, 1, Width.SHORT, "Poll interval (ms)")
            .define(BATCH_MAX_RECORDS_CONFIG, Type.INT, BATCH_MAX_RECORDS_DEFAULT, ConfigDef.Range.between(1, 10_000),
                    Importance.LOW, BATCH_MAX_RECORDS_DOC, GROUP_PERFORMANCE, 2, Width.SHORT, "Max records per request");

    public UsgsEarthquakeSourceConnectorConfig(Map<String, String> props) {
        this(CONFIG_DEF, props);
    }

    protected UsgsEarthquakeSourceConnectorConfig(ConfigDef definition, Map<String, String> props) {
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

    public double minMagnitude() {
        return getDouble(MIN_MAGNITUDE_CONFIG);
    }

    public int startLookbackMinutes() {
        return getInt(START_LOOKBACK_MINUTES_CONFIG);
    }

    public int readDelayMinutes() {
        return getInt(READ_DELAY_MINUTES_CONFIG);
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
