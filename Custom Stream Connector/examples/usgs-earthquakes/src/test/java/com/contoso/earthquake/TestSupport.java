package com.contoso.earthquake;

import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/** Test helpers. {@link #validConnectorProps()} is a working config for this connector. */
final class TestSupport {

    static final String TEST_TOPIC = "eventstream-target";

    private TestSupport() {
    }

    /** A minimal, valid connector configuration that does not need any external system. */
    static Map<String, String> validConnectorProps() {
        Map<String, String> props = new HashMap<>();
        props.put(UsgsEarthquakeSourceConnectorConfig.TOPIC_CONFIG, TEST_TOPIC);
        props.put(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG, "demo://local");
        props.put(UsgsEarthquakeSourceConnectorConfig.SOURCE_PARTITIONS_CONFIG, "p0,p1,p2");
        props.put(UsgsEarthquakeSourceConnectorConfig.POLL_INTERVAL_MS_CONFIG, "10");
        return props;
    }

    /** Minimal {@link SourceTaskContext} backed by an in-memory offset map. */
    static SourceTaskContext context(Map<Map<String, ?>, Map<String, Object>> committedOffsets) {
        OffsetStorageReader reader = new OffsetStorageReader() {
            @Override
            public <T> Map<String, Object> offset(Map<String, T> partition) {
                return committedOffsets.get(partition);
            }

            @Override
            public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                Map<Map<String, T>, Map<String, Object>> result = new HashMap<>();
                for (Map<String, T> partition : partitions) {
                    result.put(partition, committedOffsets.get(partition));
                }
                return result;
            }
        };
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return Map.of();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return reader;
            }
        };
    }
}
