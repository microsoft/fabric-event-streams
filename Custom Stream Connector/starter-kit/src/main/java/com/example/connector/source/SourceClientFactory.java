package com.example.connector.source;

import com.example.connector.StarterSourceConnectorConfig;
import org.apache.kafka.common.config.ConfigException;

/**
 * Creates the {@link SourceClient} for a given configuration.
 *
 * <p>TODO(you): return your own {@link SourceClient} implementation here. Keep the {@code demo://} branch while
 * developing so the local end-to-end test keeps working without a real source.</p>
 */
public final class SourceClientFactory {

    public static final String DEMO_SCHEME = "demo://";

    private SourceClientFactory() {
    }

    public static SourceClient create(StarterSourceConnectorConfig config) {
        String endpoint = config.sourceEndpoint();
        if (endpoint.startsWith(DEMO_SCHEME)) {
            return new DemoSourceClient();
        }
        throw new ConfigException(StarterSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG, endpoint,
                "No SourceClient implemented for this endpoint yet. Implement SourceClient and wire it up in "
                        + "SourceClientFactory.");
    }
}
