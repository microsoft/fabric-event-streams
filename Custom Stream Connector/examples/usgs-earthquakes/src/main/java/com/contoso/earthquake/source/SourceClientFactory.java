package com.contoso.earthquake.source;

import com.contoso.earthquake.UsgsEarthquakeSourceConnectorConfig;

/**
 * Creates the {@link SourceClient} for a given configuration: {@code demo://} → synthetic earthquakes for local
 * tests, anything else → the USGS FDSN event service.
 */
public final class SourceClientFactory {

    public static final String DEMO_SCHEME = "demo://";

    private SourceClientFactory() {
    }

    public static SourceClient create(UsgsEarthquakeSourceConnectorConfig config) {
        if (config.sourceEndpoint().startsWith(DEMO_SCHEME)) {
            return new DemoSourceClient();
        }
        return new UsgsSourceClient(config);
    }
}
