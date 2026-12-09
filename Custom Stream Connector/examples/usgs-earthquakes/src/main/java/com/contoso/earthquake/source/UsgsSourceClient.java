package com.contoso.earthquake.source;

import com.contoso.earthquake.UsgsEarthquakeSourceConnectorConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Reads earthquakes from the USGS FDSN event web service
 * (<a href="https://earthquake.usgs.gov/fdsnws/event/1/">earthquake.usgs.gov/fdsnws/event/1</a>), oldest first.
 *
 * <p><b>Position.</b> {@code "<originTimeMillis>|<eventId>"} of the last delivered event. The next request asks for
 * events with an origin time at or after that time and drops everything up to and including the stored
 * (time, id) pair, so events that share a millisecond are neither lost nor repeated.</p>
 *
 * <p><b>First start.</b> With no committed position the region starts {@code start.lookback.minutes} in the past.</p>
 *
 * <p><b>Late events.</b> The position follows origin time, but USGS often publishes an event minutes after it
 * happened. Each request therefore ends {@code read.delay.minutes} before now, so the position does not move past
 * events that may still be published. An event published even later is not picked up, and later revisions of an
 * already delivered event (magnitude updates) are not re-emitted.</p>
 */
public class UsgsSourceClient implements SourceClient {

    static final String QUERY_PATH = "/fdsnws/event/1/query";
    static final String VERSION_PATH = "/fdsnws/event/1/version";
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(20);
    /** Extra rows requested to cover events that share the stored millisecond and are filtered out again. */
    static final int TIE_BUFFER = 20;
    /** USGS rejects queries with a larger limit. */
    static final int MAX_LIMIT = 20_000;
    private static final int MAX_ERROR_BODY = 300;

    private final URI baseUri;
    private final Password apiKey;
    private final double minMagnitude;
    private final Duration startLookback;
    private final Duration readDelay;
    private final Clock clock;
    private final HttpClient http;

    public UsgsSourceClient(UsgsEarthquakeSourceConnectorConfig config) {
        this(config, Clock.systemUTC());
    }

    UsgsSourceClient(UsgsEarthquakeSourceConnectorConfig config, Clock clock) {
        this.baseUri = parseBaseUri(config.sourceEndpoint());
        for (String region : config.sourcePartitions()) {
            if (Region.fromId(region.trim()).isEmpty()) {
                throw new ConfigException(UsgsEarthquakeSourceConnectorConfig.SOURCE_PARTITIONS_CONFIG, region,
                        "Unknown region. Supported: " + String.join(", ", Region.ids()));
            }
        }
        this.apiKey = config.sourceApiKey();
        this.minMagnitude = config.minMagnitude();
        this.startLookback = Duration.ofMinutes(config.startLookbackMinutes());
        this.readDelay = Duration.ofMinutes(config.readDelayMinutes());
        this.clock = clock;
        this.http = HttpClient.newBuilder()
                .connectTimeout(REQUEST_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    private static URI parseBaseUri(String endpoint) {
        String value = endpoint.trim();
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG, endpoint, "Not a valid URL.");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("https") && !scheme.equals("http") || uri.getHost() == null) {
            throw new ConfigException(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG, endpoint,
                    "Must be an http(s) URL such as https://earthquake.usgs.gov");
        }
        return uri;
    }

    @Override
    public void checkConnection() throws Exception {
        HttpResponse<String> response = send(URI.create(baseUri + VERSION_PATH));
        if (response.statusCode() != 200) {
            throw new IOException("HTTP " + response.statusCode() + " from " + baseUri + VERSION_PATH
                    + ". Check that the URL points to a USGS FDSN event service (https://earthquake.usgs.gov).");
        }
    }

    @Override
    public List<SourceItem> fetch(String partition, String afterPosition, int maxItems) {
        Region region = Region.fromId(partition)
                .orElseThrow(() -> new ConnectException("Unknown region '" + partition + "'"));
        Position after = Position.parse(afterPosition);
        long endMillis = clock.millis() - readDelay.toMillis();
        long startMillis = after != null ? after.timeMillis : endMillis - startLookback.toMillis();
        if (startMillis >= endMillis) {
            return List.of();
        }
        int limit = Math.min(MAX_LIMIT, maxItems + TIE_BUFFER);

        URI uri = URI.create(baseUri + QUERY_PATH
                + "?format=geojson&eventtype=earthquake&orderby=time-asc"
                + "&starttime=" + Instant.ofEpochMilli(startMillis)
                + "&endtime=" + Instant.ofEpochMilli(endMillis)
                + "&minmagnitude=" + minMagnitude
                + "&limit=" + limit
                + region.queryParameters());

        HttpResponse<String> response;
        try {
            response = send(uri);
        } catch (IOException e) {
            throw new RetriableException("USGS request failed for region '" + partition + "': " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RetriableException("Interrupted while reading region '" + partition + "'", e);
        }

        int status = response.statusCode();
        if (status == 204) {
            return List.of();
        }
        if (status == 429 || status >= 500) {
            throw new RetriableException("USGS returned HTTP " + status + " for region '" + partition + "'; retrying.");
        }
        if (status != 200) {
            throw new ConnectException("USGS rejected the request for region '" + partition + "' with HTTP " + status
                    + ": " + abbreviate(response.body()));
        }
        return parse(response.body(), after, maxItems);
    }

    static List<SourceItem> parse(String body, Position after, int maxItems) {
        JSONArray features;
        try {
            features = new JSONObject(body).getJSONArray("features");
        } catch (JSONException e) {
            throw new RetriableException("Unexpected response from USGS (not GeoJSON): " + e.getMessage(), e);
        }
        List<SourceItem> items = new ArrayList<>();
        for (int i = 0; i < features.length() && items.size() < maxItems; i++) {
            JSONObject feature = features.getJSONObject(i);
            String id = feature.optString("id", null);
            JSONObject properties = feature.optJSONObject("properties");
            if (id == null || properties == null || properties.isNull("time")) {
                continue;
            }
            Position position = new Position(properties.getLong("time"), id);
            if (after != null && position.compareTo(after) <= 0) {
                continue;
            }
            items.add(new SourceItem(id, position.toString(), Instant.ofEpochMilli(position.timeMillis),
                    feature.toString().getBytes(StandardCharsets.UTF_8)));
        }
        return items;
    }

    private HttpResponse<String> send(URI uri) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(REQUEST_TIMEOUT)
                .header("Accept", "application/json")
                .header("User-Agent", "usgs-earthquake-source-connector (Kafka Connect)")
                .GET();
        if (apiKey != null && !apiKey.value().isBlank()) {
            request.header("X-API-Key", apiKey.value());
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static String abbreviate(String body) {
        if (body == null) {
            return "";
        }
        String oneLine = body.replaceAll("\\s+", " ").trim();
        return oneLine.length() <= MAX_ERROR_BODY ? oneLine : oneLine.substring(0, MAX_ERROR_BODY) + "...";
    }

    @Override
    public void close() {
        // java.net.http.HttpClient has no close() on Java 17; its threads are released when it is unreachable.
    }

    /** Origin time + event id; ordered by time, then id. */
    record Position(long timeMillis, String eventId) implements Comparable<Position> {

        static Position parse(String value) {
            if (value == null || value.isBlank()) {
                return null;
            }
            int sep = value.indexOf('|');
            try {
                if (sep < 0) {
                    return new Position(Long.parseLong(value), "");
                }
                return new Position(Long.parseLong(value.substring(0, sep)), value.substring(sep + 1));
            } catch (NumberFormatException e) {
                throw new ConnectException("Stored offset '" + value + "' is not a USGS position. Was the endpoint "
                        + "changed from demo:// to USGS? Use a new connector name to start fresh.");
            }
        }

        @Override
        public int compareTo(Position other) {
            int byTime = Long.compare(timeMillis, other.timeMillis);
            return byTime != 0 ? byTime : eventId.compareTo(other.eventId);
        }

        @Override
        public String toString() {
            return timeMillis + "|" + eventId;
        }
    }
}
