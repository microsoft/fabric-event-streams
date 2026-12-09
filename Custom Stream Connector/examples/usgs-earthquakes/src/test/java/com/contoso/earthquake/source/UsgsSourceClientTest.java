package com.contoso.earthquake.source;

import com.contoso.earthquake.UsgsEarthquakeSourceConnectorConfig;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests {@link UsgsSourceClient} against a local HTTP server that mimics the USGS FDSN event service. */
class UsgsSourceClientTest {

    private static final Instant NOW = Instant.parse("2026-10-20T12:00:00Z");

    private HttpServer server;
    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final List<String> apiKeys = new CopyOnWriteArrayList<>();
    private volatile int status = 200;
    private volatile String body = featureCollection();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/fdsnws/event/1/version", ex -> respond(ex, 200, "1.14.1"));
        server.createContext("/fdsnws/event/1/query", ex -> {
            queries.add(ex.getRequestURI().getRawQuery());
            String key = ex.getRequestHeaders().getFirst("X-API-Key");
            if (key != null) {
                apiKeys.add(key);
            }
            respond(ex, status, body);
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private static void respond(com.sun.net.httpserver.HttpExchange ex, int code, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(code, code == 204 ? -1 : bytes.length);
        if (code != 204) {
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        }
        ex.close();
    }

    private UsgsSourceClient client(Map<String, String> overrides) {
        Map<String, String> props = new HashMap<>();
        props.put(UsgsEarthquakeSourceConnectorConfig.TOPIC_CONFIG, "t");
        props.put(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG,
                "http://127.0.0.1:" + server.getAddress().getPort() + "/");
        props.put(UsgsEarthquakeSourceConnectorConfig.SOURCE_PARTITIONS_CONFIG, "global,japan");
        props.putAll(overrides);
        return new UsgsSourceClient(new UsgsEarthquakeSourceConnectorConfig(props), Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static String feature(String id, long time, double mag) {
        return "{\"type\":\"Feature\",\"id\":\"" + id + "\",\"properties\":{\"mag\":" + mag + ",\"time\":" + time
                + ",\"place\":\"somewhere\"},\"geometry\":{\"type\":\"Point\",\"coordinates\":[142.1,38.3,10.0]}}";
    }

    private static String featureCollection(String... features) {
        return "{\"type\":\"FeatureCollection\",\"metadata\":{},\"features\":[" + String.join(",", features) + "]}";
    }

    @Test
    void checkConnectionCallsTheVersionEndpoint() throws Exception {
        client(Map.of()).checkConnection();
    }

    @Test
    void firstFetchReadsTheLookbackWindowEndingAtTheReadDelay() {
        body = featureCollection(feature("us1", 1000, 3.1), feature("us2", 2000, 4.2));
        List<SourceItem> items = client(Map.of(
                UsgsEarthquakeSourceConnectorConfig.START_LOOKBACK_MINUTES_CONFIG, "30",
                UsgsEarthquakeSourceConnectorConfig.MIN_MAGNITUDE_CONFIG, "3.0")).fetch("japan", null, 10);

        assertEquals(List.of("us1", "us2"), items.stream().map(SourceItem::key).toList());
        assertEquals("2000|us2", items.get(1).position());
        String q = queries.get(0);
        assertTrue(q.contains("orderby=time-asc"), q);
        // Default read delay of 10 minutes: the 30-minute window ends at 11:50.
        assertTrue(q.contains("starttime=2026-10-20T11:20:00Z"), q);
        assertTrue(q.contains("endtime=2026-10-20T11:50:00Z"), q);
        assertTrue(q.contains("minmagnitude=3.0"), q);
        assertTrue(q.contains("minlatitude=24.0") && q.contains("maxlongitude=146.0"), q);
        assertTrue(q.contains("limit=" + (10 + UsgsSourceClient.TIE_BUFFER)), q);
    }

    @Test
    void waitsForTheReadDelayBeforeReadingNewerEvents() {
        UsgsSourceClient client = client(Map.of(UsgsEarthquakeSourceConnectorConfig.READ_DELAY_MINUTES_CONFIG, "10"));
        String recent = NOW.minus(Duration.ofMinutes(5)).toEpochMilli() + "|us1";

        assertEquals(List.of(), client.fetch("global", recent, 10));
        assertTrue(queries.isEmpty(), "No request until the position is older than the read delay: " + queries);
    }

    @Test
    void globalRegionHasNoBoundingBox() {
        client(Map.of()).fetch("global", null, 10);
        assertTrue(!queries.get(0).contains("minlatitude"), queries.get(0));
    }

    @Test
    void resumesStrictlyAfterThePositionIncludingEventsInTheSameMillisecond() {
        body = featureCollection(feature("a", 5000, 3.0), feature("b", 5000, 3.0), feature("c", 5000, 3.0),
                feature("d", 6000, 3.0));
        List<SourceItem> items = client(Map.of()).fetch("global", "5000|b", 10);

        assertEquals(List.of("c", "d"), items.stream().map(SourceItem::key).toList());
        assertTrue(queries.get(0).contains("starttime=" + Instant.ofEpochMilli(5000)), queries.get(0));
    }

    @Test
    void returnsAtMostMaxItems() {
        body = featureCollection(feature("a", 1, 3.0), feature("b", 2, 3.0), feature("c", 3, 3.0));
        assertEquals(2, client(Map.of()).fetch("global", null, 2).size());
    }

    @Test
    void noContentMeansNoItems() {
        status = 204;
        assertTrue(client(Map.of()).fetch("global", null, 10).isEmpty());
    }

    @Test
    void throttlingAndServerErrorsAreRetriable() {
        for (int code : new int[] {429, 500, 503}) {
            status = code;
            assertThrows(RetriableException.class, () -> client(Map.of()).fetch("global", null, 10), "HTTP " + code);
        }
    }

    @Test
    void badRequestIsPermanent() {
        status = 400;
        body = "Bad Request: limit too large";
        ConnectException e = assertThrows(ConnectException.class, () -> client(Map.of()).fetch("global", null, 10));
        assertTrue(!(e instanceof RetriableException));
        assertTrue(e.getMessage().contains("limit too large"), e.getMessage());
    }

    @Test
    void sendsTheOptionalApiKeyHeader() {
        client(Map.of(UsgsEarthquakeSourceConnectorConfig.SOURCE_API_KEY_CONFIG, "k-123")).fetch("global", null, 10);
        assertEquals(List.of("k-123"), apiKeys);
    }

    @Test
    void rejectsUnknownRegionsAndNonHttpEndpoints() {
        assertThrows(ConfigException.class,
                () -> client(Map.of(UsgsEarthquakeSourceConnectorConfig.SOURCE_PARTITIONS_CONFIG, "global,atlantis")));
        assertThrows(ConfigException.class,
                () -> client(Map.of(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG, "ftp://usgs.gov")));
    }

    @Test
    void positionsOrderByTimeThenId() {
        UsgsSourceClient.Position p = UsgsSourceClient.Position.parse("100|b");
        assertTrue(p.compareTo(UsgsSourceClient.Position.parse("100|a")) > 0);
        assertTrue(p.compareTo(UsgsSourceClient.Position.parse("101|a")) < 0);
        assertEquals("100|b", p.toString());
    }
}
