package com.contoso.earthquake.source;

import org.json.JSONArray;
import org.json.JSONObject;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Synthetic earthquakes for local testing, in the same GeoJSON shape as the USGS service. Each partition produces
 * an ever-increasing sequence (1, 2, 3, ...) at {@value #ITEMS_PER_SECOND} events per second, which makes offset
 * handling easy to verify: after a restart the sequence must continue without gaps. Values are derived from the
 * sequence number, so the same event always has the same content.
 */
public class DemoSourceClient implements SourceClient {

    static final int ITEMS_PER_SECOND = 10;
    private static final String[] PLACES = {
        "12 km SW of Ridgecrest, CA", "45 km E of Hualien City, Taiwan", "Fox Islands, Aleutian Islands, Alaska",
        "8 km NNE of Pahala, Hawaii", "off the east coast of Honshu, Japan", "Kepulauan Talaud, Indonesia"
    };

    private final Clock clock;
    private final long startMillis;
    /** Sequence each partition had already reached when this client first saw it (0 on a fresh start). */
    private final Map<String, Long> baselines = new ConcurrentHashMap<>();

    public DemoSourceClient() {
        this(Clock.systemUTC());
    }

    DemoSourceClient(Clock clock) {
        this.clock = clock;
        this.startMillis = clock.millis();
    }

    @Override
    public void checkConnection() {
        // Nothing to check for synthetic data.
    }

    @Override
    public List<SourceItem> fetch(String partition, String afterPosition, int maxItems) {
        long last = afterPosition == null ? 0L : Long.parseLong(afterPosition);
        // Anchor production to where the partition resumed, so that a restarted task keeps producing immediately.
        long baseline = baselines.computeIfAbsent(partition, p -> last);
        long available = baseline + 1 + (clock.millis() - startMillis) * ITEMS_PER_SECOND / 1000;
        long end = Math.min(available, last + maxItems);

        List<SourceItem> items = new ArrayList<>();
        for (long seq = last + 1; seq <= end; seq++) {
            String id = partition + "-" + seq;
            long time = clock.millis();
            items.add(new SourceItem(id, Long.toString(seq), Instant.ofEpochMilli(time),
                    feature(id, partition, seq, time).getBytes(StandardCharsets.UTF_8)));
        }
        return items;
    }

    private static String feature(String id, String partition, long seq, long time) {
        Random random = new Random(partition.hashCode() * 31L + seq);
        double magnitude = Math.round((1.0 + random.nextDouble() * 6.0) * 10.0) / 10.0;
        JSONObject properties = new JSONObject()
                .put("mag", magnitude)
                .put("place", PLACES[random.nextInt(PLACES.length)])
                .put("time", time)
                .put("updated", time)
                .put("url", "https://earthquake.usgs.gov/earthquakes/eventpage/" + id)
                .put("felt", magnitude >= 4.0 ? random.nextInt(500) : JSONObject.NULL)
                .put("alert", magnitude >= 6.5 ? "yellow" : JSONObject.NULL)
                .put("status", "automatic")
                .put("tsunami", magnitude >= 6.5 ? 1 : 0)
                .put("sig", (int) (magnitude * 100))
                .put("net", "demo")
                .put("magType", "ml")
                .put("type", "earthquake")
                .put("title", "M " + magnitude + " - demo sequence " + seq);
        JSONObject geometry = new JSONObject()
                .put("type", "Point")
                .put("coordinates", new JSONArray()
                        .put(Math.round((random.nextDouble() * 360.0 - 180.0) * 1e4) / 1e4)
                        .put(Math.round((random.nextDouble() * 140.0 - 70.0) * 1e4) / 1e4)
                        .put(Math.round(random.nextDouble() * 700.0 * 100.0) / 100.0));
        return new JSONObject()
                .put("type", "Feature")
                .put("id", id)
                .put("properties", properties)
                .put("geometry", geometry)
                .toString();
    }

    @Override
    public void close() {
        // Nothing to release.
    }
}
