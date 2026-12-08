package com.example.connector.source;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Synthetic data source used for local testing. Each partition produces an ever-increasing sequence
 * (1, 2, 3, ...) at {@value #ITEMS_PER_SECOND} items per second, which makes offset handling easy to verify:
 * after a restart the sequence must continue without gaps or duplicates.
 */
public class DemoSourceClient implements SourceClient {

    static final int ITEMS_PER_SECOND = 10;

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
            String payload = "{\"partition\":\"" + partition + "\",\"sequence\":" + seq + "}";
            items.add(new SourceItem(id, Long.toString(seq), Instant.ofEpochMilli(clock.millis()),
                    payload.getBytes(StandardCharsets.UTF_8)));
        }
        return items;
    }

    @Override
    public void close() {
        // Nothing to release.
    }
}
