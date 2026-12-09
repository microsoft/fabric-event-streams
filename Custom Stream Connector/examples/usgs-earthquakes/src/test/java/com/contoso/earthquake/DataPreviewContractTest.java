package com.contoso.earthquake;

import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Replays how Fabric's data preview runs a custom connector:
 * the connector and ONE task are created in-process, the task starts with NO committed offsets, {@code poll()} is
 * called until 200 records, 1.5 MB or 15 seconds, then both are stopped. Offsets are never committed and
 * {@code commitRecord} is never called. See README "Design the connector settings" > Data preview.
 */
class DataPreviewContractTest {

    static final long MAX_POLLING_MS = 15_000;
    static final int MAX_RECORDS = 200;

    @Test
    void previewProducesRecordsWithinTheLimitsAndStopsCleanly() throws Exception {
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector();
        connector.initialize(new ConnectorContext() {
            @Override
            public void requestTaskReconfiguration() {
            }

            @Override
            public void raiseError(Exception e) {
            }
        });
        connector.start(TestSupport.validConnectorProps());

        List<Map<String, String>> taskConfigs = connector.taskConfigs(1);
        assertFalse(taskConfigs.isEmpty(), "taskConfigs(1) must return at least one config; preview calls get(0)");

        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask();
        task.initialize(TestSupport.context(new HashMap<>())); // no offsets: the task starts as on a first run
        task.start(taskConfigs.get(0));

        List<SourceRecord> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + MAX_POLLING_MS;
        while (records.size() < MAX_RECORDS && System.currentTimeMillis() < deadline) {
            List<SourceRecord> batch = task.poll();
            if (batch != null) {
                records.addAll(batch);
            }
        }
        task.stop();
        connector.stop();

        assertFalse(records.isEmpty(), "preview must return data within " + MAX_POLLING_MS / 1000 + " seconds of starting");
        assertTrue(System.currentTimeMillis() <= deadline + 5_000, "poll() must return promptly so preview can stop");
    }
}
