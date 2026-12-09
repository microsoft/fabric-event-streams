package com.contoso.earthquake;

import com.contoso.earthquake.source.DemoSourceClient;
import com.contoso.earthquake.source.SourceClient;
import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class UsgsEarthquakeSourceTaskTest {

    private static Map<String, String> taskProps(String partitions, long pollIntervalMs) {
        Map<String, String> props = TestSupport.validConnectorProps();
        props.put(UsgsEarthquakeSourceConnectorConfig.POLL_INTERVAL_MS_CONFIG, Long.toString(pollIntervalMs));
        props.put(UsgsEarthquakeSourceTaskConfig.TASK_PARTITIONS_CONFIG, partitions);
        return props;
    }

    @Test
    void startsFromTheBeginningWhenNoOffsetIsCommitted() throws Exception {
        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask();
        task.initialize(TestSupport.context(new HashMap<>()));
        task.start(taskProps("p0", 10));

        List<SourceRecord> records = task.poll();
        task.stop();

        assertNotNull(records);
        assertEquals("1", records.get(0).sourceOffset().get(RecordFactory.POSITION_KEY));
        assertEquals("p0-1", records.get(0).key());
    }

    @Test
    void resumesRightAfterTheCommittedOffset() throws Exception {
        Map<Map<String, ?>, Map<String, Object>> committed = new HashMap<>();
        committed.put(RecordFactory.sourcePartition("p0"), Map.of(RecordFactory.POSITION_KEY, "3"));

        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask();
        task.initialize(TestSupport.context(committed));
        task.start(taskProps("p0", 10));

        List<SourceRecord> records = null;
        long deadline = System.currentTimeMillis() + 2000;
        while (records == null && System.currentTimeMillis() < deadline) {
            records = task.poll();
        }
        task.stop();

        assertNotNull(records, "Expected records after the committed offset");
        assertEquals("4", records.get(0).sourceOffset().get(RecordFactory.POSITION_KEY));
    }

    @Test
    void failedPartitionDoesNotSkipRecordsOfEarlierPartitions() throws Exception {
        java.util.concurrent.atomic.AtomicBoolean failB = new java.util.concurrent.atomic.AtomicBoolean(true);
        SourceClient source = new SourceClient() {
            @Override
            public void checkConnection() {
            }

            @Override
            public List<SourceItem> fetch(String partition, String afterPosition, int maxItems) {
                if (partition.equals("b") && failB.getAndSet(false)) {
                    throw new RetriableException("transient");
                }
                long next = afterPosition == null ? 1 : Long.parseLong(afterPosition) + 1;
                return List.of(new SourceItem(partition + "-" + next, Long.toString(next), Instant.EPOCH,
                        "x".getBytes(StandardCharsets.UTF_8)));
            }

            @Override
            public void close() {
            }
        };
        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask(c -> source);
        task.initialize(TestSupport.context(new HashMap<>()));
        task.start(taskProps("a,b", 10));

        assertThrows(RetriableException.class, task::poll);
        List<SourceRecord> retry = task.poll();
        task.stop();

        assertEquals("1", retry.get(0).sourceOffset().get(RecordFactory.POSITION_KEY),
                "partition a must be re-read from position 1 after the failed poll, not skipped");
    }

    @Test
    void demoSourceKeepsProducingAfterResumingFromAHighPosition() {
        DemoSourceClient demo = new DemoSourceClient();
        List<SourceItem> items = demo.fetch("p0", "36000", 10);
        assertFalse(items.isEmpty(), "a restarted demo source must produce immediately");
        assertEquals("36001", items.get(0).position());
    }

    @Test
    void stopInterruptsAnIdleWait() throws Exception {
        Map<Map<String, ?>, Map<String, Object>> committed = new HashMap<>();
        committed.put(RecordFactory.sourcePartition("p0"), Map.of(RecordFactory.POSITION_KEY, "1000000"));

        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask();
        task.initialize(TestSupport.context(committed));
        task.start(taskProps("p0", 60_000));

        CompletableFuture<List<SourceRecord>> poll = CompletableFuture.supplyAsync(() -> {
            try {
                return task.poll();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(200);
        task.stop();
        poll.get(5, TimeUnit.SECONDS); // would time out if stop() did not wake the idle poll
    }
}
