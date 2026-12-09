package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceClient;
import com.contoso.earthquake.source.SourceClientFactory;
import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Reads the partitions assigned to this task and turns source items into records.
 *
 * <p>Threading: {@link #poll()} is called repeatedly on one thread; {@link #stop()} is called from another
 * thread. {@code poll()} must return promptly (seconds, not minutes) so that the task can be stopped, paused or
 * rebalanced.</p>
 */
public class UsgsEarthquakeSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(UsgsEarthquakeSourceTask.class);

    private final CountDownLatch stopLatch = new CountDownLatch(1);
    private final Function<UsgsEarthquakeSourceConnectorConfig, SourceClient> clientFactory;

    public UsgsEarthquakeSourceTask() {
        this(SourceClientFactory::create);
    }

    /** For tests: inject a fake source. */
    UsgsEarthquakeSourceTask(Function<UsgsEarthquakeSourceConnectorConfig, SourceClient> clientFactory) {
        this.clientFactory = clientFactory;
    }

    private UsgsEarthquakeSourceTaskConfig config;
    private SourceClient client;
    private RecordFactory recordFactory;

    /** Last position delivered per partition; updated as records are produced. */
    private final Map<String, String> positions = new HashMap<>();

    @Override
    public String version() {
        return Version.get();
    }

    @Override
    public void start(Map<String, String> props) {
        config = new UsgsEarthquakeSourceTaskConfig(props);
        recordFactory = new RecordFactory(config.topic());
        client = clientFactory.apply(config);
        loadCommittedOffsets();
        log.info("Task started. partitions={}, resumeFrom={}", config.taskPartitions(), positions);
    }

    /**
     * Resume from the offsets committed by the framework. Offsets survive restarts, rebalances, pause/resume and
     * connector updates, so this is what guarantees "no data loss" across restarts.
     */
    private void loadCommittedOffsets() {
        List<Map<String, String>> partitionKeys = new ArrayList<>();
        for (String partition : config.taskPartitions()) {
            partitionKeys.add(RecordFactory.sourcePartition(partition));
        }
        Map<Map<String, String>, Map<String, Object>> committed =
                context.offsetStorageReader().offsets(partitionKeys);
        for (String partition : config.taskPartitions()) {
            Map<String, Object> offset = committed == null ? null : committed.get(RecordFactory.sourcePartition(partition));
            Object position = offset == null ? null : offset.get(RecordFactory.POSITION_KEY);
            positions.put(partition, position == null ? null : position.toString());
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> records = new ArrayList<>();
        // Advance positions only once the whole batch is returned. If a later partition throws, the records built
        // so far are discarded, so their positions must not move either; otherwise the retry would skip them.
        Map<String, String> next = new HashMap<>();
        for (String partition : config.taskPartitions()) {
            List<SourceItem> items = fetch(partition);
            for (SourceItem item : items) {
                records.add(recordFactory.create(partition, item));
                next.put(partition, item.position());
            }
        }
        positions.putAll(next);

        if (records.isEmpty()) {
            // Nothing new: wait, but wake up immediately if the task is being stopped.
            stopLatch.await(config.pollIntervalMs(), TimeUnit.MILLISECONDS);
            return null;
        }
        return records;
    }

    private List<SourceItem> fetch(String partition) {
        try {
            return client.fetch(partition, positions.get(partition), config.batchMaxRecords());
        } catch (ConnectException e) {
            throw e; // already classified (RetriableException is a ConnectException)
        } catch (Exception e) {
            // UsgsSourceClient classifies HTTP errors itself; anything else unexpected is treated as transient.
            throw new RetriableException("Failed to read partition '" + partition + "': " + e.getMessage(), e);
        }
    }

    @Override
    public void stop() {
        stopLatch.countDown();
        if (client != null) {
            client.close();
        }
        log.info("Task stopped");
    }
}
