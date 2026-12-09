package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceClient;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Background thread owned by the connector that watches the source for added or removed partitions (tables,
 * shards, queues ...) and asks the framework to rebalance the tasks when the set changes.
 *
 * <p>Pattern (the same one the Kafka MirrorMaker and JDBC connectors use):</p>
 * <ol>
 *   <li>The connector discovers the partitions once in {@code start()} and hands them to this monitor.</li>
 *   <li>The monitor re-discovers them on a fixed delay on its own daemon thread. Never from {@code taskConfigs()}
 *       and never on a framework thread.</li>
 *   <li>When the set changes it stores the new set and calls
 *       {@link ConnectorContext#requestTaskReconfiguration()}. The framework then calls {@code taskConfigs()},
 *       which reads {@link #partitions()} and restarts tasks with the new assignment. Tasks resume each partition
 *       from its committed offset.</li>
 *   <li>Transient discovery failures keep the last known set. Only persistent failures fail the connector, via
 *       {@link ConnectorContext#raiseError(Exception)}; a background thread must never throw into the void.</li>
 *   <li>{@link #close()} stops the thread promptly; the connector calls it from {@code stop()}.</li>
 * </ol>
 */
final class PartitionMonitor implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PartitionMonitor.class);

    static final int MAX_CONSECUTIVE_FAILURES = 10;

    private final SourceClient client;
    private final ConnectorContext context;
    private final AtomicReference<List<String>> partitions;
    private final ScheduledExecutorService executor;
    private int consecutiveFailures;

    PartitionMonitor(SourceClient client, ConnectorContext context, List<String> initialPartitions, long intervalMs) {
        this.client = client;
        this.context = context;
        this.partitions = new AtomicReference<>(normalize(initialPartitions));
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "partition-monitor");
            t.setDaemon(true); // never keep the worker JVM alive
            return t;
        });
        this.executor.scheduleWithFixedDelay(this::checkForChanges, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /** The latest known partitions, sorted so task assignment is deterministic. Thread-safe. */
    List<String> partitions() {
        return partitions.get();
    }

    /** Sorted, de-duplicated partitions. A stable order keeps the same partitions on the same tasks. */
    static List<String> normalize(List<String> partitions) {
        return partitions.stream().map(String::trim).filter(p -> !p.isEmpty()).distinct().sorted().toList();
    }

    void checkForChanges() {
        try {
            List<String> discovered = normalize(client.discoverPartitions().orElseThrow(
                    () -> new IllegalStateException("SourceClient stopped supporting partition discovery")));
            consecutiveFailures = 0;
            List<String> previous = partitions.getAndSet(discovered);
            if (!previous.equals(discovered)) {
                log.info("Source partitions changed from {} to {}; requesting task reconfiguration", previous, discovered);
                context.requestTaskReconfiguration();
            }
        } catch (Exception e) {
            consecutiveFailures++;
            log.warn("Partition discovery failed ({} in a row); keeping {}", consecutiveFailures, partitions.get(), e);
            if (consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
                context.raiseError(new ConnectException(
                        "Cannot list source partitions after " + consecutiveFailures + " attempts: " + e.getMessage(), e));
                executor.shutdown();
            }
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warn("Partition monitor did not stop within 5 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            client.close();
        }
    }
}
