package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceClient;
import com.contoso.earthquake.source.SourceItem;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Lifecycle best practices: dynamic partitions, task assignment, validate() never throws or hangs, clean stop. */
class UsgsEarthquakeSourceConnectorTest {

    /** Fake source whose partition list and behavior tests can change at runtime. */
    static final class FakeSource implements SourceClient {
        final AtomicReference<List<String>> partitions = new AtomicReference<>(List.of("b", "a"));
        volatile Exception discoveryError;
        volatile Exception connectionError;
        volatile long connectDelayMs;
        final AtomicInteger closed = new AtomicInteger();

        @Override
        public void checkConnection() throws Exception {
            Thread.sleep(connectDelayMs);
            if (connectionError != null) {
                throw connectionError;
            }
        }

        @Override
        public Optional<List<String>> discoverPartitions() throws Exception {
            if (discoveryError != null) {
                throw discoveryError;
            }
            return Optional.of(partitions.get());
        }

        @Override
        public List<SourceItem> fetch(String partition, String afterPosition, int maxItems) {
            return List.of();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    static final class RecordingContext implements ConnectorContext {
        final AtomicInteger reconfigurations = new AtomicInteger();
        final List<Exception> errors = new CopyOnWriteArrayList<>();

        @Override
        public void requestTaskReconfiguration() {
            reconfigurations.incrementAndGet();
        }

        @Override
        public void raiseError(Exception e) {
            errors.add(e);
        }
    }

    private static Map<String, String> props(long discoveryIntervalMs) {
        Map<String, String> props = TestSupport.validConnectorProps();
        props.put(UsgsEarthquakeSourceConnectorConfig.PARTITION_DISCOVERY_INTERVAL_MS_CONFIG, Long.toString(discoveryIntervalMs));
        return props;
    }

    private static List<String> assigned(List<Map<String, String>> taskConfigs) {
        List<String> all = new ArrayList<>();
        taskConfigs.forEach(c -> all.addAll(new UsgsEarthquakeSourceTaskConfig(c).taskPartitions()));
        return all;
    }

    private static boolean waitUntil(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return false;
    }

    private static boolean monitorThreadAlive() {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(t -> t.getName().equals("partition-monitor") && t.isAlive());
    }

    @Test
    void newPartitionsTriggerReconfigurationAndAreAssigned() throws Exception {
        FakeSource source = new FakeSource();
        RecordingContext context = new RecordingContext();
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5));
        connector.initialize(context);
        connector.start(props(50));

        assertEquals(List.of("a", "b"), assigned(connector.taskConfigs(4)), "partitions are sorted for stable assignment");

        source.partitions.set(List.of("a", "b", "c"));
        assertTrue(waitUntil(() -> context.reconfigurations.get() > 0), "monitor must request a reconfiguration");
        assertEquals(List.of("a", "b", "c"), assigned(connector.taskConfigs(4)));

        int before = context.reconfigurations.get();
        Thread.sleep(200);
        assertEquals(before, context.reconfigurations.get(), "no reconfiguration while the partitions are unchanged");

        connector.stop();
    }

    @Test
    void transientDiscoveryFailuresKeepLastKnownPartitions() throws Exception {
        FakeSource source = new FakeSource();
        RecordingContext context = new RecordingContext();
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5));
        connector.initialize(context);
        connector.start(props(20));

        source.discoveryError = new RuntimeException("throttled");
        Thread.sleep(100);
        assertEquals(List.of("a", "b"), assigned(connector.taskConfigs(2)));
        assertEquals(0, context.reconfigurations.get());

        assertTrue(waitUntil(() -> !context.errors.isEmpty()),
                "persistent discovery failure must fail the connector via raiseError, not die silently");
        connector.stop();
    }

    @Test
    void stopTerminatesTheMonitorThreadAndClosesTheClient() throws Exception {
        FakeSource source = new FakeSource();
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5));
        connector.initialize(new RecordingContext());
        connector.start(props(50));
        assertTrue(monitorThreadAlive());

        connector.stop();
        assertTrue(waitUntil(() -> !monitorThreadAlive()), "monitor thread must not leak after stop()");
        assertEquals(1, source.closed.get());
        assertDoesNotThrow(connector::stop, "stop() must be idempotent");
    }

    @Test
    void zeroPartitionsMeansOneIdleTask() throws Exception {
        FakeSource source = new FakeSource();
        source.partitions.set(List.of());
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5));
        connector.initialize(new RecordingContext());
        connector.start(props(60_000));
        List<Map<String, String>> configs = connector.taskConfigs(3);
        assertEquals(1, configs.size(), "always return at least one task config (data preview uses taskConfigs(1).get(0))");
        assertTrue(new UsgsEarthquakeSourceTaskConfig(configs.get(0)).taskPartitions().isEmpty());

        UsgsEarthquakeSourceTask task = new UsgsEarthquakeSourceTask();
        task.initialize(TestSupport.context(new java.util.HashMap<>()));
        task.start(configs.get(0));
        assertEquals(null, task.poll(), "an idle task polls without error");
        task.stop();
        connector.stop();
    }

    @Test
    void neverMoreTasksThanPartitions() {
        FakeSource source = new FakeSource();
        UsgsEarthquakeSourceConnector connector = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5));
        connector.initialize(new RecordingContext());
        connector.start(props(0));
        assertEquals(2, connector.taskConfigs(10).size());
        connector.stop();
    }

    private static List<String> errorsOf(Config config, String name) {
        return config.configValues().stream().filter(v -> v.name().equals(name))
                .findFirst().map(ConfigValue::errorMessages).orElseThrow();
    }

    @Test
    void validateReportsBadValuesWithoutThrowing() {
        Map<String, String> props = props(0);
        props.put(UsgsEarthquakeSourceConnectorConfig.POLL_INTERVAL_MS_CONFIG, "not-a-number");
        Config result = assertDoesNotThrow(() -> new UsgsEarthquakeSourceConnector().validate(props));
        assertFalse(errorsOf(result, UsgsEarthquakeSourceConnectorConfig.POLL_INTERVAL_MS_CONFIG).isEmpty());
    }

    @Test
    void validateReportsConnectionFailuresOnTheEndpointField() {
        FakeSource source = new FakeSource();
        source.connectionError = new IllegalStateException("401 Unauthorized");
        Config result = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofSeconds(5)).validate(props(0));
        List<String> errors = errorsOf(result, UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG);
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains("401 Unauthorized"), errors.toString());
    }

    @Test
    void validateDoesNotHangOnAnUnresponsiveSource() {
        FakeSource source = new FakeSource();
        source.connectDelayMs = 60_000;
        long start = System.currentTimeMillis();
        Config result = new UsgsEarthquakeSourceConnector(c -> source, Duration.ofMillis(200)).validate(props(0));
        assertTrue(System.currentTimeMillis() - start < 5_000, "validate() must be bounded by its timeout");
        assertTrue(errorsOf(result, UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG).get(0).contains("no response"));
    }
}
