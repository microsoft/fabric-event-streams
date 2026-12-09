package com.contoso.earthquake;

import com.contoso.earthquake.source.SourceClient;
import com.contoso.earthquake.source.SourceClientFactory;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.util.ConnectorUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * Entry point of the plugin. Use this class's fully-qualified name as the "Class name" when you create the custom
 * connector.
 *
 * <p>Responsibilities of the Connector (one instance per connector, on one worker) vs. the Task (many instances,
 * on many workers): the connector decides WHAT to read and splits it into task assignments; tasks do the reading.
 * The connector must not read data itself.</p>
 *
 * <p>Requirements from the service (already satisfied here; keep them when you change the code):</p>
 * <ul>
 *   <li>Public no-arg constructor, and {@link #config()} must work without calling {@link #start}: the service
 *       instantiates the class just to read the {@link ConfigDef}.</li>
 *   <li>Registered in {@code META-INF/services/org.apache.kafka.connect.source.SourceConnector}.</li>
 *   <li>No network or file I/O in the constructor, static initializers or {@link #config()}.</li>
 *   <li>No mutable static state: several connectors can run in the same worker JVM.</li>
 * </ul>
 */
public class UsgsEarthquakeSourceConnector extends SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(UsgsEarthquakeSourceConnector.class);

    static final Duration DEFAULT_VALIDATION_TIMEOUT = Duration.ofSeconds(30);

    private final Function<UsgsEarthquakeSourceConnectorConfig, SourceClient> clientFactory;
    private final Duration validationTimeout;

    private Map<String, String> props;
    private List<String> staticPartitions;
    private PartitionMonitor partitionMonitor;

    public UsgsEarthquakeSourceConnector() {
        this(SourceClientFactory::create, DEFAULT_VALIDATION_TIMEOUT);
    }

    /** For tests: inject a fake source and a short validation timeout. */
    UsgsEarthquakeSourceConnector(Function<UsgsEarthquakeSourceConnectorConfig, SourceClient> clientFactory, Duration validationTimeout) {
        this.clientFactory = clientFactory;
        this.validationTimeout = validationTimeout;
    }

    @Override
    public String version() {
        return Version.get();
    }

    /**
     * Keep start() short: parse config, take ONE look at the source to learn its partitions, start the monitor.
     * Throwing here fails the connector with the exception message, which is what we want for permanent errors.
     */
    @Override
    public void start(Map<String, String> props) {
        this.props = Map.copyOf(props);
        UsgsEarthquakeSourceConnectorConfig config = new UsgsEarthquakeSourceConnectorConfig(props);

        SourceClient client = clientFactory.apply(config);
        Optional<List<String>> discovered;
        try {
            discovered = client.discoverPartitions();
        } catch (Exception e) {
            client.close();
            throw new ConnectException("Cannot list source partitions: " + e.getMessage(), e);
        }

        if (discovered.isEmpty()) {
            client.close();
            staticPartitions = PartitionMonitor.normalize(config.sourcePartitions());
            log.info("Starting connector. topic={}, static partitions={}", config.topic(), staticPartitions);
        } else if (config.partitionDiscoveryIntervalMs() == 0) {
            client.close();
            staticPartitions = PartitionMonitor.normalize(discovered.get());
            log.info("Starting connector. topic={}, discovered partitions={} (periodic discovery disabled)",
                    config.topic(), staticPartitions);
        } else {
            partitionMonitor = new PartitionMonitor(client, context, discovered.get(), config.partitionDiscoveryIntervalMs());
            log.info("Starting connector. topic={}, discovered partitions={}, re-checking every {} ms",
                    config.topic(), partitionMonitor.partitions(), config.partitionDiscoveryIntervalMs());
        }
    }

    @Override
    public Class<? extends Task> taskClass() {
        return UsgsEarthquakeSourceTask.class;
    }

    /**
     * Splits the source partitions across at most {@code maxTasks} tasks ("max tasks" setting). Rules:
     * <ul>
     *   <li>Each partition is owned by exactly one task; never more tasks than partitions.</li>
     *   <li>Partitions are sorted and grouped contiguously, so the same input always gives the same assignment.</li>
     *   <li>No I/O here: use the partitions already known from {@code start()} / the monitor.</li>
     *   <li>Always return at least one task config. With no partitions yet, return one idle task; the monitor
     *       triggers a reconfiguration when partitions appear. Fabric's data preview calls
     *       {@code taskConfigs(1).get(0)} and fails on an empty list.</li>
     * </ul>
     */
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<String> partitions = partitionMonitor != null ? partitionMonitor.partitions() : staticPartitions;
        if (partitions.isEmpty()) {
            log.warn("No source partitions to read yet; running one idle task until partitions appear");
            Map<String, String> idle = new HashMap<>(props);
            idle.put(UsgsEarthquakeSourceTaskConfig.TASK_PARTITIONS_CONFIG, "");
            return List.of(idle);
        }
        int numGroups = Math.min(maxTasks, partitions.size());
        List<Map<String, String>> taskConfigs = new ArrayList<>(numGroups);
        for (List<String> group : ConnectorUtils.groupPartitions(partitions, numGroups)) {
            Map<String, String> taskProps = new HashMap<>(props);
            taskProps.put(UsgsEarthquakeSourceTaskConfig.TASK_PARTITIONS_CONFIG, String.join(",", group));
            taskConfigs.add(taskProps);
        }
        return taskConfigs;
    }

    /** Must be idempotent and release every thread and connection started in {@link #start}. */
    @Override
    public void stop() {
        log.info("Stopping connector");
        if (partitionMonitor != null) {
            partitionMonitor.close();
            partitionMonitor = null;
        }
    }

    @Override
    public ConfigDef config() {
        return UsgsEarthquakeSourceConnectorConfig.configDef();
    }

    /**
     * Called before the connector is created. Rules:
     * <ul>
     *   <li>Never throw. Report every problem as an error message on the matching {@link ConfigValue}; an exception
     *       turns into an opaque failure instead of a field-level message.</li>
     *   <li>Run the per-field checks first ({@code super.validate}); only try to connect when the fields are valid.</li>
     *   <li>Bound the connectivity check with a timeout; a hanging source must not hang creation.</li>
     *   <li>Messages must tell the user what to fix, without echoing secrets.</li>
     * </ul>
     */
    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        Config result = super.validate(connectorConfigs);
        boolean hasFieldErrors = result.configValues().stream().anyMatch(v -> !v.errorMessages().isEmpty());
        if (hasFieldErrors) {
            return result;
        }

        ConfigValue endpoint = result.configValues().stream()
                .filter(v -> v.name().equals(UsgsEarthquakeSourceConnectorConfig.SOURCE_ENDPOINT_CONFIG))
                .findFirst()
                .orElseThrow();
        String error = checkConnection(connectorConfigs);
        if (error != null) {
            endpoint.addErrorMessage(error);
        }
        return result;
    }

    /** Returns a user-readable error, or {@code null} if the source is reachable. Never throws. */
    private String checkConnection(Map<String, String> connectorConfigs) {
        ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "validate-connection");
            t.setDaemon(true);
            return t;
        });
        try {
            Future<?> check = executor.submit(() -> {
                try (SourceClient client = clientFactory.apply(new UsgsEarthquakeSourceConnectorConfig(connectorConfigs))) {
                    client.checkConnection();
                }
                return null;
            });
            check.get(validationTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return null;
        } catch (TimeoutException e) {
            return "Cannot connect to the source: no response within " + validationTimeout.toSeconds() + " seconds.";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "Validation was interrupted.";
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            return "Cannot connect to the source: " + cause.getMessage();
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * The managed workers do not enable exactly-once source support. Design for at-least-once delivery: after a
     * failure or restart some records may be delivered again.
     */
    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        return ExactlyOnceSupport.UNSUPPORTED;
    }
}
