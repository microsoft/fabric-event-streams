package com.contoso.earthquake.source;

import java.util.List;
import java.util.Optional;

/**
 * Boundary between the Kafka Connect plumbing and the data source.
 *
 * <p>Implemented by {@link UsgsSourceClient} for the USGS event service, and by {@link DemoSourceClient}
 * ({@code demo://} endpoint) for tests that must not depend on the live service. {@link SourceClientFactory}
 * picks one from {@code source.endpoint}.</p>
 *
 * <p>Error contract:</p>
 * <ul>
 *   <li>Throw {@link org.apache.kafka.connect.errors.RetriableException} for transient problems (timeouts,
 *       throttling, 5xx). The framework calls {@code poll()} again.</li>
 *   <li>Throw {@link org.apache.kafka.connect.errors.ConnectException} for permanent problems (bad credentials,
 *       missing table). The task fails and the error is shown to the user.</li>
 * </ul>
 */
public interface SourceClient extends AutoCloseable {

    /**
     * Cheap connectivity / permission check used during config validation (before the connector is created).
     *
     * @throws Exception with a user-readable message if the source is not reachable or credentials are wrong.
     */
    void checkConnection() throws Exception;

    /**
     * Lists the source partitions that currently exist (tables, shards, queues, files ...), if the source can
     * enumerate them. Called by the connector at start and then periodically by {@code PartitionMonitor}; when
     * the result changes, the tasks are reconfigured so new partitions get picked up and removed ones are released.
     *
     * <p>Keep this cheap and bounded (one metadata call, with a timeout). Return names that are stable over
     * time: they are the keys under which offsets are stored.</p>
     *
     * @return the current partitions, or {@link Optional#empty()} if this source has a fixed set of partitions,
     *         in which case the {@code source.partitions} config is used instead.
     */
    default Optional<List<String>> discoverPartitions() throws Exception {
        return Optional.empty();
    }

    /**
     * Fetch up to {@code maxItems} items from {@code partition} that come strictly AFTER {@code afterPosition}.
     *
     * @param partition     logical source partition (one of {@code source.partitions}).
     * @param afterPosition position of the last item already delivered, or {@code null} to start from the
     *                      beginning (or wherever your connector should start for a brand-new deployment).
     * @param maxItems      upper bound on the number of items to return.
     * @return items in source order; an empty list when there is nothing new. Never {@code null}.
     */
    List<SourceItem> fetch(String partition, String afterPosition, int maxItems) throws Exception;

    @Override
    void close();
}
