package com.contoso.earthquake;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;

import java.util.List;
import java.util.Map;

/**
 * Task configuration = connector configuration + the partitions assigned to this task by
 * {@link UsgsEarthquakeSourceConnector#taskConfigs(int)}. The extra key is internal and is not part of the connector's
 * {@link ConfigDef}, so it is never shown to users.
 */
public class UsgsEarthquakeSourceTaskConfig extends UsgsEarthquakeSourceConnectorConfig {

    public static final String TASK_PARTITIONS_CONFIG = "task.partitions";

    private static final ConfigDef TASK_CONFIG_DEF = new ConfigDef(UsgsEarthquakeSourceConnectorConfig.configDef())
            .define(TASK_PARTITIONS_CONFIG, Type.LIST, Importance.HIGH, "Source partitions assigned to this task.");

    public UsgsEarthquakeSourceTaskConfig(Map<String, String> props) {
        super(TASK_CONFIG_DEF, props);
    }

    public List<String> taskPartitions() {
        return getList(TASK_PARTITIONS_CONFIG);
    }
}
