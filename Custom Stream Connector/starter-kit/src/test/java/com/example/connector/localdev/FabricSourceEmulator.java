package com.example.connector.localdev;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Local emulation of what Fabric does with a custom stream connector source before Kafka
 * Connect sees it. Input: {@code local/fabric-source.json}, i.e. exactly what you set in Fabric (package settings,
 * connection, configurations). Output: the Kafka Connect connector config the service would create, for the local
 * workers, plus a sheet of the settings to enter in Fabric.
 *
 * <p>Rules emulated (Eventstream):</p>
 * <ol>
 *   <li>Configuration entries with an empty key or value are dropped. The {@code ClassName} entry is not forwarded.</li>
 *   <li>A value that is exactly {@code ${server}}, {@code ${username}}, {@code ${password}} or {@code ${key}} is replaced
 *       with the connection's value. Anywhere else these variables are passed through literally.</li>
 *   <li>{@code ${es_topic}} is replaced anywhere in keys and values.</li>
 *   <li>Entries that resolve to an empty key or value are dropped.</li>
 *   <li>System property mappings replace any user entry for the same key with the connection / topic value.</li>
 *   <li>The service then sets, in this order (later wins): {@code tasks.max} (1), {@code azure.connector.*},
 *       the value converter, the configurations, {@code connector.class}. So a configuration entry can raise
 *       {@code tasks.max} or change the JSON converter options.</li>
 * </ol>
 * Patterns that would silently misbehave in Fabric are reported as errors here, so they are caught locally.
 */
public final class FabricSourceEmulator {

    static final String LOCAL_TOPIC = "eventstream-target";
    static final String EVENTHUBS_TOPIC = "${env:EH_NAME}";

    private static final Set<String> WHOLE_VALUE_VARIABLES = Set.of("${server}", "${username}", "${password}", "${key}");
    private static final String TOPIC_VARIABLE = "${es_topic}";
    private static final Pattern VARIABLE = Pattern.compile("\\$\\{([^}]*)}");
    private static final Set<String> SYSTEM_PROPERTY_TYPES = Set.of("None", "Server", "Username", "Password", "Key", "Topic");

    /**
     * Service-set keys that a Configurations entry may override (the service merges configurations after its own
     * values): the number of tasks, and the JSON converter options when the Data converter component is JSON.
     */
    static final Set<String> SUPPORTED_OVERRIDES =
            Set.of("tasks.max", "value.converter.schemas.enable", "value.converter.decimal.format");

    private final JsonNode source;
    private final List<String> errors = new ArrayList<>();
    private final List<String> warnings = new ArrayList<>();

    public FabricSourceEmulator(JsonNode source) {
        this.source = source;
    }

    public List<String> errors() {
        return errors;
    }

    public List<String> warnings() {
        return warnings;
    }

    /** Usage: {@code FabricSourceEmulator <fabric-source.json> <output-dir>}. Fails the build on errors. */
    public static void main(String[] args) throws IOException {
        Path input = Path.of(args.length > 0 ? args[0] : "local/fabric-source.json");
        Path outDir = Path.of(args.length > 1 ? args[1] : "target/fabric");
        FabricSourceEmulator emulator = new FabricSourceEmulator(new ObjectMapper().readTree(input.toFile()));

        Map<String, String> local = emulator.render(LOCAL_TOPIC);
        Map<String, String> eventHubs = emulator.render(EVENTHUBS_TOPIC);
        emulator.warnings().stream().distinct().forEach(w -> System.out.println("[fabric-source] WARNING: " + w));
        if (!emulator.errors().isEmpty()) {
            emulator.errors().stream().distinct().forEach(e -> System.err.println("[fabric-source] ERROR: " + e));
            throw new IllegalStateException(input + " would not work in Fabric (see errors above)");
        }

        Files.createDirectories(outDir);
        ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        Files.writeString(outDir.resolve("connector.local.json"), mapper.writeValueAsString(local), StandardCharsets.UTF_8);

        StringBuilder properties = new StringBuilder("# Generated from ").append(input).append(". Do not edit.\n")
                .append("name=custom-connector-eventhubs\n");
        eventHubs.forEach((k, v) -> properties.append(k).append('=').append(v.replace("\\", "\\\\")).append('\n'));
        Files.writeString(outDir.resolve("connector.eventhubs.properties"), properties.toString(), StandardCharsets.UTF_8);

        Files.writeString(outDir.resolve("fabric-settings.md"), emulator.settingsSheet(input.toString().replace('\\', '/')),
                StandardCharsets.UTF_8);
        // The settings file that was tested, so that scripts/deploy-fabric.ps1 deploys the same settings as the package.
        Files.writeString(outDir.resolve("fabric-source-path.txt"), input.toAbsolutePath() + "\n", StandardCharsets.UTF_8);
        if (args.length > 2) {
            // The exact package of this build, for the scripts (never an older zip left in target/).
            Files.writeString(outDir.resolve("package-path.txt"), Path.of(args[2]).toAbsolutePath() + "\n", StandardCharsets.UTF_8);
        }
        System.out.println("[fabric-source] Wrote " + outDir.resolve("connector.local.json") + " and the Fabric settings sheet "
                + outDir.resolve("fabric-settings.md"));
    }

    /** Returns the Kafka Connect connector config the service would create, with {@code esTopic} as the topic. */
    public Map<String, String> render(String esTopic) {
        JsonNode connection = source.path("connection");
        String server = text(connection, "server");
        String credentialType = text(connection, "credentialType");
        String username = text(connection, "username");
        String password = text(connection, "password");
        String key = text(connection, "key");
        validateConnection(server, credentialType, username, password, key);

        Map<String, String> systemProperties = systemProperties();
        List<Map.Entry<String, String>> properties = new ArrayList<>();
        boolean topicProvided = systemProperties.containsValue("Topic");

        for (JsonNode entry : source.path("configurations")) {
            String k = text(entry, "key");
            String v = text(entry, "value");
            if (k == null || k.isEmpty() || v == null || v.isEmpty()) {
                warnings.add("Configuration '" + k + "' has an empty key or value; Fabric drops it.");
                continue;
            }
            if (k.equals("ClassName")) {
                continue;
            }
            checkVariables(k, v);
            String resolvedKey = k;
            String resolvedValue;
            switch (v) {
                case "${server}" -> resolvedValue = server;
                case "${username}" -> resolvedValue = username;
                case "${password}" -> resolvedValue = password;
                case "${key}" -> resolvedValue = key;
                default -> {
                    resolvedKey = k.replace(TOPIC_VARIABLE, esTopic);
                    resolvedValue = v.replace(TOPIC_VARIABLE, esTopic);
                }
            }
            if (k.contains(TOPIC_VARIABLE) || v.contains(TOPIC_VARIABLE)) {
                topicProvided = true;
            }
            if (resolvedValue == null || resolvedValue.isEmpty()) {
                errors.add("Configuration '" + k + "' = '" + v + "' resolves to nothing with a " + credentialType
                        + " connection; Fabric would silently drop it.");
                continue;
            }
            if (systemProperties.containsKey(resolvedKey) && !"None".equals(systemProperties.get(resolvedKey))) {
                warnings.add("Configuration '" + k + "' is also a system property (" + systemProperties.get(resolvedKey)
                        + "); the system property value replaces it.");
            }
            properties.add(Map.entry(resolvedKey, resolvedValue));
        }

        for (Map.Entry<String, String> mapping : systemProperties.entrySet()) {
            if (mapping.getValue().equals("None")) {
                continue;
            }
            String value = switch (mapping.getValue()) {
                case "Server" -> server;
                case "Username" -> username;
                case "Password" -> password;
                case "Key" -> key;
                default -> esTopic;
            };
            properties.removeIf(p -> p.getKey().equals(mapping.getKey()));
            if (value == null || value.isEmpty()) {
                errors.add("System property '" + mapping.getKey() + "' -> " + mapping.getValue() + " has no value with a "
                        + credentialType + " connection.");
                continue;
            }
            properties.add(Map.entry(mapping.getKey(), value));
        }

        if (!topicProvided) {
            errors.add("The destination topic is never provided: map your topic key to the Topic system property, "
                    + "or set it to ${es_topic} in configurations.");
        }

        String className = text(source, "className");
        if (isBlank(className)) {
            errors.add("className is required.");
        }

        Map<String, String> config = new LinkedHashMap<>();
        config.put("tasks.max", "1");
        config.put("azure.connector.resourceId",
                "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/local/providers/Microsoft.MessagingConnectors/connectors/local");
        config.put("azure.connector.type", "CustomConnectorSource");
        putConverter(config);
        for (Map.Entry<String, String> p : properties) {
            boolean overridesService = config.containsKey(p.getKey())
                    || p.getKey().startsWith("value.converter") || p.getKey().startsWith("azure.connector.");
            if (overridesService && !SUPPORTED_OVERRIDES.contains(p.getKey())) {
                warnings.add("Configuration '" + p.getKey() + "' overrides a value set by the service. Avoid platform-reserved keys.");
            }
            config.put(p.getKey(), p.getValue());
        }
        config.put("connector.class", className);
        config.put("azure.connector.network.route.targets", "");
        return config;
    }

    private void putConverter(Map<String, String> config) {
        String converter = text(source, "dataConverter");
        if ("JSON".equals(converter)) {
            config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
            config.put("value.converter.schemas.enable", "true");
            config.put("value.converter.decimal.format", "BASE64");
        } else if ("None".equals(converter)) {
            config.put("value.converter", "org.apache.kafka.connect.converters.ByteArrayConverter");
        } else {
            errors.add("dataConverter must be \"JSON\" or \"None\", got " + converter);
        }
    }

    private void validateConnection(String server, String credentialType, String username, String password, String key) {
        if (isBlank(server)) {
            errors.add("connection.server is required (Fabric requires a server even if the connector does not use it).");
        }
        if ("Basic".equals(credentialType)) {
            if (isBlank(username) || isBlank(password)) {
                errors.add("A Basic connection requires connection.username and connection.password.");
            }
        } else if ("Key".equals(credentialType)) {
            if (isBlank(key)) {
                errors.add("A Key connection requires connection.key.");
            }
        } else {
            errors.add("connection.credentialType must be \"Basic\" or \"Key\", got " + credentialType);
        }
    }

    private Map<String, String> systemProperties() {
        Map<String, String> mappings = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = source.path("systemProperties").fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> f = fields.next();
            String type = f.getValue().asText();
            if (!SYSTEM_PROPERTY_TYPES.contains(type)) {
                errors.add("systemProperties." + f.getKey() + " must be one of " + SYSTEM_PROPERTY_TYPES + ", got " + type);
                continue;
            }
            mappings.put(f.getKey(), type);
        }
        return mappings;
    }

    /** Flags variables that Fabric would not resolve. */
    private void checkVariables(String k, String v) {
        checkVariables(k, v, k, true);
        checkVariables(k, v, v, false);
    }

    private void checkVariables(String k, String v, String part, boolean isKey) {
        Matcher m = VARIABLE.matcher(part);
        while (m.find()) {
            String variable = m.group();
            if (variable.equals(TOPIC_VARIABLE)) {
                continue;
            }
            if (WHOLE_VALUE_VARIABLES.contains(variable)) {
                if (isKey || !v.equals(variable)) {
                    errors.add("'" + k + "' = '" + v + "': " + variable + " is only replaced when it is the entire value; "
                            + "Fabric would pass it through literally.");
                }
            } else if (variable.startsWith("${env:")) {
                errors.add("'" + k + "' = '" + v + "': " + variable + " only works locally. In Fabric, secrets come from the "
                        + "connection: put the env reference in connection.* and use a system property or ${password}/${key}.");
            } else {
                errors.add("'" + k + "' = '" + v + "': unknown variable " + variable + ".");
            }
        }
    }

    /** The settings to enter in Fabric for this source, as Markdown. */
    public String settingsSheet() {
        return settingsSheet("local/fabric-source.json");
    }

    /** The settings to enter in Fabric for this source, as Markdown; {@code sourceName} is the file it came from. */
    public String settingsSheet(String sourceName) {
        Map<String, String> systemProperties = systemProperties();
        StringBuilder sb = new StringBuilder("# Fabric settings for this connector\n\n");
        sb.append("Generated from `").append(sourceName).append("`, the configuration tested locally.\n\n");

        sb.append("## 1. Package settings (custom stream connector item, for every uploaded version)\n\n");
        sb.append("| Setting | Value |\n|---|---|\n");
        sb.append("| Data converter component | **").append(text(source, "dataConverter")).append("** |\n");
        sb.append("| Support data preview | ").append(source.path("dataPreviewSupported").asBoolean(false) ? "Yes" : "No").append(" |\n");
        systemProperties.forEach((k, t) -> sb.append("| System property `").append(k).append("` | ").append(t).append(" |\n"));

        JsonNode connection = source.path("connection");
        sb.append("\n## 2. Connection\n\n");
        sb.append("- Server: the source's address (locally `").append(text(connection, "server")).append("`)\n");
        sb.append("- Authentication: ").append("Key".equals(text(connection, "credentialType")) ? "API key" : "Username and password")
                .append("\n");

        sb.append("\n## 3. Add the source to an eventstream\n\n");
        sb.append("ClassName: `").append(text(source, "className")).append("`\n\n");
        sb.append("Configurations:\n\n| Key | Value |\n|---|---|\n");
        for (JsonNode entry : source.path("configurations")) {
            // A None mapping means the platform does NOT fill the key, so the user still has to enter it.
            String mapped = systemProperties.get(text(entry, "key"));
            if (mapped == null || mapped.equals("None")) {
                sb.append("| `").append(text(entry, "key")).append("` | `").append(text(entry, "value")).append("` |\n");
            }
        }
        if (!systemProperties.isEmpty()) {
            sb.append("\nIf the system properties above are not set (for example when deploying with the REST API), also add:\n\n");
            sb.append("| Key | Value |\n|---|---|\n");
            systemProperties.forEach((k, t) -> {
                String variable = switch (t) {
                    case "Topic" -> "${es_topic}";
                    case "Server" -> "${server}";
                    case "Username" -> "${username}";
                    case "Password" -> "${password}";
                    case "Key" -> "${key}";
                    default -> null;
                };
                if (variable != null) {
                    sb.append("| `").append(k).append("` | `").append(variable).append("` |\n");
                }
            });
        }
        return sb.toString();
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
