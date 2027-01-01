# Instructions for AI coding agents

This repository is a starter kit for a **Kafka Connect source connector** that runs as a *custom connector* in Fabric Eventstream (Azure Messaging Connectors). The user will ask you to turn it into a connector for their data source. README.md has the full background; this file is the short, binding version.

## Runtime facts

- Java 17, Apache Kafka / Kafka Connect **3.9.0**, Maven.
- The connector runs on a managed Kafka Connect cluster and writes to **one** Event Hubs entity (the Eventstream) through the Kafka protocol.

## Hard rules (never break these)

1. Source connector only: extend `SourceConnector` / `SourceTask`.
2. **Single eventstream topic.** Every `SourceRecord` goes to the value of the `topic` config. Create records only via `RecordFactory`. Never compute topic names, never add multi-topic routing, never add `RegexRouter`-style transforms. Put routing information (table, entity type, ...) in the key, value or headers.
3. Keep the required `topic` config (no default). Users set it to `${es_topic}` in Fabric.
4. `kafkaPartition` stays `null`; use the record key for ordering.
5. Records must stay well under **4 MB** serialized (key + value + headers). Each eventstream sets its own max event size, from 1 to 20 MB (5 MB by default); the local tests enforce 4 MB to leave headroom under the default.
6. Delivery is **at-least-once**. Offsets (`sourcePartition`/`sourceOffset`) must let a task resume right after the last delivered item; values are String/Number/Boolean only; `sourcePartition` must be stable forever.
7. Kafka Connect, Kafka clients and SLF4J stay `<scope>provided</scope>`. Add source libraries with compile scope.
8. Keep the public no-arg constructor and the `META-INF/services/org.apache.kafka.connect.source.SourceConnector` entry in sync with the connector class name. No I/O in constructors, static initializers or `config()`.
9. Every config key: full `ConfigDef.define(...)` with type, default or `NO_DEFAULT_VALUE`, validator where useful, importance, documentation, group, orderInGroup, width, displayName. Fabric turns this `ConfigDef` into the configuration form; validators are not shown there, so describe allowed values in the documentation.
10. Credentials are `ConfigDef.Type.PASSWORD`. Never log config values or payloads.
11. Do not define these keys or prefixes: `name`, `connector.class`, `tasks.max`, `key.converter*`, `value.converter*`, `header.converter*`, `transforms*`, `predicates*`, `errors.*`, `topic.creation.*`, `producer.override.*`, `consumer.override.*`, `admin.override.*`, `azure.connector.*`.
12. `validate()` reports problems on `ConfigValue`s and never throws.
13. `poll()` returns within seconds and must be interruptible by `stop()`; no unbounded blocking.
14. Stream data. Max ~3 GB heap and only 64 MiB of temp disk.
15. Transient source errors → `RetriableException`; permanent errors → `ConnectException` with a user-readable message.
16. Do not weaken, skip or delete tests in `PlatformContractTest`. If one fails, fix the connector.
17. Endpoint and credentials must be expressible with Fabric connection variables: `${server}`, `${username}`, `${password}` or `${key}`, each used as the ENTIRE value of a config (no prefixes/suffixes). Private sources are reached through a virtual network data gateway on the connection; no code changes needed.
18. Choose the output format deliberately and set `RecordFactory.DATA_CONVERTER`: structured sources (databases, parsed API objects, files) → `JSON` with `Struct` values; message sources that store opaque bytes (Event Hubs, Kafka, Kinesis, MQTT, queues) with JSON, CSV or Avro payloads → `PASS_THROUGH` with the original `byte[]`; messages in other formats (Protobuf, compressed, proprietary) → decode them into a `Struct` and use `JSON`, because Eventstream can't process or route other formats. Never emit `STRING` values. Set `dataConverter` in `local/fabric-source.json` to match (`JSON` or `None`), and tell the user which *Data converter component* to set on the package in Fabric (JSON or None). See README "Choose the output format".
19. **Exactly one concrete `SourceConnector` in the whole package**, including dependency JARs. Fabric rejects uploads that contain 0 or more than 1. Register only the connector class in `META-INF/services`, make any shared base connector `abstract`, and do not bundle libraries that ship their own connectors (depend on their client library instead, or exclude them). `PackageDiscoveryIT` (run by `mvn verify`) enforces this on the built zip.

## Source connector best practices (follow; details in README "Source connector best practices")

- The Connector decides what to read and assigns partitions; Tasks read. The connector never reads data.
- `taskConfigs`: each partition to exactly one task, at most `min(maxTasks, partitions)` configs, sorted and deterministic, no I/O, zero partitions → ONE idle task config (never an empty list; data preview calls `taskConfigs(1).get(0)`).
- If partitions can change at runtime, implement `SourceClient.discoverPartitions()` and keep using `PartitionMonitor` (daemon thread, `requestTaskReconfiguration()` only on change, keep last known set on transient errors, `raiseError` on persistent ones, stopped in `stop()`). Never discover partitions inside `taskConfigs()` or `config()`.
- `validate()` never throws, reports errors on `ConfigValue`s, checks connectivity only after field checks pass, and is bounded by a timeout.
- `start()` short; `stop()` idempotent and releases all threads/connections; helper threads are daemon threads; no mutable static state.
- Fabric runs custom connectors with ONE task on ONE 1-CPU worker unless the user adds `tasks.max` to Configurations; design for one task to keep up, while keeping `taskConfigs` correct for more.
- Data preview runs the connector in-process with no offsets, `taskConfigs(1).get(0)`, polls for up to 15 s and never commits or calls `commitRecord`. Keep `DataPreviewContractTest` passing, and tell the user whether *Support data preview* is safe (never for sources where reading consumes or acknowledges data).
- Sources that need acknowledgements: ack in `SourceTask.commitRecord`, not on read.
- Access tokens expire: renew them (prefer a library credential such as Azure Identity `ClientSecretCredential`; otherwise re-acquire before expiry and once on 401). Client credentials have no refresh token. OAuth client ID/secret come from the connection's username/password.
- A new package version is a new source with no saved offsets. If continuity matters, add a start-position config key.
- Logs are the only diagnostics in Fabric: log lifecycle at INFO; on errors include partition, position, operation and the source's error; per-batch detail at DEBUG; never secrets or payloads. See README "Debug your connector".

## Where to make changes

| Goal | File |
|------|------|
| Connector settings / UI form | `StarterSourceConnectorConfig.java` |
| Talk to the data source | new class implementing `source/SourceClient.java`, wired in `source/SourceClientFactory.java` |
| Output format (JSON vs pass-through), record value shape and key | `RecordFactory.java` (`DATA_CONVERTER`, `STRUCT_VALUE_SCHEMA`, `toStruct`; do not touch topic handling) |
| How partitions are split into tasks | `StarterSourceConnector.taskConfigs` |
| Dynamic partitions (added/removed tables, shards ...) | `SourceClient.discoverPartitions` (the connector + `PartitionMonitor` handle the rest) |
| Connectivity check during validation | `SourceClient.checkConnection` |
| Source client dependencies | `pom.xml` (compile scope) |
| Test config | `src/test/java/.../TestSupport.validConnectorProps()` (unit tests), `local/fabric-source.json` (local end-to-end: exactly what the user enters in Fabric) |

Keep `DemoSourceClient` and the `demo://` endpoint working so the local end-to-end test does not need the real source. Add unit tests for your `SourceClient` (mock the remote system).

When renaming the package or classes, also update `META-INF/services/...`, `className` in `local/fabric-source.json`, and the README examples.

## Running the checks

- Run commands from this folder (the one with `pom.xml`). On Windows use `pwsh scripts/local-e2e.ps1`; `bash scripts/local-e2e.sh` also works in Git Bash or WSL.
- `mvn verify` downloads dependencies from Maven Central on the first run. `scripts/local-e2e` needs Docker and, on the first run, builds the worker image and pulls Kafka images: allow at least 15 minutes, and use a long command timeout or run it in the background and wait for `PASSED` or `FAILED`. Later runs take 2–4 minutes.
- If ports 8083, 5005 or 8080 are in use, set `CONNECT_PORT`, `CONNECT_DEBUG_PORT` or `KAFKA_UI_PORT` (e.g. `CONNECT_PORT=18083`). Never stop or remove containers that the script did not start.
- If `docker compose` stays at "Creating" on the first run with Docker Desktop on Windows, Docker is waiting for the user to approve sharing a folder. Ask the user; do not retry in a loop.
- If you cannot run a check (no Docker, no network, sandbox), the work is NOT done: tell the user exactly which checks did not run and the commands to run them. Never report `PASSED` that you did not see.
- Never ask the user to paste secrets into the chat, and never put secrets on a command line or in files that Git tracks (local secrets go in `local/connect.env`, which Git ignores). To deploy with `scripts/deploy-fabric.ps1`, give the user the command to run in their own PowerShell 7 session, with `-Credential (Get-Credential)` or `-ApiKey (Read-Host -AsSecureString 'API key')`; agent terminals usually cannot take interactive input.
- To investigate a failure seen in Fabric, reproduce it locally with the same package and settings file, and turn on DEBUG logging for the connector package. See README "Reproducing a problem seen in Fabric" and "Logs, status and offsets (REST API)".

## Definition of done

1. `mvn verify` passes (includes `PlatformContractTest` and `PackageDiscoveryIT`).
2. `bash scripts/local-e2e.sh` (or `pwsh scripts/local-e2e.ps1`) prints `PASSED`. Docker is required.
3. Every new config key is documented and appears in `local/fabric-source.json` as a configuration entry (topic, endpoint and credential keys as `${es_topic}`, `${server}`, `${username}`, `${password}` or `${key}`). Never use `${env:...}` in `configurations`; secrets belong in `connection`.
4. No secrets in source files, configs or logs.
5. Summarize for the user: config keys, how positions/offsets work, what happens on first start (`afterPosition == null`), and anything they must verify against the real source. Also give the Fabric settings (copy them from `target/fabric/fabric-settings.md`, written by `mvn verify`; see README "Design the connector settings"): the Data converter component (JSON or None), whether data preview is safe to enable, and the **Default value** to set in the designer for `topic` (`${es_topic}`) and for each endpoint/credential key (`${server}`, `${username}`, `${password}`, `${key}`).

To verify a connector package built elsewhere (open-source or third-party; `.zip`, `.tar.gz`, `.tgz`, `.tar`, `.jar`, or `.jar.gz`) instead of this project, do not copy it into this project: write its Fabric settings in a separate file in the format of `local/fabric-source.json` and run `scripts/local-e2e.sh --plugin-zip <package> --fabric-source <json>` (PowerShell: `-PluginZip` / `-FabricSource`); credentials go in `local/connect.env` and are referenced as `${env:NAME}` in `connection`. `scripts/deploy-fabric.ps1` then deploys the package and settings file of the last local test (or pass `-PackagePath` / `-FabricSource`). See README "Test an existing connector package".
