# Custom Source Connector Starter Kit

Build your own **Kafka Connect source connector** and run it as a **custom connector** in Fabric Eventstream (Azure Messaging Connectors).

This repository is a working connector that you change into yours. It includes:

- A runnable Kafka Connect source connector (Java 17, Kafka 3.9) with a demo data generator.
- A clear boundary (`SourceClient`) where you plug in your data source. Offsets, task distribution, record creation and single-topic routing already work.
- **Platform contract tests** that fail if your connector breaks a rule the managed service depends on.
- A local environment (Docker) that behaves like the service: one eventstream topic (`${es_topic}`), no topic auto-creation, 4 MB event limit, the same worker limits and the same processing of your Fabric settings.
- One command that builds, deploys and verifies the connector locally, with a web UI (Kafka UI) to browse topics, records and the connector.
- The same local checks for a connector you **did not build here** (an open-source or third-party zip), without changing any code.
- [`AGENTS.md`](AGENTS.md) with the same rules written for AI coding agents.

```mermaid
flowchart LR
    S[(Your data source)] -->|SourceClient.fetch| T[StarterSourceTask]
    T -->|RecordFactory: one topic only| C[Kafka Connect runtime<br/>managed by the service]
    C --> E[Eventstream<br/>event hub = single topic]
```

## Contents

- [Quick start](#quick-start)
- [Repository layout](#repository-layout)
- [Platform constraints](#platform-constraints) ← read before writing code
- [Choose the output format](#choose-the-output-format)
- [Source connector best practices](#source-connector-best-practices)
- [Work with an AI agent](#work-with-an-ai-agent)
- [Develop your connector](#develop-your-connector)
- [Test locally](#test-locally)
- [Debug your connector](#debug-your-connector)
- [Package and upload to Fabric](#package-and-upload-to-fabric)
- [Design the connector settings](#design-the-connector-settings)
- [Add the connector to an eventstream](#add-the-connector-to-an-eventstream)
- [Release a new version](#release-a-new-version)
- [Deploy with the Fabric REST API](#deploy-with-the-fabric-rest-api)
- [Troubleshooting](#troubleshooting)

## Quick start

Prerequisites: JDK 17+, Maven 3.9+, Docker with Compose v2.24+.

```bash
mvn verify                        # build + unit/contract tests + package discovery check
bash scripts/local-e2e.sh         # macOS / Linux / WSL
pwsh scripts/local-e2e.ps1        # Windows PowerShell
```

The end-to-end script builds the package, starts Kafka and Kafka Connect in Docker, validates the configuration, creates the connector, reads records from the eventstream topic, checks that no other topic was written to, and restarts the connector. It ends with `PASSED`.

With a real source that has no new data, fewer records may arrive than expected. If that happens within a minute while the connector is `RUNNING`, the script asks you to create or change data in the source and waits up to 15 minutes, printing the count as records arrive. Use `-DataWaitMinutes` / `--data-wait-minutes` to change the limit (`0` turns it off). Non-interactive runs, such as CI or AI agents, fail at once instead of waiting. After the restart, numeric positions (such as the demo source's) must advance; for other positions (tokens, cursors, replay IDs) the check is that the connector is `RUNNING` again and every partition still has its committed offset.

Already have a connector zip (open-source or from a vendor)? See [Test an existing connector package](#test-an-existing-connector-package).

## Repository layout

```
├── pom.xml                                  Build. Kafka/SLF4J are "provided"; your dependencies are bundled.
├── src/main/java/com/example/connector/
│   ├── StarterSourceConnector.java          Entry point (the "class name" you register). Task distribution, validation.
│   ├── PartitionMonitor.java                Connector thread that detects added/removed partitions and rebalances tasks.
│   ├── StarterSourceConnectorConfig.java    Configuration keys, types, defaults, validation. ← you edit
│   ├── StarterSourceTask.java               Poll loop, offset resume, error handling.
│   ├── StarterSourceTaskConfig.java         Internal per-task config (assigned partitions).
│   ├── RecordFactory.java                   The only place records are built; binds the single topic; output format. ← you edit
│   └── source/
│       ├── SourceClient.java                Interface to your data source. ← you implement
│       ├── SourceClientFactory.java         Chooses the SourceClient. ← you wire yours in
│       ├── SourceItem.java                  One item read from the source.
│       └── DemoSourceClient.java            Synthetic data for local testing.
├── src/main/resources/META-INF/services/    ServiceLoader registration (required by the service).
├── src/test/java/.../PlatformContractTest   Executable platform rules. Keep green.
├── src/test/java/.../StarterSourceConnectorTest  Lifecycle best practices (dynamic partitions, validate, stop).
├── src/test/java/.../PackageDiscoveryIT     Replays Fabric's upload check on the zip (exactly one connector; this kit's zip is also flat, without Kafka JARs).
├── local/fabric-source.json                 What you set in Fabric; the single source of the local connector config. ← you edit
├── local/                                   Docker Compose environment emulating the service (Java 17 worker, limits).
├── src/test/java/.../localdev/              FabricSourceEmulator: applies Fabric's processing to fabric-source.json.
├── scripts/local-e2e.{sh,ps1}               Local end-to-end verification.
├── scripts/deploy-fabric.ps1                Optional: upload and deploy to Fabric with the REST API.
└── scripts/custom_stream_connector.svg      Default connector icon that deploy-fabric.ps1 uploads. ← replace with yours (or pass -IconPath)
```

## Platform constraints

The service runs your connector on a managed Kafka Connect 3.9 cluster and writes to the Eventstream's event hub through the Event Hubs Kafka endpoint. That environment is different from a self-managed Kafka cluster. The rules below are enforced by `PlatformContractTest` and/or the local environment where possible.

| # | Constraint | What to do |
|---|------------|------------|
| 1 | **Source connectors only.** | Extend `SourceConnector` / `SourceTask`. Sink connectors are not supported. |
| 2 | **Exactly one eventstream topic.** The eventstream topic is a single event hub. The connector cannot create topics, and there are no other topics to write to. | Send every record to the `topic` config. Build records only through `RecordFactory`. Do not derive topic names from tables, event types, etc.; put that information in the record key, value or headers instead. Do not use `RegexRouter` or similar transforms to fan out to multiple topics. |
| 3 | **The eventstream topic is provided by Eventstream** through the `${es_topic}` system variable. | Keep a required `topic` config. Users set it to `${es_topic}` in the Fabric wizard; never a literal name. |
| 4 | **Do not choose partitions.** The partition count belongs to the eventstream topic. | Leave `kafkaPartition` `null`. Use the record key when related records must stay in order (same key → same partition). |
| 5 | **Event size.** Eventstream rejects events larger than its *max event size* (key + value + headers), a per-eventstream setting between 1 and 20 MB. New eventstreams default to 5 MB; the kit tests with 4 MB to leave headroom. | Keep records well below that. Split or trim large payloads. The local broker and `PlatformContractTest` enforce 4 MB. |
| 6 | **At-least-once delivery.** Exactly-once source delivery is not enabled. After a failure or restart some records can be delivered again. | Make positions precise, and include an id in each record so consumers can de-duplicate. |
| 7 | **Offsets are your restart point.** The service stores offsets and gives them back after restarts, scale events, pause/resume and config updates. | Put enough into `sourceOffset` to resume right after the last delivered item. Use only String/Number/Boolean values. Keep `sourcePartition` stable forever. |
| 8 | **Package format.** One `.zip`, `.tar.gz`, `.tgz`, or `.tar` with your JAR and all dependency JARs, at the root or in folders, or a single `.jar` (optionally compressed as `.jar.gz`). Each JAR name must be unique. | Use `mvn verify` → `target/<artifactId>-<version>.zip`. This kit builds a flat zip. |
| 9 | **Do not bundle Kafka.** Kafka Connect, Kafka clients and SLF4J are provided by the runtime; bundled copies cause class conflicts. | Keep them `<scope>provided</scope>`. The e2e script checks the package. |
| 10 | **Loadable in isolation.** The service loads your package in an isolated class loader, instantiates the connector with its no-arg constructor and calls `config()`. | Register the class in `META-INF/services/org.apache.kafka.connect.source.SourceConnector`. No I/O in constructors, static initializers or `config()`. |
| 11 | **Your `ConfigDef` becomes the configuration form in Fabric.** On upload, Fabric reads `config()` and pre-fills the form (labels, descriptions, types, defaults, groups); the author can then polish it. | Keep config keys few, clear and documented; give everything else sensible defaults. Validators are not shown in the form, but your `ConfigDef` still enforces them at startup. See [Design the connector settings](#design-the-connector-settings). |
| 12 | **Secrets and connection details come from a Fabric connection**: server (always required), username + password, or API key. They reach your connector through the `${server}`, `${username}`, `${password}` and `${key}` variables in Configurations. | Design your config so that endpoint and credentials are separate keys that take the raw value. Declare credentials as `ConfigDef.Type.PASSWORD`. Never log config values. |
| 13 | **Reserved config keys.** The service sets converters, `tasks.max`, producer settings and its own `azure.connector.*` keys. | Your connector must not define or rely on: `name`, `connector.class`, `tasks.max`, `key.converter*`, `value.converter*`, `header.converter*`, `transforms*`, `predicates*`, `errors.*`, `topic.creation.*`, `producer.override.*`, `consumer.override.*`, `admin.override.*`, `azure.connector.*`. (Users may still set `tasks.max` and the JSON converter options in Configurations; see rows 14 and 17.) |
| 14 | **Record shape must match the package's Data converter component.** Fabric picks the value converter from the package's *Data converter component* setting: **JSON** → `JsonConverter`, **None** (the default) → `ByteArrayConverter` pass-through. | Decide per source and declare it in `RecordFactory.DATA_CONVERTER`. See [Choose the output format](#choose-the-output-format). |
| 15 | **Configuration errors surface at startup.** Kafka Connect validates the configuration with your `ConfigDef` and `validate()`. | Report problems as errors on `ConfigValue`s with actionable messages (see `StarterSourceConnector.validate`). Never throw from `validate()`. Keep it fast. |
| 16 | **Resource limits.** Each worker has 1 CPU, 4 GB memory with a 3 GB JVM heap, and only **64 MiB of writable temp space**. | Stream data; do not buffer whole datasets in memory or on disk. The local environment applies the same limits. |
| 17 | **One task by default, on one worker.** Fabric creates custom connectors with `tasks.max = 1` and a single worker (1 CPU). Users can raise `tasks.max` by adding it to **Configurations**, but all tasks then share that one worker. | Make one task fast enough for typical volumes. Keep `taskConfigs` correct for more tasks: extra tasks help I/O-bound sources, not CPU-bound ones. |
| 18 | **Responsive tasks.** `poll()` and `stop()` are called from different threads. | Return from `poll()` within seconds. Do not block indefinitely; `StarterSourceTask` shows an interruptible idle wait. |
| 19 | **Network access.** Your connector runs in the service's network. Sources on the public internet work directly. Sources in a virtual network or on-premises are reached through a **virtual network data gateway** selected on the Fabric connection; the connector then runs inside that network. If the workspace has outbound access protection enabled, custom stream connector sources can be blocked. | Nothing changes in the connector code. Make sure the source is reachable from the gateway's subnet and that DNS names resolve there. |
| 20 | **Exactly one connector per package.** On upload, the service loads every JAR in the zip (including dependencies) and discovers concrete `SourceConnector` classes, first via `META-INF/services`, then, if none are registered, by scanning classes whose name contains "Connector". Fabric rejects the upload unless it finds exactly one: *"must contain exactly one package configuration. Found N."* | Register only your connector. Make shared base classes `abstract`. Do not bundle dependencies that ship their own connectors (exclude them or depend on their client library instead). `PackageDiscoveryIT` replays this check on the built zip. |

The 1 CPU / 4 GB / 3 GB heap / 64 MiB temp limits are the service's current defaults for custom connector workers, not documented commitments; they can change.

## Choose the output format

Decide this before writing code. Ask: does the source give you **structured data** or **messages**?

| Your source | Examples | Record value | `RecordFactory.DATA_CONVERTER` | Fabric package *Data converter component* | What arrives in Eventstream |
|-------------|----------|--------------|--------------------------------|---------------------------------|-----------------------------|
| **Structured**: rows or objects with fields that the connector reads and maps | Databases (JDBC, CDC), SaaS / REST APIs whose responses you parse, CSV or Parquet files | `Struct` with a `Schema` | `JSON` | **JSON** | `{"schema": {...}, "payload": {...}}` |
| **Messages**: payloads the source already stores as opaque bytes | Event Hubs, Kafka, Kinesis, Pub/Sub, Service Bus, MQTT, RabbitMQ, raw webhook / HTTP bodies | `byte[]` with `Schema.OPTIONAL_BYTES_SCHEMA` | `PASS_THROUGH` | **None** (pass-through, the default) | The original bytes, unchanged |

Rules of thumb:

- **Messages that contain JSON are still messages.** Pass the bytes through; consumers get exactly the JSON the producer wrote, without an extra envelope. Parse into a `Struct` (and use JSON) only if the connector itself needs to reshape the data.
- **Other formats**: pass through only payloads that Eventstream can process and route: JSON, CSV and Avro (see [Supported data formats](https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/data-formats)). Decode anything else (Protobuf, compressed or proprietary payloads) into a `Struct` in the connector and use JSON.
- **Plain strings**: do not emit `STRING` values. `ByteArrayConverter` rejects them and `JsonConverter` turns them into a quoted JSON string. Emit UTF-8 bytes (pass-through) or wrap them in a `Struct` (JSON).
- **Keys** are always serialized as JSON with a schema by the service, whatever the value format.
- The *Data converter component* is set **per package version**. Check it after every upload.

What happens on a mismatch:

| Record value | Data converter component | Result |
|--------------|----------------|--------|
| `Struct` | JSON | ✅ Structured JSON with schema envelope |
| `byte[]` | None | ✅ Original bytes |
| `Struct` | None | ❌ Task fails: `Invalid schema type for ByteArrayConverter: STRUCT` |
| `String` | None | ❌ Task fails: `Invalid schema type for ByteArrayConverter: STRING` |
| `byte[]` | JSON | ⚠️ Runs, but every value is a Base64 string inside the envelope, so consumers can no longer read the original JSON |

With JSON, the service by default includes the schema envelope and writes decimals as Base64. Users can change this by adding entries to the source's **Configurations** (they are applied after the service's defaults):

| Key | Default | Alternative |
|-----|---------|-------------|
| `value.converter.schemas.enable` | `true`: `{"schema": {...}, "payload": {...}}` | `false`: only the payload, e.g. `{"id": "p0-1", ...}` |
| `value.converter.decimal.format` | `BASE64` | `NUMERIC`: decimals as JSON numbers |

Most downstream consumers find `schemas.enable=false` easier to work with. Decide it per source and put it in `local/fabric-source.json` so local tests use the same output.

**Switching the kit to pass-through:**

1. Set `RecordFactory.DATA_CONVERTER = DataConverter.PASS_THROUGH`. `SourceItem.payload` is then delivered byte-for-byte.
2. In `local/fabric-source.json` set `"dataConverter": "None"`. The local workers then use `ByteArrayConverter`, as Fabric does.
3. In Fabric, leave the package's *Data converter component* at **None**.

`PlatformContractTest` fails if `DATA_CONVERTER`, the record values and the local configs disagree. `DataConverterTest` demonstrates every combination in the table above.

## Source connector best practices

The kit already follows these. Keep them when you change the code; the tests in brackets check them.

### Split the work: Connector vs. Task

- **The connector decides what to read; tasks read it.** `StarterSourceConnector` runs once per connector. It learns the source partitions and assigns them to tasks. It never reads data. `StarterSourceTask` runs up to `tasks.max` times, possibly on different workers.
- **Model the source as partitions**: independent streams that can be read and tracked separately (tables, shards, queues, files, tenants). Partitions are the unit of parallelism and of offset tracking. If the source is one stream, use one partition: you get one task, and that is fine.

### `taskConfigs(maxTasks)`: assign partitions to tasks

- Every partition goes to **exactly one** task; never return more task configs than partitions (`min(maxTasks, partitions)`). [`taskConfigsRespectMaxTasksAndAssignEachPartitionOnce`, `neverMoreTasksThanPartitions`]
- **Sort** the partitions and group them contiguously (`ConnectorUtils.groupPartitions`) so the same input always produces the same assignment and partitions do not move between tasks needlessly.
- **No I/O here.** Use the partitions already discovered in `start()` or by the monitor.
- **Always return at least one task config.** With no partitions yet, return one idle task (the monitor reconfigures when partitions appear). Fabric's data preview calls `taskConfigs(1).get(0)` and fails on an empty list. [`zeroPartitionsMeansOneIdleTask`, `DataPreviewContractTest`]

### Watch for partition changes on a dedicated thread

When partitions can appear or disappear at runtime (a new table, a new shard), the connector must notice and rebalance; tasks cannot do this themselves. `PartitionMonitor` shows the pattern:

1. `start()` discovers the partitions once (`SourceClient.discoverPartitions()`).
2. A **daemon** thread owned by the connector re-discovers them every `partition.discovery.interval.ms` (default 60 s; `0` disables).
3. Only when the set **changes**, it stores the new set and calls `context.requestTaskReconfiguration()`. The framework then calls `taskConfigs()` again and restarts the tasks; each partition resumes from its committed offset. [`newPartitionsTriggerReconfigurationAndAreAssigned`]
4. Transient discovery errors keep the last known set. Persistent errors fail the connector through `context.raiseError(...)`; never let a background thread die silently. [`transientDiscoveryFailuresKeepLastKnownPartitions`]
5. `stop()` shuts the thread down and closes its client. [`stopTerminatesTheMonitorThreadAndClosesTheClient`]

To use it, implement `discoverPartitions()` in your `SourceClient`. Return `Optional.empty()` (the default) for a fixed set taken from `source.partitions`. Partition names must be stable: they are the keys of the stored offsets.

### `validate()`: report, never throw

- Return errors on the matching `ConfigValue`; they are shown next to the field. An exception becomes an opaque failure. [`validateReportsBadValuesWithoutThrowing`, `validateReportsErrorsInsteadOfThrowing`]
- Run field checks first (`super.validate`); only test connectivity when the fields are valid.
- **Bound the connectivity check with a timeout** (30 s in the kit) so an unreachable source cannot hang creation. [`validateDoesNotHangOnAnUnresponsiveSource`]
- Write messages that say what to fix ("401 Unauthorized: check the API key"), and never echo secrets.

### Lifecycle and threading

- **`start()` is short**: parse config, one metadata call, start helpers. Throw `ConnectException` for permanent problems; the message is shown to the user.
- **`stop()` is idempotent and releases everything** started in `start()`: threads, executors, connections. It is called from a different thread than `poll()`.
- **`poll()` returns within seconds.** Return `null` when there is nothing new, after a short wait that `stop()` can interrupt (`StarterSourceTask` uses a latch). Fetch in bounded batches. [`stopInterruptsAnIdleWait`]
- Helper threads are **daemon** threads with a recognizable name, and are always stopped.
- **No mutable static state** (caches, clients, counters). Several connectors and tasks share the same worker JVM.

### Offsets and delivery

- `sourcePartition` identifies the stream; `sourceOffset` is the position of *this* record. Together they must let a task resume right after the last delivered record. [`resumesRightAfterTheCommittedOffset`]
- Read offsets once in `SourceTask.start()` via `context.offsetStorageReader().offsets(...)` (one call for all assigned partitions).
- Delivery is at-least-once: put an id in each record so consumers can de-duplicate.
- **Sources that need acknowledgements** (queues, MQTT, JMS): acknowledge a message only after it is written, in `SourceTask.commitRecord(record, metadata)`, not when you read it. Otherwise a crash loses data.

### Errors

| Situation | What to do |
|-----------|------------|
| Transient (timeout, throttling, 5xx) in a task | Throw `RetriableException`; `poll()` is called again. Add backoff for throttling. |
| Permanent (bad credentials, object deleted) in a task | Throw `ConnectException` with a user-readable message; the task fails. |
| Problem on a connector helper thread | `context.raiseError(new ConnectException(...))`. |
| Bad configuration | Report in `validate()`; also fail fast in `start()`. |

### Authentication and tokens

- Credentials come from the Fabric connection: username/password, or an API key (see [Design the connector settings](#design-the-connector-settings)). For **OAuth client credentials**, store the client ID as the username and the client secret as the password, and map them to your `client.id` / `client.secret` keys.
- **Access tokens expire** (often after about an hour), and connectors run for months. Never fetch a token once in `start()` and reuse it. Client credentials have no refresh token: you get a new access token by calling the token endpoint again with the same ID and secret.
  - Best: use a client library that caches and renews tokens for you, e.g. Azure Identity's `ClientSecretCredential` or your source SDK's built-in OAuth support.
  - Otherwise, keep the token with its expiry time, request a new one a few minutes before it expires, and on a `401` request a new one once and retry the call.
- A `401` after a fresh token is a permanent error (wrong secret, revoked app): throw `ConnectException` with a clear message. Do not retry forever.
- In tasks, each task gets its own client and token. Tokens are not shared through static fields.

### Configuration

- Few required settings, sensible defaults for the rest, validators on every value, `PASSWORD` for secrets. [`PlatformContractTest`]
- Remember users type the properties by hand in Fabric: clear names and documentation matter.

## Work with an AI agent

[`AGENTS.md`](AGENTS.md) contains the platform rules, the files to change, the commands to run and the definition of done. Codex, GitHub Copilot and Cursor read it automatically; Claude Code and Gemini CLI read it through [`CLAUDE.md`](CLAUDE.md) and [`GEMINI.md`](GEMINI.md). Start the agent in this folder (the one with `pom.xml`).

AGENTS.md gives the agent the rules, so each prompt only needs to say what you want. Replace the values in angle brackets. To choose the output format, see [Choose the output format](#choose-the-output-format).

**Build your own connector**

Build and test the connector in one prompt:

> Implement a source connector for **&lt;your system&gt;** in this repository. Read AGENTS.md first. It should read **&lt;what data&gt;** using **&lt;client library / API&gt;**, authenticate with **&lt;auth method&gt;**, and treat **&lt;tables / shards / ...&gt;** as source partitions. Output **&lt;JSON structs / raw bytes (pass-through)&gt;**. Keep the demo client working. Finish only when `mvn verify` and `scripts/local-e2e` pass.

Or work step by step, so that you can approve the design, see the output, and find gaps before you ship. Step 2 uses the same prompt:

1. **Plan.** The agent proposes a design without writing code.

   > Read README.md. I want a source connector for **&lt;your system&gt;** that reads **&lt;what data&gt;** using **&lt;client library / API&gt;**. Recommend JSON or pass-through output, and explain how to model source partitions and offsets. Don't write code yet.

2. **Implement and test locally.** When you agree on the design, send:

   > Implement a source connector for **&lt;your system&gt;** in this repository. Read AGENTS.md first. It should read **&lt;what data&gt;** using **&lt;client library / API&gt;**, authenticate with **&lt;auth method&gt;**, and treat **&lt;tables / shards / ...&gt;** as source partitions. Output **&lt;JSON structs / raw bytes (pass-through)&gt;**. Keep the demo client working. Finish only when `mvn verify` and `scripts/local-e2e` pass.

3. **Check the output format.** The checks in step 2 confirm that records arrive, not that they look right.

   > Run `scripts/local-e2e` with `-Keep`, show me a few records from the eventstream topic, and check that they match the output format I chose. Give me the Kafka UI URL so that I can check the records myself.

4. **Review before you ship.**

   > Review the connector against [Platform constraints](#platform-constraints) and [Source connector best practices](#source-connector-best-practices): token renewal, restart and resume, recovery from a source outage, and memory use with large batches. List the gaps before you change anything.

**Reuse an open-source connector**

Work step by step, and decide whether to use the connector after you evaluate it:

1. **Evaluate.**

   > Evaluate the open-source connector at **&lt;repository URL&gt;** for **&lt;your system&gt;**. Confirm that it is a source connector, check its license and dependencies, tell me whether it outputs `Struct` values or raw bytes, and check whether its `config()` declares every setting in its documentation. Don't change anything yet.

2. **Test locally and check the output format.**

   > Test the connector package **&lt;zip&gt;** with `scripts/local-e2e -PluginZip` and `-Keep`. Write its Fabric settings file from the connector's documentation, show me a few records from the eventstream topic, and check that they match the output format you found in the evaluation. Give me the Kafka UI URL so that I can check the records myself.

   If the package checks fail, send:

   > The package checks failed for **&lt;zip&gt;**. Repackage it so that it contains exactly one source connector, and test it again.

**Deploy and operate (either option)**

- **Deploy.**

  > Deploy the connector I last tested locally to Fabric workspace **&lt;workspace-id&gt;** with `scripts/deploy-fabric.ps1`, and tell me which package settings I must set in Fabric.

- **Release a new version.**

  > I changed the connector. Test it locally, then release it as a new package version as described in [Release a new version](#release-a-new-version).

- **Troubleshoot.**

  > My source fails in Fabric with this error from the runtime logs: **&lt;error&gt;**. Reproduce it locally with the same package and settings, as described in [Reproducing a problem seen in Fabric](#reproducing-a-problem-seen-in-fabric), and explain the cause.

For a complete prompt and its result, see the [USGS earthquake example](../examples/usgs-earthquakes/README.md#build-this-with-an-ai-agent).

Review the result against [Platform constraints](#platform-constraints) before you ship.

## Develop your connector

Work through these steps in order. Run `mvn verify` after each step; the tests tell you if something broke.

### 1. Rename

- `pom.xml`: `groupId`, `artifactId`, `name`.
- Java package `com.example.connector` and the class names.
- `src/main/resources/META-INF/services/org.apache.kafka.connect.source.SourceConnector`: the new fully-qualified connector class.
- `local/fabric-source.json`: `className`.

### 2. Define the configuration

Edit `StarterSourceConnectorConfig`. Keep `topic`. Replace `source.endpoint`, `source.api.key` and `source.partitions` with what your source needs (connection URL, credentials, table names, start position, ...). For every key set type, default (or `NO_DEFAULT_VALUE` if required), validator, importance, documentation, group, order, width and display name.

Update `TestSupport.validConnectorProps()` and the files in `local/` to match.

### 3. Implement `SourceClient`

Create a class that implements `source/SourceClient` and return it from `SourceClientFactory`:

- `checkConnection()` – a cheap call that proves the endpoint and credentials work. Shown to the user during validation.
- `fetch(partition, afterPosition, maxItems)` – return the next items strictly after `afterPosition`, in order. `afterPosition == null` means "no committed offset yet" – decide where a brand-new connector starts (beginning, now, or a configurable start position).
- `close()` – release connections.

Add your client libraries to `pom.xml` with the default (compile) scope.

**Partitions.** A *source partition* is an independent stream you can read and track separately: a table, a shard, a queue, a file. The connector spreads them across up to `tasks.max` tasks. For a fixed set, users list them in `source.partitions`. If the source can enumerate them (and they can change), implement `SourceClient.discoverPartitions()`; the connector then discovers them at start and watches for changes. See [Source connector best practices](#source-connector-best-practices).

**Errors.** Throw `RetriableException` for transient failures (timeouts, throttling); the framework retries `poll()`. Throw `ConnectException` for permanent failures (bad credentials, missing object); the task fails with your message.

### 4. Shape the records

First [choose the output format](#choose-the-output-format). For `JSON`, edit `RecordFactory.STRUCT_VALUE_SCHEMA` and `toStruct` to map your fields. For `PASS_THROUGH`, return the original bytes in `SourceItem.payload`. Either way, choose a meaningful key (for example the primary key or the source message key) if consumers need per-entity ordering. Keep the topic handling as is.

### 5. Logging

Use SLF4J (`LoggerFactory.getLogger`). Log at INFO for lifecycle events, DEBUG for per-record detail. Never log secrets or full record payloads.

## Test locally

### Unit and contract tests

```bash
mvn verify
```

`PlatformContractTest` checks the rules the service depends on: ServiceLoader registration, `config()` without `start()`, required `topic`, no reserved keys, secrets declared as `PASSWORD`, documented configs, `validate()` reports instead of throwing, task assignment, single-topic output, no hard-coded partitions, serializable offsets, event size, and that record values match the declared output format. After packaging, `PackageDiscoveryIT` loads the upload zip in isolation, the way Fabric does on upload, and checks that it contains exactly one source connector (the `className` in `local/fabric-source.json`). For this project it also requires the kit's packaging: all JARs at the zip root and no Kafka/SLF4J JARs. Do not weaken these tests to make a change pass.

### End-to-end with local Kafka

```bash
bash scripts/local-e2e.sh            # or: pwsh scripts/local-e2e.ps1
bash scripts/local-e2e.sh --keep     # leave containers running, with the Kafka UI   (pwsh: -Keep)
```

The local environment (`local/docker-compose.yml`) emulates the service where it affects your connector:

| Service behavior | Local emulation |
|------------------|-----------------|
| Kafka Connect 3.9 on Java 17 | `local/connect.Dockerfile`: Apache Kafka 3.9 on the Microsoft Build of OpenJDK 17 (built on first run) |
| Worker resources: 1 CPU, 4 GB memory, `-Xms2g -Xmx3g` heap, 64 MiB writable `/tmp` | Same limits on the `connect` container |
| Worker settings (converters, producer/consumer timeouts, offset flush interval, 32 MB producer request size) | `local/connect-distributed.properties` |
| One eventstream topic, no topic creation, max event size | Broker with auto-creation off, only `eventstream-target`, `message.max.bytes` 4 MB |
| Fabric settings → connector config: Data converter component, connection variables, `${es_topic}`, dropped empty values, `tasks.max` (1 unless set in Configurations) | `local/fabric-source.json`, processed by `FabricSourceEmulator` during `mvn verify` |

**`local/fabric-source.json` is the one place to configure the connector locally**, and it contains exactly what you will set in Fabric: the package's Data converter component, the connection, and the configurations. `mvn verify` converts it into the Kafka Connect config the service would create (`target/fabric/connector.local.json`), and writes `target/fabric/fabric-settings.md`, a sheet of the settings to enter in Fabric. The end-to-end scripts print this sheet when they pass. The build fails on settings that would silently misbehave in Fabric, for example `Bearer ${key}` (variables only work as the entire value), `${password}` with an API key connection, `${env:...}` in configurations, or no topic at all.

Fabric creates custom connectors with **one task** unless `tasks.max` is added to Configurations, and the local environment does the same. To test with more tasks, add `{ "key": "tasks.max", "value": "3" }` to `configurations` in `fabric-source.json`, and add the same entry in Fabric. The unit tests check task splitting either way. Optional JSON converter options (`value.converter.schemas.enable`, `value.converter.decimal.format`) are set the same way.

Local secrets go into `connection` as `${env:NAME}` references, resolved by the worker from its environment (`SOURCE_API_KEY` is set in `docker-compose.yml`; the Event Hubs profile reads `local/.env`). To pass more variables to the `connect` container, for example the credentials of a real source, put them in `local/connect.env` (git-ignored, one `NAME=value` per line). Real secrets never have to be written into the file.

Your connector is loaded from `target/plugin/`, which `mvn verify` produces. If port 8083, 5005 or 8080 is taken on your machine, set `CONNECT_PORT` / `CONNECT_DEBUG_PORT` / `KAFKA_UI_PORT` before running the scripts (e.g. `CONNECT_PORT=18083`). To run two copies of the kit at the same time, also give each its own `COMPOSE_PROJECT_NAME` (e.g. `COMPOSE_PROJECT_NAME=my-connector`); otherwise they share, and remove, each other's containers. The examples below use the default ports. To run on a machine with less memory, lower `mem_limit` and `KAFKA_HEAP_OPTS` in `docker-compose.yml`, but test memory-heavy changes with the defaults.

With `--keep`, the scripts also start **[Kafka UI](https://github.com/kafbat/kafka-ui)** on <http://localhost:8080>. Use it to browse the records on `eventstream-target` (key, value, headers, size), watch the connector and its tasks (status, config, errors, restart/pause), and see the topic's partitions and offsets. Start it on its own with `docker compose -f local/docker-compose.yml up -d kafka-ui`. It is a local tool only: in Fabric, look at the eventstream's data preview instead.

The Kafka Connect REST API on `http://localhost:8083` gives the same information from the command line:

```bash
curl -s localhost:8083/connectors/custom-connector-local/status
curl -s -X PUT -H 'Content-Type: application/json' --data @target/fabric/connector.local.json \
     localhost:8083/connectors/custom-connector-local/config                           # apply config changes
curl -s -X PUT localhost:8083/connectors/custom-connector-local/pause                  # also: /resume
docker compose -f local/docker-compose.yml logs -f connect
docker compose -f local/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server kafka:9092 --topic eventstream-target --from-beginning --property print.key=true
docker compose -f local/docker-compose.yml down -v                                      # clean up
```

Before you ship, also check by hand:

- **Restart / resume**: stop the `connect` container and start it again. The sequence per partition continues; small duplicates are acceptable (at-least-once), gaps are not.
- **Bad configuration**: wrong endpoint or credentials produce a clear validation error, not a stack trace.
- **Source outage**: make the source unavailable for a minute. The task retries and recovers on its own.
- **Load**: run with realistic volume and watch memory in `docker stats`. The container has the service's 4 GB limit, so an out-of-memory error here would also happen in Fabric.

### Test an existing connector package

You can run the same Fabric settings emulation and checks on a connector you did not build with this kit: an open-source connector, a vendor's connector, or one built in another repository. No kit code changes are needed, and the kit's own code is not built or tested in this mode.

1. Get the package you plan to upload to Fabric, as it is. It can be in any format Fabric accepts: `.zip`, `.tar.gz`, `.tgz`, `.tar`, a single `.jar`, or a single JAR compressed as `.jar.gz`. Fabric takes the JARs from anywhere in an archive, so the common `name/lib/*.jar` layout of downloadable connectors (for example from Confluent Hub) and the `.tar.gz` releases of other projects work without repackaging.
2. Write its Fabric settings in **your own file** in the format of [`local/fabric-source.json`](local/fabric-source.json), so the kit's sample stays as it is: the connector's `className`, the Data converter component, connection and configurations. Use the connector's documentation for its configuration keys. Set the topic key to `${es_topic}`.
3. Put the source's credentials in `local/connect.env` (git-ignored, one `NAME=value` per line) and reference them in the settings file's `connection` as `${env:NAME}`, exactly like the kit's `SOURCE_API_KEY`. The `connect` container loads this file, so the secrets never go into the settings file.
4. Run:

   ```bash
   bash scripts/local-e2e.sh --plugin-zip ~/Downloads/my-connector.zip --fabric-source ~/my-fabric-source.json --keep
   pwsh scripts/local-e2e.ps1 -PluginZip C:\Downloads\my-connector.zip -FabricSource C:\my-fabric-source.json -Keep
   ```

What runs:

- **Settings emulation and package checks** without building the kit: `mvn verify -Dpackage.zip=<package> -Dfabric.source=<json>` (you can also run it on its own; the property is named `package.zip` for every format). It writes `target/fabric/connector.local.json` and `fabric-settings.md`, fails on settings that would not work in Fabric, and checks the package the way Fabric does on upload: the format is chosen by the file extension, the JARs anywhere in the package contain exactly one source connector, and it matches `className`. Bundled Kafka or SLF4J JARs and duplicate JAR names are reported as warnings (`target/fabric/package-warnings.txt`, printed by the scripts), not failures: Fabric accepts such packages and loads Kafka and SLF4J classes from the runtime, but plugin classes in a bundled Kafka JAR (for example `JsonConverter` in `connect-json`) would come from the package.
- **The local end-to-end test**: the package is extracted to `target/plugin-zip/` the way the Fabric runtime extracts it (unzip, untar, or gunzip by extension; a `.jar` is copied as is), and deleted at the end unless you keep the containers. The worker loads it through `PLUGIN_DIR`. Then the plugin is loaded, the config validates, the connector and tasks run, records arrive on the eventstream topic and no other topic is written to, and after a restart the connector is `RUNNING` again with committed source offsets.

At least one record is required (`--expect-records` / `-ExpectRecords` to change it), so point the connector at a source that has data, or create data when the script asks for it. From the containers, a source on your machine is reachable as `host.docker.internal`; a source in Docker can be added to `local/docker-compose.yml`.

With Docker Desktop's Hyper-V backend on Windows, Docker asks once to share `target/plugin-zip`; the run waits until you approve.

These checks cannot tell you whether a third-party connector follows the rest of the [platform constraints](#platform-constraints), such as how it handles errors and secrets or whether it writes one topic per table. Check those in its documentation, and watch it in the Kafka UI: records written to any topic other than the eventstream topic never arrive, locally or in Fabric, and the task keeps running without an error. Common examples: Debezium CDC connectors (see below); and connectors that emit strings need the JSON Data converter component.

**Debezium CDC connectors.** Eventstream has built-in change data capture (CDC) connectors for MySQL, PostgreSQL, SQL Server, Azure SQL Database, Azure SQL Managed Instance, Oracle, MongoDB, and Azure Cosmos DB ([supported sources](https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/add-manage-eventstream-sources#supported-sources)). Use them when they support your database, and use a Debezium connector only for a database that has no built-in connector, such as Db2.

By default, Debezium writes each table to its own topic (`<topic.prefix>.<schema>.<table>`, or `<topic.prefix>.<database>.<collection>` for MongoDB), even when it captures only one table. Debezium can write every record to the eventstream topic without an SMT. Add all four settings to the source:

| Setting | Value |
|---|---|
| `topic.prefix` | `${es_topic}` |
| `topic.naming.strategy` | `io.debezium.schema.DefaultRegexTopicNamingStrategy` |
| `topic.regex` | `.*` |
| `topic.replacement` | `${es_topic}` |

- `topic.replacement` alone has no effect: the default naming strategy ignores it.
- Schema change events do not go through `topic.regex`: they go to the topic named by `topic.prefix`, so `topic.prefix` must also be `${es_topic}`.
- Leave heartbeats (`heartbeat.interval.ms`) and transaction metadata (`provide.transaction.metadata`) off: Debezium writes them to their own topics, which the eventstream does not offer.
- `config()` does not declare `topic.regex` or `topic.replacement`, so add them manually in the Fabric connector settings designer.
- The record key gets a `__dbz__physicalTableIdentifier` field with the source table.
- Deletes also produce a tombstone (empty) record; set `tombstones.on.delete=false` to skip it.
- Rename the connector class (see the next paragraph): Eventstream has built-in Debezium sources, and a package whose connector class has the same name fails in Fabric.
- Connectors that keep their state only in source offsets (PostgreSQL, MongoDB) need nothing more. Connectors that keep a schema history (MySQL, SQL Server, Oracle, Db2) store it in a Kafka topic by default, which the eventstream does not offer: the task fails with *"Error configuring an instance of KafkaSchemaHistory"*. Store it in Azure Blob Storage instead (see below).
- Schema change events (DDL) go to the topic named by `topic.prefix`, which is the eventstream topic with the settings above; set `include.schema.changes=false` to keep them out of the eventstream. This does not affect the schema history, which Debezium still writes to its own store.
- Verified with Debezium 3.x: MongoDB locally and in Fabric, MySQL with Azure Blob schema history locally and in Fabric (snapshot, insert, update, delete, `ALTER TABLE`, restart), and PostgreSQL locally.

**Connector class name collision.** If the connector class has the same fully qualified name as a connector built into Eventstream (for example `io.debezium.connector.mysql.MySqlConnector`), the upload and local tests pass, but the eventstream source fails with *"Connector validation failed, please retry the request."* Add an empty subclass with a unique name to the package, list only it in `META-INF/services/org.apache.kafka.connect.source.SourceConnector`, and set **ClassName** to it:

```java
package io.debezium.connector.mysql;

public class CustomerMySql extends MySqlConnector {
}
```

**Debezium schema history in Azure Blob Storage.** Add the JARs of `io.debezium:debezium-storage-azure-blob` (same version as the connector) and their runtime dependencies to the package; the connector's plugin archive does not include them. Create a container and an account SAS for the Blob service with resource types `co` (container and object) and permissions `rwlac`; a container-scoped SAS fails, because the connector checks that the container exists. Then add:

| Setting | Value |
|---|---|
| `schema.history.internal` | `io.debezium.storage.azure.blob.history.AzureBlobSchemaHistory` |
| `schema.history.internal.azure.storage.account.connectionstring` | `BlobEndpoint=https://<account>.blob.core.windows.net/;SharedAccessSignature=<sas>` |
| `schema.history.internal.azure.storage.account.container.name` | The container |
| `schema.history.internal.azure.storage.blob.name` | A blob name unique to this source, for example `<source-name>.dat` |

The connection string is a plain configuration value, not a credential of the source's connection (the connection has one credential, used for the database). Keep the SAS to these permissions and give it an expiry date.

### End-to-end with a real Event Hubs namespace (optional)

This runs your connector against the Event Hubs Kafka endpoint, which catches authentication, size and throttling behavior that local Kafka does not. You need an Event Hubs namespace (Standard tier or higher) with one event hub. Standard limits events to 1 MB, stricter than Eventstream; use Premium to test larger events.

```bash
cp local/.env.example local/.env        # fill in EH_NAMESPACE_HOSTNAME, EH_NAME, EH_CONNECTION_STRING
mvn verify
docker compose -f local/docker-compose.yml --profile eventhubs up connect-eventhubs
```

Check incoming messages in the Azure portal (event hub → **Data Explorer**) or with any Event Hubs consumer. The worker settings are in `local/eventhubs/`; the connector config is generated from `local/fabric-source.json` with the topic set to `EH_NAME`.

## Debug your connector

You cannot attach a debugger to a connector running in Fabric. Reproduce problems locally, where you have full control, and make the connector's logs good enough to diagnose what you can't reproduce.

Use the cheapest level that shows the problem:

| Level | Use for | How |
|-------|---------|-----|
| 1. Unit tests in the IDE | Logic in `SourceClient`, record mapping, offsets, task assignment | Set breakpoints and debug a test, e.g. `StarterSourceTaskTest` or `StarterSourceConnectorTest` (it has a `FakeSource` you can script). Fastest loop. |
| 2. Debugger on the local worker | Behaviour inside real Kafka Connect: `start()`, `validate()`, `poll()`, rebalances, restarts | Attach your IDE to the worker on port 5005 (below). |
| 3. Logs, REST API and Kafka UI | Status, failures, offsets, the records produced, without stopping anything | Below, and Kafka UI on <http://localhost:8080> with `--keep`. Logs and status are the same signals you have in Fabric. |

### Attach a debugger to the local worker

```bash
CONNECT_DEBUG=y bash scripts/local-e2e.sh --keep            # PowerShell: $env:CONNECT_DEBUG='y'; pwsh scripts/local-e2e.ps1 -Keep
```

The worker listens for a Java debugger on `localhost:5005` (`5006` for the Event Hubs profile). Attach from your IDE:

- **IntelliJ IDEA**: *Run → Edit Configurations → + → Remote JVM Debug*, host `localhost`, port `5005`.
- **VS Code** (Extension Pack for Java), in `.vscode/launch.json`:

  ```json
  { "type": "java", "name": "Attach to Kafka Connect", "request": "attach", "hostName": "localhost", "port": 5005 }
  ```

Set breakpoints in your connector code; they hit as the worker runs it. Tips:

- To debug `start()`, `config()` or class loading, also set `CONNECT_DEBUG_SUSPEND=y`. The worker then waits for the debugger before starting.
- After a code change: `mvn verify`, then `docker compose -f local/docker-compose.yml restart connect`. The worker reloads `target/plugin/` on startup.
- Pausing a task in the debugger for more than a few minutes makes the worker rebalance or time out. That is expected; resume and continue.
- The local connector runs with one task, as in Fabric, so breakpoints are hit by a single task.

### Logs, status and offsets (REST API)

The local worker's REST API is on `http://localhost:8083`. The most useful calls:

```bash
# Logs (your connector logs through SLF4J)
docker compose -f local/docker-compose.yml logs -f connect

# Turn on DEBUG logging for your package at runtime, no restart needed
curl -s -X PUT -H 'Content-Type: application/json' -d '{"level":"DEBUG"}' \
     localhost:8083/admin/loggers/com.example.connector

# Status. A FAILED connector or task includes the full stack trace in "trace".
curl -s localhost:8083/connectors/custom-connector-local/status

# Committed offsets per source partition: where each partition will resume.
curl -s localhost:8083/connectors/custom-connector-local/offsets

# Restart failed parts only, or everything
curl -s -X POST -H 'Content-Type: application/json' \
     'localhost:8083/connectors/custom-connector-local/restart?includeTasks=true&onlyFailed=true'

# Start over from the beginning: stop, delete offsets, resume
curl -s -X PUT    localhost:8083/connectors/custom-connector-local/stop
curl -s -X DELETE localhost:8083/connectors/custom-connector-local/offsets
curl -s -X PUT    localhost:8083/connectors/custom-connector-local/resume
```

Resetting offsets is also the way to test "first start" behaviour (`fetch` with `afterPosition == null`) without recreating the environment.

### Reproducing a problem seen in Fabric

1. Put the same **Data converter component**, **connection** and **Configurations** as in Fabric into `local/fabric-source.json` (secrets as `${env:...}` in `connection`), and test the same package (the zip you uploaded, with [`--plugin-zip`](#test-an-existing-connector-package)) or code version.
2. Point the connector at the real source, if it is reachable from your machine.
3. To also test the Event Hubs side (authentication, size limits, throttling), use the [Event Hubs profile](#end-to-end-with-a-real-event-hubs-namespace-optional).

### Make the connector debuggable in Fabric

In Fabric you only have the source status, data preview and the source's runtime logs. Write the logs so that they are enough:

- At INFO: lifecycle (start, stop, assigned partitions, reconfigurations, resume positions). The kit already logs these.
- On every error: which partition, which position, which operation, and the source's error code or message.
- At DEBUG: per-batch detail (counts, positions), so that turning on DEBUG locally explains a problem.
- Throw exceptions with messages that tell the user what to fix. They appear in the connector status.
- Never log secrets or full payloads.

## Package and upload to Fabric

1. Build: `mvn verify` → `target/<artifactId>-<version>.zip` (all JARs at the root, Kafka excluded).
2. In Fabric, open **Real-Time hub** → **Upload custom connector** (or in a workspace: **New item** → **Custom stream connector**).
3. Select the zip, enter a name, description and icon, choose the workspace, and select **Finish + upload**.
4. **Required:** design the connector settings for the uploaded version, at least the Data converter component. See the next section.

See [Upload and manage a custom stream connector](https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/custom-connector-upload-manage) for screenshots and for managing package versions, and [Add a custom stream connector to an eventstream](https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/add-custom-stream-connector) for adding the source.

## Design the connector settings

After each upload, the connector author designs the settings of that **package version**: what users see when they add the connector, and what the platform fills in for them. Fabric stores this per version (the package *manifest*). A new version starts from scratch, so repeat this step for every upload. `target/fabric/fabric-settings.md` (written by `mvn verify`) lists the exact values for your connector.

The designer has three panes: **System settings** (below; users never see them), **User-facing settings** (the form, prefilled from your `ConfigDef`; you can add, reorder, group and delete settings, set the type, display name, tooltip and required flag, or edit it as JSON in the code view) and **Preview**.

### What Fabric pre-fills from your `ConfigDef`

On upload, the service loads your connector in isolation, calls `config()` and turns every key into a form field:

| `ConfigDef.define(...)` argument | Form field |
|----------------------------------|------------|
| name | Configuration key |
| type (`STRING`, `INT`, `LIST`, `PASSWORD`, ...) | Field type |
| `NO_DEFAULT_VALUE` / default value | Required flag / default value |
| documentation | Description |
| group, orderInGroup | Section and order |
| displayName | Label |
| width, importance, dependents | Layout hints |

Validators and recommenders are **not** carried over. Your connector still enforces them at startup, but a field with a fixed set of values (e.g. `ConfigDef.ValidString.in(...)`) only becomes a dropdown if you add the options in the designer. This is why every key in `StarterSourceConnectorConfig` has a display name, documentation and group: it gives users a usable form with no extra work. [`everyConfigHasDocumentationAndDisplayName`]

### System settings

Users never see these. Get them right for every version:

| Setting | Value | Why |
|---------|-------|-----|
| **Connector class** | Filled in from the package | Check that it is your connector class (the `className` in `local/fabric-source.json`). |
| **Data converter component** | **JSON** (JsonConverter) if `RecordFactory.DATA_CONVERTER = JSON`; **None** (ByteArrayConverter, pass-through, the default) if `PASS_THROUGH` | A mismatch fails at runtime or garbles the data. See [Choose the output format](#choose-the-output-format). |
| **Support data preview** | No (the default) unless previewing is harmless for your source | See [Data preview](#data-preview) below. |

### Prefill the topic and credentials with default values

Your connector receives the eventstream topic and the connection's server and credentials through the system variables `${es_topic}`, `${server}`, `${username}`, `${password}` and `${key}`. In the designer, set them as the **Default value** of the matching user-facing settings. The Connect wizard then shows them already filled in, so users only enter the source-specific settings. For this kit:

| Setting (key) | Default value |
|---------------|---------------|
| `topic` | `${es_topic}` |
| `source.endpoint` | `${server}` |
| `source.api.key` | `${key}` |

(For username/password sources, use `${username}` and `${password}`.) `target/fabric/fabric-settings.md` lists these defaults for your connector.

Users can still see and change these fields, so say in each field's tooltip to keep the default. The variables are replaced only when they are the entire value: design keys that take the raw server address or credential, not e.g. `jdbc:` + server.

### Data preview

Data preview lets users see sample events before the source is published. The service runs it by validating the configuration, then running your connector **in-process, outside a normal deployment**:

1. `connector.start(config)`, then `connector.taskConfigs(1).get(0)`: you must return at least one task config.
2. One task starts with **no committed offsets**, exactly like a brand-new source (`fetch` with `afterPosition == null`).
3. `poll()` is called until 200 records, 1.5 MB, or 15 seconds (3 seconds without new records), whichever comes first.
4. Task and connector are stopped. **Offsets are not saved and `commitRecord` is never called.**

Set *Support data preview* to Yes only if all of this is harmless and useful for your source:

- **Reading must have no side effects.** Never for sources where reading consumes, deletes or acknowledges data (queues, MQTT with clean sessions, JMS, "read and delete" APIs): previewed data would be lost from the real pipeline, or acknowledged without being delivered.
- **The first poll must return data quickly.** If a new connector starts at "now" or waits for new events, preview shows nothing.
- **Starting must be cheap.** Preview creates a connector and task each time; avoid expensive snapshots or long-running setup in `start()`.

`DataPreviewContractTest` replays this sequence against your connector.

### Polish the form (optional)

You can rename labels, edit descriptions, reorder fields, add placeholder text, turn fixed-value fields into dropdowns, and show or require a field only when another field has a given value. Keep the configuration keys themselves unchanged: they are what your connector reads.

## Add the connector to an eventstream

1. In Real-Time hub, select your connector's tile (or **Connect** on the custom stream connector item).
2. Create or select a **connection**. Its server, username/password or API key become the `${server}`, `${username}`, `${password}` and `${key}` variables.
3. **ClassName**: filled in from the package. Check that it is your connector class, e.g. `com.example.connector.StarterSourceConnector`.
4. **Configurations**: the form designed in [Design the connector settings](#design-the-connector-settings). With the [default values](#prefill-the-topic-and-credentials-with-default-values) set, the topic and credential fields are already filled in and only the source-specific keys need input, e.g. `source.partitions` = `p0,p1,p2`. Without default values, enter the variables yourself:

   | Key | Value |
   |-----|-------|
   | `topic` | `${es_topic}` |
   | `source.endpoint` | `${server}` |
   | `source.api.key` | `${key}` |

5. Select the eventstream, finish the wizard, and **publish** the eventstream.
6. Verify: the source is active on the canvas, data appears in the preview, and the source's runtime logs show no errors.

| System variable | Value |
|-----------------|-------|
| `${es_topic}` | The eventstream topic the connector must write to. |
| `${server}` | Server address stored in the connection. |
| `${username}` / `${password}` | Credentials stored in the connection (username/password auth). |
| `${key}` | API key stored in the connection (API key auth). |

Never type secrets directly into **Configurations**; always reference `${password}` or `${key}`.

How the variables are resolved:

- `${server}`, `${username}`, `${password}` and `${key}` are replaced only when they are the **entire** value. `jdbc:${server}` or `Bearer ${key}` are passed through literally, so design config keys that take the raw value.
- `${es_topic}` is replaced anywhere, in keys and values (e.g. `${es_topic}.table.name`).
- Entries with an empty key or value, or whose variable resolves to empty, are silently dropped. Give optional settings defaults in your `ConfigDef` rather than relying on empty values.
- The connection always needs a server, even if your connector does not use `${server}`.

## Release a new version

New code means a new **package version**: upload it to the existing custom stream connector item (**New version package** in Fabric, or a new `CustomConnectorPackages/vN/...` part through the REST API). Then design its settings again; they do not carry over from the previous version.

What happens to eventstreams:

- **Existing sources keep running the version they were created with.** Uploading a version, or making it the default, does not change them.
- **Deleting a version** only prevents adding it to new eventstreams. Sources already using it keep running.
- **New sources** use the default version (Real-Time hub, REST API) or the version picked under *Connect to version* (Contributor or higher on the item's workspace).

To move an existing source to a new version, add a source that uses the new version, check it, then remove the old source. Run both side by side only if consumers tolerate duplicates.

**Known limitation: an existing source cannot switch to a new package version.** Fabric doesn't let an existing source change its package version, so the only path today is a new source, and **the new source starts without saved offsets**: `fetch` is called with `afterPosition == null`. If the new version must continue where the old one stopped, give the connector a start-position setting (timestamp, sequence number, LSN) and set it when you add the new source. Expect a small overlap; consumers should de-duplicate. For connectors whose offsets are expensive to rebuild (for example CDC connectors that would re-snapshot), plan releases around this.

Bump `<version>` in `pom.xml` for every release so `version()` (shown in the connector status) tells you which code is running.

## Deploy with the Fabric REST API

Everything in the two previous sections can also be done with the [Fabric REST API](https://learn.microsoft.com/rest/api/fabric/articles/), for example from a CI pipeline. The workspace must be on a Fabric (F or P) or trial capacity. Power BI Premium Per User workspaces cannot hold custom stream connectors.

`scripts/deploy-fabric.ps1` (PowerShell 7, Azure CLI signed in with `az login`) runs the three calls below:

```powershell
# Upload, then create the connection and the eventstream
./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ConnectorName 'My connector' `
    -Server https://api.contoso.com -AuthType Key -ApiKey (Read-Host -AsSecureString 'API key') `
    -EventstreamName my_eventstream -Configurations @{ 'source.partitions' = 'p0,p1,p2' }

# Create the connection and the eventstream for an item that is already uploaded
./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ItemId <item-id> `
    -Server https://api.contoso.com -AuthType Key -ApiKey (Read-Host -AsSecureString 'API key') `
    -EventstreamName my_eventstream -Configurations @{ 'source.partitions' = 'p0,p1,p2' }
```

Run it from a PowerShell 7 session (not `pwsh -File`) so that `-Credential` and `-ApiKey` are passed as objects and secrets never appear on the command line. Run `Get-Help scripts/deploy-fabric.ps1 -Full` for all parameters.

By default the script deploys what you last tested locally: the package and the settings file recorded by `mvn verify` or `scripts/local-e2e`, including a `-PluginZip` run with `-FabricSource`. Pass `-PackagePath` and `-FabricSource` to choose them explicitly.

| Step | Request | Notes |
|------|---------|-------|
| 1. Upload the package | `POST /v1/workspaces/{workspaceId}/items` with `"type": "CustomStreamConnector"` and a definition | Definition parts: `connector.json` (`{"connectorDescription": "...", "defaultVersion": "v1"}`), `CustomConnectorPackages/v1/<package>.zip`, and `resources/<icon>.svg`. Include the icon: without it, the eventstream canvas shows an empty source icon. The script uploads `scripts/custom_stream_connector.svg`, the default icon that the Fabric UI uses, unless you pass `-IconPath`. Upload a new version with [Update Item Definition](https://learn.microsoft.com/rest/api/fabric/core/items/update-item-definition): it replaces the whole definition, so send the existing parts (from Get Item Definition) plus `CustomConnectorPackages/v2/...`, and set `defaultVersion` to `v2`. |
| 2. Create a connection | `POST /v1/connections` | `connectivityType`: `ShareableCloud`. `connectionDetails`: `type` `CustomStreamSource`, `creationMethod` `CustomStreamSource.Contents`, parameter `server`. Credential types: `Basic` or `Key`. There is no anonymous option; for sources without authentication, use placeholder Basic credentials. |
| 3. Create the eventstream | `POST /v1/workspaces/{workspaceId}/items` with `"type": "Eventstream"` and an `eventstream.json` definition part | A source of type `CustomStreamConnector` (below), and a `DefaultStream` whose `inputNodes` contains the source. |

The `CustomStreamConnector` source in `eventstream.json`:

```json
{
  "name": "custom-connector",
  "type": "CustomStreamConnector",
  "properties": {
    "dataConnectionId": "<connection-id>",
    "workspaceId": "<workspace-id>",
    "itemId": "<custom-stream-connector-item-id>",
    "configurations": [
      { "key": "ClassName", "value": "com.example.connector.StarterSourceConnector" },
      { "key": "topic", "value": "${es_topic}" },
      { "key": "source.endpoint", "value": "${server}" },
      { "key": "source.api.key", "value": "${key}" },
      { "key": "source.partitions", "value": "p0,p1,p2" }
    ]
  }
}
```

Differences from the Fabric UI:

- **`ClassName` is required.** The UI discovers it from the package; the API does not. The script reads it from `local/fabric-source.json` unless you pass `-ClassName`, and sends the same configurations, including their `${...}` variables.
- **The package settings cannot be set with the API.** The item definition carries no manifest, so Fabric generates the settings of an uploaded version from the connector's `ConfigDef`: **Data converter component** None (pass-through), **Support data preview** No, and the `ConfigDef` defaults as default values, with no `${...}` variables. A source runs with the Data converter component of its package version, so a source created right after an API upload uses `ByteArrayConverter`. To deploy in one run, the script adds `value.converter` = `org.apache.kafka.connect.json.JsonConverter` to `configurations` when the settings file (by default the one from your last local test, such as `local/fabric-source.json`, or the one you pass with `-FabricSource`) has `"dataConverter": "JSON"`. The output is the same as with the JSON setting. Still set the package settings in Fabric (see [Design the connector settings](#design-the-connector-settings)), for data preview and for sources added in the UI.
- **Only `configurations` reach the connector.** Default values that you set in the designer only prefill the form in the Fabric UI; the API doesn't apply them. The script passes every key from the settings file, including `topic` and the credential keys as `${...}` variables. Keys you leave out use the connector's `ConfigDef` defaults.

To check the result, call [Get Eventstream Topology](https://learn.microsoft.com/rest/api/fabric/eventstream/topology/get-eventstream-topology) (`GET /v1/workspaces/{workspaceId}/eventstreams/{eventstreamId}/topology`) for the source status, and open the eventstream for the data preview and runtime logs.

## Troubleshooting

| Symptom | Likely cause |
|---------|--------------|
| Connector fails to start with "class not found" | Wrong **ClassName**, class not registered in `META-INF/services`, or the package does not contain your JAR. Run `mvn verify`. |
| Upload fails: *"must contain exactly one package configuration. Found N."* | N = 0: connector not registered in `META-INF/services` and its class name does not contain "Connector", it is abstract, it has no public no-argument constructor, its constructor or `config()` throws, `config()` returns null, or a dependency JAR is missing. N > 1: a dependency registers its own connectors, or a non-abstract base/helper connector class exists. `mvn verify` lists the classes found. |
| Upload succeeds, but the settings designer shows no settings or misses some | `config()` returns an empty `ConfigDef`, or the connector reads keys that its `ConfigDef` does not declare (common in open-source connectors). Declare them in `config()` and upload a new version, or add them in the designer after uploading. |
| Task fails with `Invalid schema type for ByteArrayConverter` | Structured or string values with the **Data converter component** of the source's package version left at None (also the default after an API upload). Set it to JSON in that version's settings, then edit the source and publish so it is redeployed (the setting is read from the package version at deployment). Or switch the connector to pass-through and upload a new version. Data preview on the source still shows JSON in this case, because preview doesn't use the package's converter. See [Choose the output format](#choose-the-output-format). |
| Values in Eventstream are Base64 strings instead of the original JSON | Raw bytes sent with **Data converter component** = JSON. Set it to None (pass-through). |
| `local-e2e -PluginZip` fails in the package checks | The package contains no source connector or more than one (Fabric rejects the upload the same way), or its connector is not the `className` in your settings file. Keep one connector in the package and set `className` to it. Folders in the package and bundled Kafka JARs are only warnings. A package that isn't a `.zip`, `.tar.gz`, `.tgz`, `.tar`, `.jar`, or `.jar.gz` file fails, because the Fabric runtime doesn't extract other formats. |
| A credential or server value arrives literally as `${...}` | The variable was not the entire value. See the resolution rules under [Add the connector](#add-the-connector-to-an-eventstream). |
| Source fails with *"Connector validation failed, please retry the request."* | The source configuration contains `transforms`, which the Eventstream runtime sets itself (SMTs are not supported). Remove it. `transforms.*` keys without a `transforms` list are ignored. See [Platform constraints](#platform-constraints). Or the connector class has the same name as a built-in Eventstream connector, such as a Debezium connector; rename it as in [Test an existing connector package](#test-an-existing-connector-package). |
| `NoSuchMethodError` / `ClassCastException` / `LinkageError` at startup | Kafka, Connect or SLF4J bundled in the package. Make them `provided`. |
| Task stays RUNNING but no records arrive, and the status and runtime logs show no error; locally, the worker log repeats `UNKNOWN_TOPIC_OR_PARTITION` | Records sent to a topic other than the eventstream topic, or `topic` not set to `${es_topic}`. For Debezium, set the three topic naming settings in [Test an existing connector package](#test-an-existing-connector-package). |
| Locally, the task is RUNNING but no records arrive, and the worker log has no topic errors | The container cannot reach the source, or the credentials are wrong. A source on your machine is reachable as `host.docker.internal`, not `localhost`. Check the worker log. |
| Data replayed from the beginning | The connector started without committed offsets (for example a newly added source); `fetch` was called with `afterPosition == null`. |
| `RecordTooLargeException` / `MESSAGE_TOO_LARGE` | A record is too large for the eventstream topic. Split or trim it. |
| Duplicates after a restart | Expected with at-least-once delivery. Check that positions are exact and that consumers de-duplicate. |
| Gaps after a restart | `sourceOffset` does not describe the last delivered item, or `fetch` skips items after `afterPosition`. |
| Task stuck in stopping, rebalances time out | `poll()` blocks too long. Return within seconds. |
| `No space left on device` | Writing large temporary files. Only 64 MiB of temp space is available. |
