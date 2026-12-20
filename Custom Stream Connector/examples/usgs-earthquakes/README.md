# Example: USGS earthquake source connector

A complete custom connector built with the [custom connector starter kit](../../starter-kit/README.md). It streams earthquakes in near real time from the public [USGS earthquake event service](https://earthquake.usgs.gov/fdsnws/event/1/) into a Fabric eventstream. No account or API key is needed.

Use it as a reference for what a finished connector looks like. To build your own, start from the starter kit, not from this copy. The build, tests, scripts and local environment are the kit's, with the package renamed and the template's "you edit here" comments removed.

## Try it without building

Each [USGS earthquake example release](https://github.com/microsoft/fabric-event-streams/releases?q=usgs-earthquakes&expanded=true) has two downloads, so you can try the connector in Fabric without installing Java or Maven. The [connector workflow](../../../.github/workflows/custom-stream-connector.yml) builds both from the tagged source after `mvn verify` and the local end-to-end test pass, and the connector package is the one the end-to-end test ran. The packages are samples for evaluation. They aren't supported for production use.

| Download | Use it when |
|----------|-------------|
| `usgs-earthquake-source-connector-<version>.zip` | You want to do each step yourself in the Fabric UI: upload the connector, design its settings, and add it to an eventstream. This is how you deploy any connector package, so it's the best way to learn the flow. |
| `usgs-earthquake-deploy-bundle-<version>.zip` | You want a running eventstream with one command. A script uploads the connector, and creates the connection and the eventstream with the Fabric REST API. |

Each download has a `.sha256` file. To check a download, compare the output of `Get-FileHash <zip>` (PowerShell) or `sha256sum <zip>` with it. The comparison isn't case-sensitive.

### Connector package

The connector package is the file you upload to Fabric. Don't extract it.

| File | Purpose |
|------|---------|
| `usgs-earthquake-source-connector-<version>.jar` | The connector, `com.contoso.earthquake.UsgsEarthquakeSourceConnector`. |
| `json-<version>.jar` | The JSON library the connector uses. |

To use it:

1. Upload the ZIP file to a custom stream connector item, as described in [Upload and manage custom stream connectors](https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/custom-connector-upload-manage). Fabric finds the connector class and fills the settings designer from the connector's settings.
1. In the package version settings, set the values in [Fabric settings](#fabric-settings): select the **Data converter component** and turn on **Support data preview**, set the default values of `topic` and `source.endpoint`, and add the `value.converter.schemas.enable` setting with the default value `false`. Fabric doesn't create that last setting from the connector, because it belongs to the data converter, not the connector.
1. Create a connection with server `https://earthquake.usgs.gov` and Basic authentication with placeholder values, for example `anonymous` and `none`. Fabric connections need credentials, but USGS doesn't use them.
1. Add the connector as a source in an eventstream, and select the connection. Data preview shows earthquakes from the last `start.lookback.minutes` right away.

### Deploy bundle

The deploy bundle contains the connector package and the script that deploys it.

```text
usgs-earthquake-deploy-bundle-<version>/
├── README.md                                       Steps to run the script.
├── usgs-earthquake-source-connector-<version>.zip  The connector package that the script uploads.
├── fabric-settings.md                              The settings to set in Fabric after the script runs.
├── local/
│   └── fabric-source.json                          Class name, connector configurations, and data converter that the script uses.
└── scripts/
    ├── deploy-fabric.ps1                           Uploads the package, and creates the connection and the eventstream.
    └── custom_stream_connector.svg                 The connector icon that the script uploads. It's the default icon that Fabric uses.
```

You need PowerShell 7, the Azure CLI, and a Fabric workspace on a Fabric (F or P) or trial capacity. To use it:

1. Extract the bundle, and open PowerShell in the extracted folder.
1. Sign in with `az login`.
1. Run the script:

   ```powershell
   $cred = [pscredential]::new('anonymous', (ConvertTo-SecureString 'none' -AsPlainText -Force))
   ./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ConnectorName 'USGS Earthquakes' `
       -PackagePath ./usgs-earthquake-source-connector-<version>.zip `
       -Server https://earthquake.usgs.gov -Credential $cred -EventstreamName usgs_earthquakes
   ```

1. The REST API can't set package version settings, so set the values in [Fabric settings](#fabric-settings) in the custom stream connector item. Without them, the eventstream still receives events, but data preview doesn't work.

To change the regions, magnitude, or lookback, edit `configurations` in `local/fabric-source.json` before you run the script.

Don't upload the deploy bundle itself to Fabric. It isn't a connector package, so the upload fails.

### Fabric settings

| Setting | Value |
|---------|-------|
| Data converter component | **JSON** |
| Support data preview | **Yes**. Queries have no side effects. |
| Default value of `topic` | `${es_topic}` |
| Default value of `source.endpoint` | `${server}` |
| `value.converter.schemas.enable` | `false`. Add this setting in the settings designer, because it isn't one of the connector's own settings. Without it, each event comes wrapped in a JSON schema envelope. |

## What it shows

| Kit concept | In this example |
|-------------|-----------------|
| `SourceClient` for an HTTP API | `UsgsSourceClient` polls `/fdsnws/event/1/query` (GeoJSON, oldest first) and checks connectivity with `/fdsnws/event/1/version`. |
| Partitions | Each region in `regions` (`global`, `conus`, `alaska`, `hawaii`, `japan`, `indonesia`, `chile`, `mediterranean`, `newzealand`) is a partition with its own bounding box. Regions can overlap, so `global` repeats events from the others. |
| Positions and offsets | The position is `<event time ms>\|<event id>`. The next query starts at that time and skips events at the same millisecond up to and including that ID, so restarts resume without gaps. Each query ends `read.delay.minutes` before now: USGS often publishes an event minutes after it happened, and the position must not move past events that are still to be published. |
| First start (`afterPosition == null`) | Reads the `start.lookback.minutes` before the read delay. |
| Errors | HTTP 429, 5xx and I/O errors are retriable; other non-200 responses fail with a clear message; HTTP 204 means no new events. |
| Output format | JSON: each earthquake becomes a flat `com.contoso.earthquake.Earthquake` struct (magnitude, place, latitude, longitude, depth, alert, tsunami, ...). With `value.converter.schemas.enable=false` in the configurations, each event is the plain earthquake object without the schema envelope. Key: the USGS event ID. |
| Tests | `UsgsSourceClientTest` runs against a mock HTTP server; `EarthquakeRecordTest` maps a real USGS feature. The local end-to-end test uses the built-in demo source, so no test depends on the live service. |

## Build this with an AI agent

An agent is optional: you can build a connector by hand from the kit and its README. An agent is a fast way to write the source-specific code, because the kit gives it the platform rules to follow in [`AGENTS.md`](../../starter-kit/AGENTS.md), and the tests that prove the result works (`mvn verify` and `scripts/local-e2e`). For more prompts, including a step-by-step approach, see the kit's [Work with an AI agent](../../starter-kit/README.md#work-with-an-ai-agent).

To build this example with an agent:

1. Copy the [`starter-kit`](../../starter-kit) folder to a new folder. Don't start from this example: it's already finished, and it doesn't include `AGENTS.md`.
1. Start your coding agent, for example GitHub Copilot or Claude Code, in the new folder (the one with `pom.xml` and `AGENTS.md`). Most agents read `AGENTS.md` automatically; Claude Code reads it through `CLAUDE.md`.
1. Give it this prompt. In one run, it produced a working connector: `mvn verify` and the local end-to-end test passed without further help.

> Implement a source connector for the USGS earthquake event service (https://earthquake.usgs.gov/fdsnws/event/1/) in this repository. Read AGENTS.md first. It should read earthquakes as GeoJSON, oldest first, using Java's HttpClient, with no authentication (keep an optional API key), and treat regions (global, conus, japan, ...) with bounding boxes as source partitions. Use the event time plus the event ID as the position, so restarts neither skip nor repeat events with the same timestamp. Output JSON structs. Keep the demo client working. Finish only when `mvn verify` and `scripts/local-e2e` pass.

The agent keeps the template's package and class names unless you ask it to rename them. Then, to look at the result and deploy it:

> Run `scripts/local-e2e` with `-Keep` and show me the records in Kafka UI.

> Deploy the connector to Fabric workspace `<workspace-id>` with `scripts/deploy-fabric.ps1`, and tell me which package settings I must set in Fabric.

Deploying needs `az login` and a workspace on a Fabric (F or P) or trial capacity.

## Configuration

| Key | Default | Description |
|-----|---------|-------------|
| `topic` | (required) | Eventstream topic. In Fabric: `${es_topic}`. |
| `source.endpoint` | (required) | `https://earthquake.usgs.gov`. In Fabric: `${server}`, the connection's server. |
| `source.api.key` | empty | Optional, sent as `X-API-Key`. USGS does not need it. |
| `regions` | `global` | Comma-separated regions to stream. |
| `min.magnitude` | `2.5` | Smallest magnitude to emit. |
| `start.lookback.minutes` | `60` | How far back to read on the first start. |
| `read.delay.minutes` | `10` | Only read events at least this old, so events USGS publishes late are not missed. Larger values miss fewer events but deliver them later. |
| `poll.interval.ms` | `30000` | Time between queries per region. |
| `batch.max.records` | `200` | Maximum events per query. |
| `partition.discovery.interval.ms` | `60000` | Kit setting. The region list comes from `regions` and does not change at runtime, so it has no effect here. |

## Build and run locally

Prerequisites and options are the same as for the starter kit (see its [Quick start](../../starter-kit/README.md#quick-start)).

```bash
mvn verify                    # unit, contract and package tests; writes target/fabric/fabric-settings.md
bash scripts/local-e2e.sh     # or: pwsh scripts/local-e2e.ps1
bash scripts/local-e2e.sh --keep   # leave it running, with Kafka UI on http://localhost:8080 (pwsh: -Keep)
```

With `--keep`, open Kafka UI and go to **Topics** > `eventstream-target` > **Messages** to see the earthquakes the connector produced, or **Kafka Connect** to see the connector, its tasks and config.

`local/fabric-source.json` holds the settings used locally and in Fabric: regions `global,conus,japan`, magnitude 1.0 and up, the last 24 hours on first start, and events without the JSON schema envelope. Locally the connection server is `demo://local`, a built-in source that generates earthquakes in the USGS GeoJSON shape, so the end-to-end test does not depend on the live service. The real client is tested against a mock HTTP server in `UsgsSourceClientTest`.

## Deploy to Fabric

After you build, `target/usgs-earthquake-source-connector-<version>.zip` is the [connector package](#connector-package). In the Fabric UI, follow the same steps as for a downloaded package (see also the kit's [Package and upload to Fabric](../../starter-kit/README.md#package-and-upload-to-fabric)), and set the [Fabric settings](#fabric-settings).

With the REST API (see the kit's [Deploy with the Fabric REST API](../../starter-kit/README.md#deploy-with-the-fabric-rest-api)), one run uploads the package and creates the connection and eventstream. The script finds the package of the last build, and passes the JSON converter from `local/fabric-source.json`. Set the [Fabric settings](#fabric-settings) in Fabric too, to enable data preview.

```powershell
$cred = [pscredential]::new('anonymous', (ConvertTo-SecureString 'none' -AsPlainText -Force))
./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ConnectorName 'USGS Earthquakes' `
    -Server https://earthquake.usgs.gov -Credential $cred -EventstreamName usgs_earthquakes
```
