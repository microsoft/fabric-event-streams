# Example: USGS earthquake source connector

A complete custom connector built with the [custom connector starter kit](../../starter-kit/README.md). It streams earthquakes in near real time from the public [USGS earthquake event service](https://earthquake.usgs.gov/fdsnws/event/1/) into a Fabric eventstream. No account or API key is needed.

Use it as a reference for what a finished connector looks like. To build your own, start from the starter kit, not from this copy. The build, tests, scripts and local environment are the kit's, with the package renamed and the template's "you edit here" comments removed.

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

This prompt, given to a coding agent (GitHub Copilot, Claude Code, ...) in a fresh copy of the starter kit, produced a working connector in one run: `mvn verify` and the local end-to-end test passed without further help.

> Implement a source connector for the USGS earthquake event service (https://earthquake.usgs.gov/fdsnws/event/1/) in this repository. Read AGENTS.md first. It should read earthquakes as GeoJSON, oldest first, using Java's HttpClient, with no authentication (keep an optional API key), and treat regions (global, conus, japan, ...) with bounding boxes as source partitions. Use the event time plus the event ID as the position, so restarts neither skip nor repeat events with the same timestamp. Output JSON structs. Keep the demo client working. Finish only when `mvn verify` and `scripts/local-e2e` pass.

The agent keeps the template's package and class names unless you ask it to rename them. Then, to look at the result and deploy it:

> Run `scripts/local-e2e` with `-Keep` and show me the records in Kafka UI.

> Deploy the connector to Fabric workspace `<workspace-id>` with `scripts/deploy-fabric.ps1`, and tell me which package settings I must set in Fabric.

Deploying needs `az login` and a workspace on a Fabric (F or P) or trial capacity.

## Configuration

| Key | Default | Description |
|-----|---------|-------------|
| `topic` | (required) | Destination topic. In Fabric: `${es_topic}`. |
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

Upload `target/usgs-earthquake-source-connector-1.0.0.zip` as described in the kit's [Package and upload to Fabric](../../starter-kit/README.md#package-and-upload-to-fabric), then set the package version settings:

| Setting | Value |
|---------|-------|
| Data converter component | **JSON** |
| Support data preview | Yes: queries have no side effects, and a new source reads the last `start.lookback.minutes`, so preview shows events right away |
| Default value of `topic` | `${es_topic}` |
| Default value of `source.endpoint` | `${server}` |

Create a connection with server `https://earthquake.usgs.gov`. Fabric connections need credentials, so use Basic authentication with placeholder values (for example `anonymous` / `none`). Add the source with ClassName `com.contoso.earthquake.UsgsEarthquakeSourceConnector` and the configurations from `local/fabric-source.json`.

With the REST API (see the kit's [Deploy with the Fabric REST API](../../starter-kit/README.md#deploy-with-the-fabric-rest-api)), the Data converter component cannot be set yet, so upload with `-SkipEventstream`, set the settings above in Fabric, then run the script again with `-ItemId` to create the connection and eventstream:

```powershell
./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ConnectorName 'USGS Earthquakes' -SkipEventstream
# set the package version settings in Fabric, then:
$cred = [pscredential]::new('anonymous', (ConvertTo-SecureString 'none' -AsPlainText -Force))
./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ItemId <item-id> `
    -Server https://earthquake.usgs.gov -Credential $cred -EventstreamName usgs_earthquakes
```

To deploy with the REST API alone, set `RecordFactory.DATA_CONVERTER` to `PASS_THROUGH` and `dataConverter` in `local/fabric-source.json` to `None`. Each event is then the USGS GeoJSON feature, unchanged, and the default Data converter component (None) works.
