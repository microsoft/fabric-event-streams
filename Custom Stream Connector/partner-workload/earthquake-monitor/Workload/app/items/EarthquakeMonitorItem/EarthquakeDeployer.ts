import { WorkloadClientAPI } from "@ms-fabric/workload-client";
import { FabricAuthenticationService } from "../../clients/FabricAuthenticationService";
import { EnvironmentConstants } from "../../constants";
import { DeployedResource, EarthquakeMonitorConfig } from "./EarthquakeMonitorItemDefinition";

/** Connector package and icon shipped with the workload (app/assets/items/EarthquakeMonitorItem/connector). */
export const CONNECTOR_PACKAGE = "usgs-earthquake-source-connector-1.0.0.zip";
const CONNECTOR_ICON = "custom_stream_connector.svg";
const ASSET_BASE = "/assets/items/EarthquakeMonitorItem/connector";
const CONNECTOR_CLASS = "com.contoso.earthquake.UsgsEarthquakeSourceConnector";
const USGS_SERVER = "https://earthquake.usgs.gov";
const TABLE = "Earthquakes";

const SCOPES = [
  "https://api.fabric.microsoft.com/Item.ReadWrite.All",
  "https://api.fabric.microsoft.com/Workspace.ReadWrite.All",
  "https://api.fabric.microsoft.com/Connection.ReadWrite.All",
].join(" ");

/**
 * Creates the table on first deployment. The JSON converter writes Kafka Connect timestamps as epoch milliseconds, so
 * the EarthquakeEvents() function converts them and keeps the latest version of each event.
 */
const DATABASE_SCHEMA = [
  ".create-merge table Earthquakes (['id']:string, ['region']:string, ['time']:long, ['updated']:long, ['magnitude']:real, " +
    "['magnitudeType']:string, ['place']:string, ['latitude']:real, ['longitude']:real, ['depthKm']:real, ['significance']:int, " +
    "['felt']:int, ['alert']:string, ['tsunami']:bool, ['status']:string, ['network']:string, ['eventType']:string, ['title']:string, ['url']:string)",
  ".create-or-alter function with (docstring = 'Earthquakes with readable times, latest version of each event') EarthquakeEvents() " +
    "{ Earthquakes | extend EventTime = unixtime_milliseconds_todatetime(['time']), UpdatedTime = unixtime_milliseconds_todatetime(updated) " +
    "| summarize arg_max(UpdatedTime, *) by id }",
].join("\n");

/**
 * Every created item carries the ID of the Earthquake Monitor item that owns it: in the description for items, in the name
 * for the connection. That's how a later Earthquake Monitor finds items left behind when their owner was deleted directly.
 */
const ownerTag = (ownerId: string) => `[eqm:${ownerId}]`;
const OWNER_TAG = /\[eqm:([0-9a-f-]{36})\]/i;
const OWNER_IN_CONNECTION = /-eqm-([0-9a-f-]{36})-/i;
const KIND_BY_TYPE: Record<string, DeployedResource["kind"]> = {
  CustomStreamConnector: "connector", Eventhouse: "eventhouse", KQLDatabase: "database", Eventstream: "eventstream", KQLDashboard: "dashboard",
};
/** Creation order. remove() deletes in reverse, so the folder goes last. */
const KIND_ORDER: DeployedResource["kind"][] = ["folder", "connector", "connection", "eventhouse", "database", "eventstream", "dashboard"];

/** Items created by an Earthquake Monitor item that no longer exists in the workspace. */
export interface LeftoverGroup { ownerId: string; resources: DeployedResource[]; }
export interface RemoveFailure { resource: DeployedResource; error: string; }

export type StepStatus = "pending" | "running" | "done" | "failed" | "skipped";
export interface DeployStep { kind: DeployedResource["kind"]; label: string; status: StepStatus; detail?: string; }
export type ProgressCallback = (steps: DeployStep[]) => void;

export class EarthquakeDeployer {
  private auth: FabricAuthenticationService;
  private api = `${EnvironmentConstants.FabricApiBaseUrl}/v1`;

  constructor(workloadClient: WorkloadClientAPI) {
    this.auth = new FabricAuthenticationService(workloadClient);
  }

  /**
   * Creates the native items in dependency order with the signed-in user's token, all in one workspace folder:
   * folder -> custom stream connector (package preloaded) -> connection -> eventhouse -> KQL database -> eventstream -> dashboard.
   */
  async deploy(workspaceId: string, ownerId: string, config: EarthquakeMonitorConfig, onProgress: ProgressCallback): Promise<DeployedResource[]> {
    const p = config.namePrefix.trim() || "Earthquake";
    const description = (what: string) => `${what}, managed by Earthquake Monitor. ${ownerTag(ownerId)}`;
    const steps: DeployStep[] = [
      { kind: "folder", label: "Workspace folder", status: "pending" },
      { kind: "connector", label: "Custom stream connector with the USGS package", status: "pending" },
      { kind: "connection", label: "Connection to earthquake.usgs.gov", status: "pending" },
      { kind: "eventhouse", label: "Eventhouse", status: "pending" },
      { kind: "database", label: `KQL database with the ${TABLE} table`, status: "pending" },
      { kind: "eventstream", label: "Eventstream: USGS source to the KQL database", status: "pending" },
      { kind: "dashboard", label: "Real-Time dashboard", status: config.includeDashboard ? "pending" : "skipped" },
    ];
    const resources: DeployedResource[] = [];
    const run = async <T extends DeployedResource>(kind: DeployedResource["kind"], fn: () => Promise<T>): Promise<T> => {
      const step = steps.find(s => s.kind === kind);
      step.status = "running"; onProgress([...steps]);
      try {
        const r = await fn();
        resources.push(r);
        step.status = "done"; step.detail = r.displayName; onProgress([...steps]);
        return r;
      } catch (e) {
        step.status = "failed"; step.detail = e?.message ?? String(e); onProgress([...steps]);
        const err = new Error(`${step.label}: ${step.detail}`) as Error & { resources: DeployedResource[] };
        err.resources = resources;
        throw err;
      }
    };

    const folder = await run("folder", async () => {
      // Folder names are unique in their parent; add a suffix when the prefix is already taken.
      const base = p.replace(/[~"#.&*:<>?/\\{|}]/g, "_");
      for (let i = 0; ; i++) {
        const displayName = i === 0 ? base : `${base} (${i + 1})`;
        try {
          const f = await this.request("POST", `/workspaces/${workspaceId}/folders`, { displayName });
          return { kind: "folder" as const, type: "", id: f.id, displayName: f.displayName };
        } catch (e) {
          if (i >= 9 || !/FolderDisplayNameAlreadyInUse/.test(e?.message ?? "")) throw e;
        }
      }
    });
    const folderId = folder.id;

    const connector = await run("connector", async () => {
      const [pkg, icon] = await Promise.all([this.asset(CONNECTOR_PACKAGE), this.asset(CONNECTOR_ICON)]);
      const item = await this.createItem(workspaceId, {
        displayName: `${p} USGS Connector`,
        description: description("USGS earthquake source connector"),
        type: "CustomStreamConnector", folderId,
        definition: { parts: [
          part("connector.json", b64Text(JSON.stringify({ connectorDescription: "USGS earthquakes (Contoso Earthquake Insights)", defaultVersion: "v1" }))),
          part(`CustomConnectorPackages/v1/${CONNECTOR_PACKAGE}`, pkg),
          part(`resources/${CONNECTOR_ICON}`, icon),
        ] },
      });
      return { kind: "connector" as const, type: "CustomStreamConnector", id: item.id, displayName: item.displayName };
    });

    const connection = await run("connection", async () => {
      // Connection names are unique in the tenant, and connections have no description, so the owner goes in the name.
      const name = `${p}-usgs-eqm-${ownerId}-${Math.random().toString(36).substring(2, 6)}`;
      const c = await this.request("POST", "/connections", {
        connectivityType: "ShareableCloud", displayName: name, privacyLevel: "None",
        connectionDetails: { type: "CustomStreamSource", creationMethod: "CustomStreamSource.Contents",
          parameters: [{ dataType: "Text", name: "server", value: USGS_SERVER }] },
        // USGS needs no authentication, but connections need credentials.
        credentialDetails: { singleSignOnType: "None", connectionEncryption: "NotEncrypted", skipTestConnection: false,
          credentials: { credentialType: "Basic", username: "anonymous", password: "none" } },
      });
      return { kind: "connection" as const, type: "", id: c.id, displayName: c.displayName };
    });

    const eventhouse = await run("eventhouse", async () => {
      const item = await this.createItem(workspaceId, { displayName: `${p} Eventhouse`, type: "Eventhouse", folderId,
        description: description("Eventhouse for USGS earthquakes") });
      return { kind: "eventhouse" as const, type: "Eventhouse", id: item.id, displayName: item.displayName };
    });

    const database = await run("database", async () => {
      const item = await this.createItem(workspaceId, {
        displayName: `${p} DB`, type: "KQLDatabase", folderId, description: description("USGS earthquake data"),
        definition: { parts: [
          part("DatabaseProperties.json", b64Text(JSON.stringify({ databaseType: "ReadWrite", parentEventhouseItemId: eventhouse.id }))),
          part("DatabaseSchema.kql", b64Text(DATABASE_SCHEMA)),
        ] },
      });
      return { kind: "database" as const, type: "KQLDatabase", id: item.id, displayName: item.displayName };
    });

    await run("eventstream", async () => {
      const configurations: Record<string, string> = {
        ClassName: CONNECTOR_CLASS,
        topic: "${es_topic}",
        "source.endpoint": "${server}",
        regions: config.regions,
        "min.magnitude": config.minMagnitude,
        "start.lookback.minutes": config.lookbackMinutes,
        "poll.interval.ms": "30000",
        // Eventstreams created with the API don't take the converter from the package settings.
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
      };
      const topology = {
        sources: [{ name: "usgs-earthquakes", type: "CustomStreamConnector", properties: {
          dataConnectionId: connection.id, workspaceId, itemId: connector.id,
          configurations: Object.entries(configurations).map(([key, value]) => ({ key, value })) } }],
        streams: [{ name: "earthquakes-stream", type: "DefaultStream", properties: {}, inputNodes: [{ name: "usgs-earthquakes" }] }],
        destinations: [{ name: "earthquake-db", type: "Eventhouse", properties: {
          dataIngestionMode: "ProcessedIngestion", workspaceId, itemId: database.id,
          // The database name in the Eventhouse, which is the item ID for databases created with the API.
          databaseName: database.id, tableName: TABLE,
          inputSerialization: { type: "Json", properties: { encoding: "UTF8" } } },
          inputNodes: [{ name: "earthquakes-stream" }] }],
        operators: [] as unknown[],
        compatibilityLevel: "1.1",
      };
      const item = await this.createItem(workspaceId, {
        displayName: `${p.replace(/[^A-Za-z0-9_]/g, "_")}_stream`, type: "Eventstream", folderId,
        description: description("Streams USGS earthquakes to the KQL database"),
        definition: { parts: [part("eventstream.json", b64Text(JSON.stringify(topology)))] },
      });
      return { kind: "eventstream" as const, type: "Eventstream", id: item.id, displayName: item.displayName };
    });

    if (config.includeDashboard) {
      await run("dashboard", async () => {
        const db = await this.request("GET", `/workspaces/${workspaceId}/kqlDatabases/${database.id}`);
        const item = await this.createItem(workspaceId, {
          displayName: `${p} Dashboard`, type: "KQLDashboard", folderId, description: description("Earthquake dashboard"),
          definition: { parts: [part("RealTimeDashboard.json", b64Text(JSON.stringify(
            dashboard(`${p} Dashboard`, workspaceId, database.id, db.properties.queryServiceUri))))] },
        });
        return { kind: "dashboard" as const, type: "KQLDashboard", id: item.id, displayName: item.displayName };
      });
    }
    return resources;
  }

  /** Status of the eventstream's source and destination, from the topology API. */
  async eventstreamStatus(workspaceId: string, eventstreamId: string): Promise<{ name: string; role: string; status: string }[]> {
    const t = await this.request("GET", `/workspaces/${workspaceId}/eventstreams/${eventstreamId}/topology`);
    return [
      ...(t.sources ?? []).map((s: any) => ({ name: s.name, role: "Source", status: s.status })),
      ...(t.destinations ?? []).map((d: any) => ({ name: d.name, role: "Destination", status: d.status })),
    ];
  }

  /**
   * Deletes the deployed items, the connection and then the folder, newest first. Items already deleted count as removed.
   * Returns the ones that couldn't be deleted.
   */
  async remove(workspaceId: string, resources: DeployedResource[]): Promise<RemoveFailure[]> {
    const failed: RemoveFailure[] = [];
    const path = (r: DeployedResource) =>
      r.kind === "connection" ? `/connections/${r.id}` :
      r.kind === "folder" ? `/workspaces/${workspaceId}/folders/${r.id}` : `/workspaces/${workspaceId}/items/${r.id}`;
    for (const r of [...resources].reverse()) {
      try {
        await this.request("DELETE", path(r));
      } catch (e) {
        const message: string = e?.message ?? String(e);
        if (/404|NotFound/i.test(message)) continue;
        failed.push({ resource: r, error: /FolderNotEmpty/.test(message)
          ? "The folder has other items in it. Move or delete them, then try again." : message });
      }
    }
    return failed;
  }

  /** Finds items created by Earthquake Monitor items that were deleted from this workspace without removing their deployment. */
  async findLeftovers(workspaceId: string): Promise<LeftoverGroup[]> {
    const items = await this.list(`/workspaces/${workspaceId}/items`);
    const existing = new Set(items.map(i => i.id));
    const groups = new Map<string, any[]>();
    for (const i of items) {
      const owner = OWNER_TAG.exec(i.description ?? "")?.[1]?.toLowerCase();
      if (owner && !existing.has(owner) && KIND_BY_TYPE[i.type]) groups.set(owner, [...(groups.get(owner) ?? []), i]);
    }
    if (!groups.size) return [];

    const [folders, connections] = await Promise.all([
      this.list(`/workspaces/${workspaceId}/folders`),
      // Connections are tenant-level; skip them rather than fail if the user can't list them.
      this.list("/connections").catch((): any[] => []),
    ]);
    return [...groups].map(([ownerId, owned]) => {
      const resources: DeployedResource[] = owned.map(i => ({ kind: KIND_BY_TYPE[i.type], type: i.type, id: i.id, displayName: i.displayName }));
      for (const c of connections) {
        if (OWNER_IN_CONNECTION.exec(c.displayName ?? "")?.[1]?.toLowerCase() === ownerId) {
          resources.push({ kind: "connection", type: "", id: c.id, displayName: c.displayName });
        }
      }
      for (const folderId of new Set(owned.map(i => i.folderId).filter(Boolean))) {
        const f = folders.find(x => x.id === folderId);
        if (f) resources.push({ kind: "folder", type: "", id: f.id, displayName: f.displayName });
      }
      resources.sort((a, b) => KIND_ORDER.indexOf(a.kind) - KIND_ORDER.indexOf(b.kind));
      return { ownerId, resources };
    });
  }

  /** Reads every page of a Fabric list API. */
  private async list(path: string): Promise<any[]> {
    const all: any[] = [];
    for (let next: string | undefined = path; next;) {
      const page = await this.request("GET", next);
      all.push(...(page?.value ?? []));
      next = page?.continuationUri;
    }
    return all;
  }

  private async asset(name: string): Promise<string> {
    const res = await fetch(`${ASSET_BASE}/${name}`);
    if (!res.ok) throw new Error(`Couldn't load ${name} from the workload (HTTP ${res.status}).`);
    return b64Bytes(new Uint8Array(await res.arrayBuffer()));
  }

  /** Creates an item and waits for the long-running operation when the API returns 202. */
  private async createItem(workspaceId: string, body: any): Promise<{ id: string; displayName: string }> {
    const res = await this.raw("POST", `/workspaces/${workspaceId}/items`, body);
    if (res.status !== 202) return res.json();
    const op = res.headers.get("Location") ||
      (res.headers.get("x-ms-operation-id") ? `${this.api}/operations/${res.headers.get("x-ms-operation-id")}` : undefined);
    if (op) {
      for (;;) {
        await sleep(Number(res.headers.get("Retry-After") ?? 3) * 1000);
        const s = await (await this.raw("GET", op)).json();
        if (s.status === "Succeeded") return (await this.raw("GET", `${op}/result`)).json();
        if (s.status === "Failed" || s.status === "Undefined") throw new Error(s.error?.message ?? `Operation ${s.status}`);
      }
    }
    // The operation headers aren't readable: wait for the item to appear instead.
    for (let i = 0; i < 60; i++) {
      await sleep(3000);
      const list = await this.request("GET", `/workspaces/${workspaceId}/items?type=${body.type}`);
      const found = list.value?.find((x: any) => x.displayName === body.displayName);
      if (found) return found;
    }
    throw new Error(`Timed out waiting for ${body.type} ${body.displayName}.`);
  }

  private async request(method: string, path: string, body?: any): Promise<any> {
    const res = await this.raw(method, path, body);
    if (res.status !== 200 && res.status !== 201) return undefined;
    // Some APIs, such as DELETE, return 200 with an empty body.
    const text = await res.text();
    return text ? JSON.parse(text) : undefined;
  }

  private async raw(method: string, pathOrUrl: string, body?: any): Promise<Response> {
    const token = await this.auth.acquireAccessToken(SCOPES);
    const res = await fetch(pathOrUrl.startsWith("http") ? pathOrUrl : `${this.api}${pathOrUrl}`, {
      method,
      headers: { Authorization: `Bearer ${token.token}`, "Content-Type": "application/json" },
      body: body ? JSON.stringify(body) : undefined,
    });
    if (!res.ok) {
      let msg = `HTTP ${res.status}`;
      try { const e = await res.json(); msg = `${e.errorCode ?? res.status}: ${e.message ?? JSON.stringify(e)}`; } catch { /* no body */ }
      throw new Error(msg);
    }
    return res;
  }
}

function part(path: string, payload: string) { return { path, payload, payloadType: "InlineBase64" }; }
function sleep(ms: number) { return new Promise(r => setTimeout(r, ms)); }
function b64Text(text: string) { return b64Bytes(new TextEncoder().encode(text)); }
function b64Bytes(bytes: Uint8Array) {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}

/** Real-Time dashboard over EarthquakeEvents(), with a time range parameter that defaults to the last 24 hours. */
function dashboard(title: string, workspaceId: string, databaseId: string, clusterUri: string) {
  const id = () => crypto.randomUUID();
  const ds = id(), page = id();
  const base = "EarthquakeEvents() | where EventTime between (_startTime .. _endTime)";
  const tiles: { title: string; visualType: string; layout: any; text: string; visualOptions?: any }[] = [
    { title: "Earthquakes", visualType: "card", layout: { x: 0, y: 0, width: 4, height: 4 }, text: `${base} | count` },
    { title: "Strongest", visualType: "card", layout: { x: 4, y: 0, width: 4, height: 4 }, text: `${base} | summarize ['Max magnitude'] = max(magnitude)` },
    { title: "Tsunami flags", visualType: "card", layout: { x: 8, y: 0, width: 4, height: 4 }, text: `${base} | where tsunami | count` },
    { title: "Where", visualType: "map", layout: { x: 0, y: 4, width: 12, height: 9 },
      visualOptions: { map__type: "bubble", map__latitudeColumn: "latitude", map__longitudeColumn: "longitude", map__labelColumn: "place",
        map__sizeColumn: "magnitude", map__sizeDisabled: false, map__geoType: "numeric", map__geoPointColumn: null },
      text: `${base} | project latitude, longitude, place, magnitude` },
    { title: "Per hour by magnitude", visualType: "column", layout: { x: 12, y: 0, width: 12, height: 6 },
      text: `${base} | extend Band = case(magnitude >= 6, '6+', magnitude >= 5, '5-6', magnitude >= 4, '4-5', '<4') | summarize count() by bin(EventTime, 1h), Band` },
    { title: "Latest earthquakes", visualType: "table", layout: { x: 12, y: 6, width: 12, height: 7 },
      text: `${base} | top 50 by EventTime desc | project EventTime, magnitude, place, depthKm, alert, tsunami, url` },
  ];
  const queries = tiles.map(() => id());
  return {
    schema_version: "52", title,
    autoRefresh: { enabled: true, defaultInterval: "30s", minInterval: "30s" },
    baseQueries: [] as unknown[],
    pages: [{ name: "Overview", id: page }],
    dataSources: [{ kind: "kusto-trident", scopeId: "kusto-trident", clusterUri, database: databaseId, name: "Earthquakes", workspace: workspaceId, id: ds }],
    parameters: [{ kind: "duration", id: id(), displayName: "Time range", description: "", beginVariableName: "_startTime", endVariableName: "_endTime",
      defaultValue: { kind: "dynamic", count: 24, unit: "hours" }, showOnPages: { kind: "all" } }],
    queries: tiles.map((t, i) => ({ id: queries[i], text: t.text, dataSource: { kind: "inline", dataSourceId: ds }, usedVariables: ["_startTime", "_endTime"] })),
    tiles: tiles.map((t, i) => ({ id: id(), title: t.title, visualType: t.visualType, pageId: page, layout: t.layout,
      queryRef: { kind: "query", queryId: queries[i] }, visualOptions: t.visualOptions ?? {} })),
  };
}
