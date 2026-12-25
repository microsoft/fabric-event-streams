/**
 * Stored as the Earthquake Monitor item definition.
 * The item is the management page for the native items it deploys; it holds no earthquake data itself.
 */
export interface EarthquakeMonitorConfig {
  /** Prefix for the names of the deployed items. */
  namePrefix: string;
  /** Comma-separated USGS regions, for example "global" or "conus,japan". */
  regions: string;
  minMagnitude: string;
  lookbackMinutes: string;
  includeDashboard: boolean;
}

export type DeployedResourceKind = "folder" | "connector" | "connection" | "eventhouse" | "database" | "eventstream" | "dashboard";

export interface DeployedResource {
  kind: DeployedResourceKind;
  /** Fabric item type, for example "CustomStreamConnector". Empty for the folder and the connection, which aren't items. */
  type: string;
  id: string;
  displayName: string;
}

export interface EarthquakeMonitorDeployment {
  status: "Deployed" | "Failed";
  deployedAt: string;
  connectorPackage: string;
  resources: DeployedResource[];
  error?: string;
}

export interface EarthquakeMonitorItemDefinition {
  config?: EarthquakeMonitorConfig;
  deployment?: EarthquakeMonitorDeployment;
}

export const DEFAULT_CONFIG: EarthquakeMonitorConfig = {
  namePrefix: "Earthquake",
  regions: "global",
  minMagnitude: "2.5",
  lookbackMinutes: "1440",
  includeDashboard: true,
};
