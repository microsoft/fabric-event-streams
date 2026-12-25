import React, { useEffect, useState } from "react";
import { useParams, useLocation } from "react-router-dom";
import { NotificationType } from "@ms-fabric/workload-client";
import { PageProps, ContextProps } from "../../App";
import { ItemWithDefinition, getWorkloadItem, callGetItem, saveWorkloadItem } from "../../controller/ItemCRUDController";
import { callOpenSettings } from "../../controller/SettingsController";
import { callNotificationOpen } from "../../controller/NotificationController";
import { ItemEditor } from "../../components/ItemEditor";
import { EarthquakeMonitorItemDefinition, EarthquakeMonitorConfig, DEFAULT_CONFIG } from "./EarthquakeMonitorItemDefinition";
import { EarthquakeDeployer, DeployStep, CONNECTOR_PACKAGE, LeftoverGroup, RemoveFailure } from "./EarthquakeDeployer";
import { EarthquakeMonitorItemEmptyView } from "./EarthquakeMonitorItemEmptyView";
import { EarthquakeMonitorItemDefaultView } from "./EarthquakeMonitorItemDefaultView";
import { LeftoversBanner, KIND_LABEL } from "./EarthquakeMonitorItemCleanup";
import { EarthquakeMonitorItemRibbon } from "./EarthquakeMonitorItemRibbon";
import "./EarthquakeMonitorItem.scss";

export const EDITOR_VIEW_TYPES = { EMPTY: "empty", DEFAULT: "default" } as const;

export function EarthquakeMonitorItemEditor(props: PageProps) {
  const { workloadClient } = props;
  const pageContext = useParams<ContextProps>();
  const { pathname } = useLocation();

  const [isLoading, setIsLoading] = useState(true);
  const [item, setItem] = useState<ItemWithDefinition<EarthquakeMonitorItemDefinition>>();
  const [config, setConfig] = useState<EarthquakeMonitorConfig>(DEFAULT_CONFIG);
  const [deploying, setDeploying] = useState(false);
  const [steps, setSteps] = useState<DeployStep[]>();
  const [error, setError] = useState<string>();
  const [removeError, setRemoveError] = useState<string>();
  const [leftovers, setLeftovers] = useState<LeftoverGroup[]>([]);
  const [viewSetter, setViewSetter] = useState<((view: string) => void) | null>(null);

  useEffect(() => {
    (async () => {
      if (!pageContext.itemObjectId || item?.id === pageContext.itemObjectId) { setIsLoading(false); return; }
      setIsLoading(true);
      try {
        const loaded = await getWorkloadItem<EarthquakeMonitorItemDefinition>(workloadClient, pageContext.itemObjectId);
        const definition = loaded.definition ?? {};
        setItem({ ...loaded, definition });
        setConfig(definition.config ?? { ...DEFAULT_CONFIG, namePrefix: sanitizePrefix(loaded.displayName) });
        if (definition.deployment?.status === "Failed") setError(definition.deployment.error);
      } catch (e) {
        setItem(undefined);
      }
      setIsLoading(false);
    })();
  }, [pageContext, pathname]);

  const deployed = item?.definition?.deployment?.status === "Deployed";

  // Look for items from Earthquake Monitor items that were deleted without removing their deployment.
  const scanLeftovers = async (workspaceId: string) => {
    try { setLeftovers(await new EarthquakeDeployer(workloadClient).findLeftovers(workspaceId)); }
    catch { setLeftovers([]); }
  };
  useEffect(() => { if (item?.workspaceId) scanLeftovers(item.workspaceId); }, [item?.id]);

  async function deleteLeftovers() {
    const deployer = new EarthquakeDeployer(workloadClient);
    const failed: RemoveFailure[] = [];
    for (const g of leftovers) failed.push(...await deployer.remove(item.workspaceId, g.resources));
    await scanLeftovers(item.workspaceId);
    if (failed.length) callNotificationOpen(workloadClient, "Some items weren't deleted", describeFailures(failed), NotificationType.Error, undefined);
    else callNotificationOpen(workloadClient, "Items deleted", "The items left behind were deleted.", undefined, undefined);
  }

  async function removeDeployment() {
    setRemoveError(undefined);
    const deployment = item.definition.deployment;
    const failed = await new EarthquakeDeployer(workloadClient).remove(item.workspaceId, deployment.resources);
    if (!failed.length) {
      setSteps(undefined);
      await save({ config });
      callNotificationOpen(workloadClient, "Deployment removed", `Deleted ${deployment.resources.length} items.`, undefined, undefined);
      return;
    }
    // Keep track of what's still there so Remove deployment can be tried again.
    await save({ config, deployment: { ...deployment, resources: deployment.resources.filter(r => failed.some(f => f.resource.id === r.id)) } });
    setRemoveError(describeFailures(failed));
  }

  useEffect(() => {
    if (!isLoading && item && viewSetter) viewSetter(deployed ? EDITOR_VIEW_TYPES.DEFAULT : EDITOR_VIEW_TYPES.EMPTY);
  }, [isLoading, item, viewSetter, deployed]);

  async function save(definition: EarthquakeMonitorItemDefinition) {
    await saveWorkloadItem<EarthquakeMonitorItemDefinition>(workloadClient, { ...item, definition });
    setItem({ ...item, definition });
  }

  async function deploy() {
    setDeploying(true); setError(undefined);
    const deployer = new EarthquakeDeployer(workloadClient);
    try {
      // Remove what a failed attempt left behind, so names don't collide.
      const leftovers = item.definition?.deployment?.resources ?? [];
      if (leftovers.length) await deployer.remove(item.workspaceId, leftovers);

      const resources = await deployer.deploy(item.workspaceId, item.id, config, setSteps);
      await save({ config, deployment: { status: "Deployed", deployedAt: new Date().toISOString(), connectorPackage: CONNECTOR_PACKAGE, resources } });
      callNotificationOpen(workloadClient, "Earthquake Monitor deployed", `Created ${resources.length} items in this workspace.`, undefined, undefined);
    } catch (e) {
      const message = e?.message ?? String(e);
      setError(message);
      await save({ config, deployment: { status: "Failed", deployedAt: new Date().toISOString(), connectorPackage: CONNECTOR_PACKAGE,
        resources: e?.resources ?? [], error: message } }).catch((): void => undefined);
      callNotificationOpen(workloadClient, "Deployment failed", message, NotificationType.Error, undefined);
    }
    setDeploying(false);
  }

  const openSettings = async () => {
    if (!item) return;
    const res = await callGetItem(workloadClient, item.id);
    await callOpenSettings(workloadClient, res.item, "About");
  };

  const banner = <LeftoversBanner leftovers={leftovers} onDelete={deleteLeftovers} />;
  const views = [
    { name: EDITOR_VIEW_TYPES.EMPTY, component: (
      <EarthquakeMonitorItemEmptyView config={config} onConfigChange={setConfig} onDeploy={deploy}
        deploying={deploying} steps={steps} error={error} banner={banner} />
    ) },
    { name: EDITOR_VIEW_TYPES.DEFAULT, component: item?.definition ? (
      <EarthquakeMonitorItemDefaultView workloadClient={workloadClient} workspaceId={item.workspaceId} definition={item.definition}
        banner={banner} onRemove={removeDeployment} removeError={removeError} />
    ) : <div /> },
  ];

  return (
    <ItemEditor
      isLoading={isLoading}
      loadingMessage="Loading Earthquake Monitor..."
      ribbon={(context) => (
        <EarthquakeMonitorItemRibbon {...props} viewContext={context} isSaveButtonEnabled={false}
          saveItemCallback={async () => undefined} openSettingsCallback={openSettings} />
      )}
      views={views}
      viewSetter={(setCurrentView) => { if (!viewSetter) setViewSetter(() => setCurrentView); }}
    />
  );
}

function sanitizePrefix(name?: string) {
  return (name ?? "Earthquake").replace(/[^A-Za-z0-9 _-]/g, "").trim().substring(0, 40) || "Earthquake";
}

function describeFailures(failed: RemoveFailure[]) {
  return "Couldn't delete: " + failed.map(f => `${KIND_LABEL[f.resource.kind]} ${f.resource.displayName} (${f.error})`).join("; ");
}
