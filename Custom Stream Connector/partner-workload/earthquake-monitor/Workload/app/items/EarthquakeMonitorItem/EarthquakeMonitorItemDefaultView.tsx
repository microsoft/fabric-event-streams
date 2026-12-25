import React, { ReactNode, useEffect, useState } from "react";
import {
  Button, Badge, Body1, Title3, Table, TableBody, TableCell, TableHeader, TableHeaderCell, TableRow, Text,
  MessageBar, MessageBarBody,
} from "@fluentui/react-components";
import { ArrowClockwise20Regular, Delete20Regular, Open20Regular } from "@fluentui/react-icons";
import { WorkloadClientAPI } from "@ms-fabric/workload-client";
import { ItemEditorDefaultView } from "../../components/ItemEditor";
import { callNavigationNavigate, navigateToItem } from "../../controller/NavigationController";
import { EarthquakeMonitorItemDefinition } from "./EarthquakeMonitorItemDefinition";
import { EarthquakeDeployer } from "./EarthquakeDeployer";
import { DeleteItemsDialog, KIND_LABEL } from "./EarthquakeMonitorItemCleanup";
import "./EarthquakeMonitorItem.scss";

// Fabric web routes for item types that the starter kit's navigateToItem maps incorrectly.
const ITEM_ROUTES: Record<string, string> = { CustomStreamConnector: "customconnectors", KQLDatabase: "databases" };

function openItem(workloadClient: WorkloadClientAPI, workspaceId: string, r: { id: string; type?: string; displayName: string }) {
  const route = ITEM_ROUTES[r.type ?? ""];
  return route
    ? callNavigationNavigate(workloadClient, "host", `/groups/${workspaceId}/${route}/${r.id}`)
    : navigateToItem(workloadClient, { id: r.id, type: r.type, workspaceId, displayName: r.displayName } as any);
}

interface Props {
  workloadClient: WorkloadClientAPI;
  workspaceId: string;
  definition: EarthquakeMonitorItemDefinition;
  banner?: ReactNode;
  /** Deletes the deployed items. Resolves when done; failures are shown through removeError. */
  onRemove: () => Promise<void>;
  removeError?: string;
}

/** After deployment: what was created, links to open each item, and the eventstream's status. */
export function EarthquakeMonitorItemDefaultView({ workloadClient, workspaceId, definition, banner, onRemove, removeError }: Props) {
  const { config, deployment } = definition;
  const [status, setStatus] = useState<{ name: string; role: string; status: string }[]>();
  const [statusError, setStatusError] = useState<string>();
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [removing, setRemoving] = useState(false);
  const eventstream = deployment?.resources.find(r => r.kind === "eventstream");
  const folder = deployment?.resources.find(r => r.kind === "folder");

  const refresh = async () => {
    if (!eventstream) return;
    setStatusError(undefined);
    try { setStatus(await new EarthquakeDeployer(workloadClient).eventstreamStatus(workspaceId, eventstream.id)); }
    catch (e) { setStatusError(e?.message ?? String(e)); }
  };
  useEffect(() => { refresh(); }, [eventstream?.id]);

  return (
    <ItemEditorDefaultView center={{ content: (
      <div className="eq-view">
        {banner}
        <Title3>Earthquake Monitor</Title3>
        <Body1 className="eq-intro">
          Streaming earthquakes of magnitude {config?.minMagnitude} and up in {config?.regions} from the USGS earthquake service.
          Deployed {deployment ? new Date(deployment.deployedAt).toLocaleString() : ""} with connector package {deployment?.connectorPackage}.
          Query the data with the EarthquakeEvents() function in the KQL database.
        </Body1>

        <MessageBar intent="info" layout="multiline" className="eq-banner">
          <MessageBarBody>
            Deleting this Earthquake Monitor item doesn't delete the items it created. To delete them, select Remove deployment first.
          </MessageBarBody>
        </MessageBar>

        <Text weight="semibold">Items in this workspace{folder ? ` (folder ${folder.displayName})` : ""}</Text>
        <Table size="small" className="eq-table">
          <TableHeader><TableRow>
            <TableHeaderCell className="eq-col-type">Type</TableHeaderCell>
            <TableHeaderCell>Name</TableHeaderCell>
            <TableHeaderCell className="eq-col-action" />
          </TableRow></TableHeader>
          <TableBody>
            {deployment?.resources.filter(r => r.kind !== "folder").map(r => (
              <TableRow key={r.id}>
                <TableCell>{KIND_LABEL[r.kind]}</TableCell>
                <TableCell>{r.displayName}</TableCell>
                <TableCell>{r.type && (
                  <Button size="small" appearance="subtle" icon={<Open20Regular />}
                    onClick={() => openItem(workloadClient, workspaceId, r)}>
                    Open
                  </Button>)}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>

        <div className="eq-status-header">
          <Text weight="semibold">Eventstream status</Text>
          <Button size="small" appearance="subtle" icon={<ArrowClockwise20Regular />} onClick={refresh}>Refresh</Button>
        </div>
        {statusError && <Text className="eq-error">{statusError}</Text>}
        <ul className="eq-steps">
          {status?.map(s => (
            <li key={s.role + s.name}>
              <Badge appearance="filled" color={s.status === "Running" ? "success" : s.status === "Failed" ? "danger" : "informative"}>{s.status}</Badge>
              <span>{s.role}: {s.name}</span>
            </li>
          ))}
        </ul>

        <div>
          <Button icon={<Delete20Regular />} disabled={!deployment?.resources.length} onClick={() => setConfirmOpen(true)}>
            Remove deployment
          </Button>
        </div>
        {removeError && <Text className="eq-error">{removeError}</Text>}
        <DeleteItemsDialog open={confirmOpen} busy={removing} title="Remove deployment?" resources={deployment?.resources ?? []}
          onCancel={() => setConfirmOpen(false)}
          onConfirm={async () => { setRemoving(true); try { await onRemove(); } finally { setRemoving(false); setConfirmOpen(false); } }} />
      </div>
    ) }} />
  );
}
