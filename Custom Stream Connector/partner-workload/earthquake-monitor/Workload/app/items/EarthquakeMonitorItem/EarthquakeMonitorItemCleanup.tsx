import React, { useState } from "react";
import {
  Button, Dialog, DialogActions, DialogBody, DialogContent, DialogSurface, DialogTitle,
  MessageBar, MessageBarActions, MessageBarBody, MessageBarTitle, Spinner, Text,
} from "@fluentui/react-components";
import { DeployedResource } from "./EarthquakeMonitorItemDefinition";
import { LeftoverGroup } from "./EarthquakeDeployer";
import "./EarthquakeMonitorItem.scss";

export const KIND_LABEL: Record<DeployedResource["kind"], string> = {
  folder: "Folder", connector: "Custom stream connector", connection: "Connection", eventhouse: "Eventhouse",
  database: "KQL database", eventstream: "Eventstream", dashboard: "Real-Time dashboard",
};

interface DeleteItemsDialogProps {
  open: boolean;
  title: string;
  resources: DeployedResource[];
  busy: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}

/** Lists exactly what will be deleted, because the data in the KQL database can't be recovered afterwards. */
export function DeleteItemsDialog({ open, title, resources, busy, onConfirm, onCancel }: DeleteItemsDialogProps) {
  return (
    <Dialog open={open} modalType="alert" onOpenChange={(_, d) => { if (!d.open && !busy) onCancel(); }}>
      <DialogSurface>
        <DialogBody>
          <DialogTitle>{title}</DialogTitle>
          <DialogContent className="eq-dialog-content">
            <Text>These items will be deleted. The earthquake data in the KQL database is deleted with them and can't be recovered.</Text>
            <ul className="eq-delete-list">
              {resources.map(r => <li key={r.id}><Text weight="semibold">{KIND_LABEL[r.kind]}:</Text> {r.displayName}</li>)}
            </ul>
            <Text>Items you added to the folder yourself aren't deleted, and the folder stays if it isn't empty.</Text>
          </DialogContent>
          <DialogActions>
            <Button appearance="primary" disabled={busy} onClick={onConfirm} icon={busy ? <Spinner size="tiny" /> : undefined}>
              {busy ? "Deleting..." : "Delete"}
            </Button>
            <Button appearance="secondary" disabled={busy} onClick={onCancel}>Cancel</Button>
          </DialogActions>
        </DialogBody>
      </DialogSurface>
    </Dialog>
  );
}

interface LeftoversBannerProps {
  leftovers: LeftoverGroup[];
  onDelete: () => Promise<void>;
}

/** Shown when items from a directly deleted Earthquake Monitor item are still in the workspace. */
export function LeftoversBanner({ leftovers, onDelete }: LeftoversBannerProps) {
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  if (!leftovers.length) return null;
  const resources = leftovers.flatMap(g => g.resources);
  const owners = leftovers.length === 1 ? "an Earthquake Monitor item that was deleted" : `${leftovers.length} Earthquake Monitor items that were deleted`;

  return (
    <>
      <MessageBar intent="warning" layout="multiline" className="eq-banner">
        <MessageBarBody>
          <MessageBarTitle>Items left behind</MessageBarTitle>
          {resources.length} items created by {owners} are still in this workspace.
          {resources.some(r => r.kind === "eventstream") && " The eventstream keeps running and using capacity until it's deleted."}
        </MessageBarBody>
        <MessageBarActions>
          <Button size="small" onClick={() => setOpen(true)}>Review and delete</Button>
        </MessageBarActions>
      </MessageBar>
      <DeleteItemsDialog open={open} busy={busy} title="Delete items left behind?" resources={resources}
        onCancel={() => setOpen(false)}
        onConfirm={async () => { setBusy(true); try { await onDelete(); } finally { setBusy(false); setOpen(false); } }} />
    </>
  );
}
