import React from "react";
import {
  Button, Checkbox, Field, Input, Spinner, Text, Title3, Body1, Caption1,
} from "@fluentui/react-components";
import { CheckmarkCircle20Filled, DismissCircle20Filled, Circle20Regular, SubtractCircle20Regular } from "@fluentui/react-icons";
import { ItemEditorDefaultView } from "../../components/ItemEditor";
import { EarthquakeMonitorConfig } from "./EarthquakeMonitorItemDefinition";
import { DeployStep } from "./EarthquakeDeployer";
import "./EarthquakeMonitorItem.scss";

interface Props {
  config: EarthquakeMonitorConfig;
  onConfigChange: (c: EarthquakeMonitorConfig) => void;
  onDeploy: () => void;
  deploying: boolean;
  steps?: DeployStep[];
  error?: string;
  banner?: React.ReactNode;
}

/** First run: collect a few settings, then deploy the native items. */
export function EarthquakeMonitorItemEmptyView({ config, onConfigChange, onDeploy, deploying, steps, error, banner }: Props) {
  const set = (patch: Partial<EarthquakeMonitorConfig>) => onConfigChange({ ...config, ...patch });
  const valid = config.namePrefix.trim() && config.regions.trim() && !isNaN(Number(config.minMagnitude)) && Number(config.lookbackMinutes) > 0;

  return (
    <ItemEditorDefaultView center={{ content: (
      <div className="eq-view">
        {banner}
        <Title3>Set up Earthquake Monitor</Title3>
        <Body1 className="eq-intro">
          Earthquake Monitor streams earthquakes from the USGS earthquake service into this workspace. It creates these Fabric items
          for you, all of which you own and can open and change: a custom stream connector with the USGS connector preloaded,
          a connection, an eventhouse and KQL database, an eventstream that runs the connector, and a Real-Time dashboard.
        </Body1>

        <div className="eq-form">
          <Field label="Item name prefix" hint="Used in the names of the items this creates." required>
            <Input value={config.namePrefix} disabled={deploying} onChange={(_, d) => set({ namePrefix: d.value })} />
          </Field>
          <Field label="Regions" hint="Comma-separated: global, conus, alaska, hawaii, japan, indonesia, chile, mediterranean, newzealand." required>
            <Input value={config.regions} disabled={deploying} onChange={(_, d) => set({ regions: d.value })} />
          </Field>
          <Field label="Minimum magnitude" hint="Smallest earthquake to include. 2.5 is about the smallest that people feel." required>
            <Input type="number" value={config.minMagnitude} disabled={deploying} onChange={(_, d) => set({ minMagnitude: d.value })} />
          </Field>
          <Field label="Start with the last (minutes)" hint="History to read on the first start. 1440 is 24 hours." required>
            <Input type="number" value={config.lookbackMinutes} disabled={deploying} onChange={(_, d) => set({ lookbackMinutes: d.value })} />
          </Field>
          <Checkbox label="Create a Real-Time dashboard" checked={config.includeDashboard} disabled={deploying}
            onChange={(_, d) => set({ includeDashboard: !!d.checked })} />
        </div>

        <Button appearance="primary" disabled={!valid || deploying} onClick={onDeploy}>
          {deploying ? "Deploying..." : "Deploy"}
        </Button>

        {steps && <DeploySteps steps={steps} />}
        {error && <Text className="eq-error">{error}</Text>}
      </div>
    ) }} />
  );
}

export function DeploySteps({ steps }: { steps: DeployStep[] }) {
  return (
    <ul className="eq-steps">
      {steps.map(s => (
        <li key={s.kind}>
          {s.status === "running" ? <Spinner size="extra-tiny" /> :
            s.status === "done" ? <CheckmarkCircle20Filled className="eq-ok" /> :
            s.status === "failed" ? <DismissCircle20Filled className="eq-fail" /> :
            s.status === "skipped" ? <SubtractCircle20Regular /> : <Circle20Regular />}
          <span>{s.label}</span>
          {s.detail && <Caption1 className={s.status === "failed" ? "eq-fail" : "eq-detail"}>{s.detail}</Caption1>}
        </li>
      ))}
    </ul>
  );
}
