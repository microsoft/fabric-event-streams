# Sample: Earthquake Monitor partner workload

A sample Fabric partner workload, built with the [Microsoft Fabric Extensibility Toolkit](https://github.com/microsoft/fabric-extensibility-toolkit), that ships a custom stream connector to its users. Its **Earthquake Monitor** item creates Fabric native items in the user's workspace: a custom stream connector with the [USGS earthquake example connector](../../examples/usgs-earthquakes/README.md) package preloaded, and an eventstream, KQL database and Real-Time dashboard that use it. The user doesn't upload a package or design an eventstream.

Use it as a reference for how a workload can deploy and manage native items, including a custom stream connector, with the Fabric REST APIs. It's a sample for evaluation. It isn't supported for production use.

## What the item does

A user creates an **Earthquake Monitor** item, sets a name prefix, the USGS regions, the minimum magnitude and how far back to read on first start, and selects **Deploy**. The item creates these items with the user's own permissions, all in one new workspace folder named after the prefix:

| Item | What it is |
|------|------------|
| Custom stream connector | `<prefix> USGS Connector`, with `usgs-earthquake-source-connector-1.0.0.zip` uploaded as version `v1`. |
| Connection | A connection to `https://earthquake.usgs.gov`, with placeholder Basic credentials. USGS doesn't need credentials, but Fabric connections do. |
| Eventhouse and KQL database | `<prefix> Eventhouse` and `<prefix> DB`, with an `Earthquakes` table and an `EarthquakeEvents()` function that converts times and keeps the latest version of each event. |
| Eventstream | `<prefix>_stream`. Its source is the custom stream connector with the connection, and its destination is the `Earthquakes` table. |
| Real-Time dashboard | Optional. `<prefix> Dashboard`, with counts, a map, magnitudes per hour, and the latest earthquakes. |

After deployment, the item lists the created items, opens each one, and shows the eventstream's source and destination status. Earthquakes reach the table within a few minutes.

**Remove deployment** deletes the created items, the connection and the folder. Deleting the Earthquake Monitor item itself doesn't delete them, because Fabric deletes a workload item without running workload code unless the workload has a backend, which this sample doesn't. To recover, each created item is tagged with the ID of the Earthquake Monitor item that created it: in the item description, and in the connection name. When an Earthquake Monitor item opens and finds items whose owner no longer exists in the workspace, it offers to delete them.

## What it shows

| Workload concept | In this sample |
|------------------|----------------|
| Ship a connector package with a workload | The connector package is a static asset of the workload frontend. The item reads it and sends it as the `CustomConnectorPackages/v1/<package>.zip` part of the custom stream connector's definition in [Create Item](https://learn.microsoft.com/rest/api/fabric/core/items/create-item). |
| Create native items in dependency order | [`EarthquakeDeployer.ts`](Workload/app/items/EarthquakeMonitorItem/EarthquakeDeployer.ts) creates the folder, connector, connection, Eventhouse, KQL database, eventstream and dashboard, and passes each item's ID to the next. Long-running create operations are polled until they finish. |
| Configure the connector in the eventstream | The eventstream definition sets the connector's class name and configurations, including `${es_topic}` and `${server}`, and the JSON data converter. |
| Store the item's state | The item definition stores the settings and the list of created items, so the item can show, open and remove them later. |
| Call Fabric APIs as the user | The frontend gets a token for the Fabric API scopes in [Permissions](#permissions) from the workload client, so every item is created with the user's own permissions. |

## Files

```text
earthquake-monitor/
├── README.md
├── setup.ps1                     Creates the workload: clones the toolkit, adds the item, downloads the connector package.
└── Workload/                     Files that setup.ps1 adds to the toolkit's Workload folder.
    ├── Manifest/
    │   ├── Product.json          The workload's Workloads hub page and create card. Replaces the toolkit's.
    │   ├── assets/               The item icon, and display names and descriptions (translations.json replaces the toolkit's).
    │   └── items/EarthquakeMonitorItem/   The item manifest.
    └── app/
        ├── assets/items/EarthquakeMonitorItem/   Editor image, and the connector icon uploaded with the package.
        └── items/EarthquakeMonitorItem/          The item editor and EarthquakeDeployer.ts.
```

The connector package isn't in this folder. `setup.ps1` downloads it from the [USGS earthquake example release](https://github.com/microsoft/fabric-event-streams/releases/tag/usgs-earthquakes-v1.0.0) and checks its SHA-256 hash.

`setup.ps1` also makes small changes to three toolkit files:

- `app/App.tsx`: adds the item's editor route.
- `package.json`: updates `@fluentui/react-icons`, adds `express` for the toolkit's dev server, and adds `terser-webpack-plugin` for the next change.
- `webpack.config.js`: minifies the production build in a single pass. With webpack's default of two passes, the published item opens as a blank page with no error. Developer mode doesn't minify the code, so it isn't affected.

## Prerequisites

- Windows with PowerShell 7, Git, Node.js 22 LTS and the Azure CLI. These are the toolkit's prerequisites; see its [setup guide](https://learn.microsoft.com/fabric/extensibility-toolkit/setup-guide).
- A Fabric workspace on a Fabric (F or P) or trial capacity, where you're an admin.
- Permission to create a Microsoft Entra app registration and grant it admin consent, or an admin who can do that for you.

## Run it in Developer mode

1. Create the workload. By default the script creates it in the `build` folder next to the script, which git ignores. Use `-Destination` to choose another folder.

   ```powershell
   ./setup.ps1 -Destination C:\src\contoso-earthquake-insights
   ```

1. In the destination folder, run the toolkit's setup with this workload name, which the manifest uses:

   ```powershell
   ./scripts/Setup/SetupWorkload.ps1 -WorkloadName "Org.ContosoEarthquake"
   ```

   The script can create the Entra app for you. It asks for your development workspace ID.

1. In the Entra app, add the delegated **Power BI Service** permissions in [Permissions](#permissions), and grant admin consent.
1. In the Fabric admin portal, under **Additional workloads**, turn on these tenant settings: *Capacity admins and contributors can add and remove additional workloads*, *Workspace admins can develop partner workloads*, and *Users can see and work with additional workloads not validated by Microsoft*. Then turn on **Fabric Developer mode** in your Fabric developer settings.
1. Start the dev server and the dev gateway, as described in the toolkit's [setup guide](https://learn.microsoft.com/fabric/extensibility-toolkit/setup-guide):

   ```powershell
   ./scripts/Run/StartDevServer.ps1
   ./scripts/Run/StartDevGateway.ps1     # in a second terminal
   ```

1. In your development workspace, select **+ New item**, search for *Earthquake*, and create an **Earthquake Monitor** item. Then select **Deploy**.

Developer-mode workloads don't appear in the Workloads hub list. To open the workload's hub page, go to `https://app.fabric.microsoft.com/workloadhub/detail/Org.ContosoEarthquake.Product?experience=fabric-developer`.

If `npm install` stops responding, check that npm uses a registry you can reach: `npm config get registry`.

## Permissions

The item calls the Fabric REST APIs as the signed-in user, so the Entra app needs these delegated **Power BI Service** permissions:

| Permission | Why |
|------------|-----|
| `Fabric.Extend` | Required for every workload. The toolkit's setup adds it. |
| `Item.ReadWrite.All` | Create, read and delete the custom stream connector, Eventhouse, KQL database, eventstream and dashboard. |
| `Workspace.ReadWrite.All` | Create and delete the workspace folder, and list the workspace's items and folders to find items left behind. |
| `Connection.ReadWrite.All` | Create, list and delete the connection to USGS. |

The user also needs the Contributor role or higher in the workspace, and permission to create connections.

## Limits

- The Fabric REST API can't set the package version settings of a custom stream connector, so the data converter and data preview settings aren't set in the connector item. The eventstream sets the JSON data converter in its source configurations, so events reach the table, but data preview doesn't work in the eventstream. To turn it on, set the [Fabric settings](../../examples/usgs-earthquakes/README.md#fabric-settings) in the custom stream connector item.
- Finding items left behind relies on the workspace item list, which doesn't include deleted items that can still be restored. So the items of a deleted Earthquake Monitor item count as left behind even if you plan to restore it. In that case, don't delete them when another Earthquake Monitor item offers to.
- Deployments are found as left behind only if they have the owner tag in the item descriptions and the connection name. Don't remove the tag when you edit a description.
- Developer mode registers the workload only for the developer who runs it, and the frontend runs on `localhost`. To let others use the workload, you must publish it to your organization, which needs a verified custom domain and a hosted frontend. See [Publishing overview](https://learn.microsoft.com/fabric/extensibility-toolkit/publishing-overview).
- `setup.ps1` uses the toolkit commit it was tested with. Later toolkit versions can change the files it patches.
