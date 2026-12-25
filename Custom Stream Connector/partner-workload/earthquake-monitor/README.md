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
├── deploy/
│   └── staticwebapp.config.json  Hosting settings for Azure Static Web Apps, used in Publish it to your organization.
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

## Publish it to your organization

Developer mode works only for you, with the frontend on `localhost`. To let everyone in your tenant add Earthquake Monitor items, publish the workload to your organization. Fabric then lists it in the Workloads hub under **My workloads**, and users create items without Developer mode. This follows the toolkit's [publishing overview](https://learn.microsoft.com/fabric/extensibility-toolkit/publishing-overview) and [general publishing requirements](https://learn.microsoft.com/fabric/extensibility-toolkit/publishing-requirements-general). Publishing to your own organization doesn't need Microsoft registration or validation.

You need:

- A custom domain that you control the DNS for. You can't use an `*.onmicrosoft.com` domain. The DNS can be hosted anywhere; it doesn't have to move to your tenant. These steps use `contoso.com`, with the frontend at `eq.contoso.com`.
- An Azure subscription to host the frontend. These steps use the Free plan of Azure Static Web Apps.
- A Fabric administrator account, and permission to grant admin consent in Microsoft Entra ID.

The steps below use these values. Replace them with your own:

| Value | Example |
|-------|---------|
| Verified domain | `contoso.com` |
| Frontend URL | `https://eq.contoso.com`, a subdomain of the verified domain with at most one extra segment |
| Workload name | `Org.ContosoEarthquake`. Keep it; it's in the item manifests. Every organization can use the same `Org.` name in its own tenant. |
| Tenant ID | Your Microsoft Entra tenant ID |

### 1. Verify your domain in Microsoft Entra ID

1. In the [Microsoft Entra admin center](https://entra.microsoft.com), go to **Domain names** and select **Add custom domain**. Enter `contoso.com`.
1. Add the TXT record that Entra shows (`MS=ms…`) at your DNS provider, and select **Verify**. DNS changes can take a few minutes to propagate.

### 2. Host the frontend

1. Create a Static Web App:

   ```powershell
   az group create -n rg-contoso-earthquake -l eastus2
   az staticwebapp create -n contoso-earthquake-fe -g rg-contoso-earthquake -l eastus2 --sku Free
   az staticwebapp show -n contoso-earthquake-fe -g rg-contoso-earthquake --query defaultHostname -o tsv
   ```

1. At your DNS provider, add a CNAME record `eq` that points to the default host name from the last command. Then add the custom domain to the app:

   ```powershell
   az staticwebapp hostname set -n contoso-earthquake-fe -g rg-contoso-earthquake --hostname eq.contoso.com
   ```

   Wait until the domain status in the Azure portal is **Ready**. Azure creates the HTTPS certificate.

You can use any host that serves HTTPS on your subdomain, sends every page route to `index.html`, and lets Fabric show the page in a frame. The toolkit also has `scripts/Deploy/DeployToAzureWebApp.ps1` for Azure App Service.

### 3. Create the Microsoft Entra app for production

Create a separate app from your Developer mode app. In the Entra admin center, go to **App registrations** > **New registration**, and set:

| Setting | Value |
|---------|-------|
| Supported account types | **Accounts in this organizational directory only** is enough to publish to your organization. To publish to other tenants later, use multitenant. |
| Redirect URIs, platform **Single-page application** | `https://eq.contoso.com/close`<br>`https://app.fabric.microsoft.com/workloadSignIn/<tenant-id>/Org.ContosoEarthquake`<br>`https://app.powerbi.com/workloadSignIn/<tenant-id>/Org.ContosoEarthquake` |
| **Expose an API** > Application ID URI | `https://contoso.com/eq/be/Org.ContosoEarthquake/1`. The format is `https://<verified-domain>/<frontend>/<backend>/<workload-name>/<optional>`. This sample has no backend, so `be` is a placeholder. |
| **Token configuration** | Add the optional claim `idtyp` to the access token, as the toolkit's Developer mode app does. |
| **API permissions** | The delegated Power BI Service permissions in [Permissions](#permissions). Then select **Grant admin consent**, so users aren't asked to consent. |

Copy the app's **Application (client) ID**.

### 4. Build the release

1. In the workload folder that `setup.ps1` created, edit `Workload/.env.prod`. The toolkit's setup creates this file.

   ```text
   WORKLOAD_NAME=Org.ContosoEarthquake
   WORKLOAD_VERSION=1.0.0
   FRONTEND_APPID=<application (client) ID from step 3>
   FRONTEND_URL=https://eq.contoso.com/
   ENABLE_PLAYGROUND=false
   ```

1. Build the manifest package and the frontend:

   ```powershell
   ./scripts/Build/BuildRelease.ps1 -Environment prod
   ```

   The script deletes and re-creates the `release` folder. It creates `release/Org.ContosoEarthquake.1.0.0.nupkg`, with the app ID and frontend URL in its manifest, and the frontend files in `release/app`.

### 5. Deploy the frontend

1. Copy this sample's hosting settings into the frontend files, and remove the IIS settings file, which Static Web Apps doesn't use. `deploy/staticwebapp.config.json` sends page routes to `index.html`, lets only Fabric, Power BI and Teams show the page in a frame (CSP `frame-ancestors`), and turns off caching of `index.html` so users get new versions right away.

   ```powershell
   Copy-Item <path-to-this-sample>/deploy/staticwebapp.config.json release/app/
   Remove-Item release/app/web.config
   ```

1. Deploy with the Static Web Apps CLI and the app's deployment token:

   ```powershell
   $token = az staticwebapp secrets list -n contoso-earthquake-fe -g rg-contoso-earthquake --query properties.apiKey -o tsv
   npx @azure/static-web-apps-cli deploy release/app --deployment-token $token --env production
   ```

1. Check that `https://eq.contoso.com/` returns the page, with a `Content-Security-Policy` header that includes `frame-ancestors`.

### 6. Upload the workload to Fabric

1. Sign in to Fabric as a Fabric administrator, and go to **OneLake catalog** > **Govern** > **Configurations** > **Workloads**. See [Upload a workload](https://learn.microsoft.com/fabric/extensibility-toolkit/tutorial-publish-workload#upload-a-workload).
1. On the **Publish** tab, select **Upload workload**, and select `release/Org.ContosoEarthquake.1.0.0.nupkg`.
1. Select the workload and the uploaded version, and select **Add**. The status becomes **Active in tenant**.
1. Under **Additional workloads** in the tenant settings, keep *Capacity admins and contributors can add and remove additional workloads* turned on. *Workspace admins can develop partner workloads* is needed only for Developer mode.

Your workload is on the **Publish** tab, not **Manage my tenant**, which lists workloads from other publishers in the Workload Hub.

### 7. Try it

1. Turn off **Fabric Developer mode** in your Fabric developer settings, and stop the dev gateway. While the dev gateway is connected, Fabric uses your local workload instead of the published one in the workspace registered in its configuration.
1. In Fabric, open **Workloads**. **Contoso Earthquake Insights** is under **My workloads**, as *Added by my organization*.
1. In a workspace on a Fabric or trial capacity, select **+ New item**, search for *Earthquake*, create an **Earthquake Monitor** item, and select **Deploy**.
1. To check that it works for others, sign in as another user who has the Contributor role in the workspace, and open the item.

### Publish a new version

- **Frontend changes only**, such as the item's code: build the release, and repeat [step 5](#5-deploy-the-frontend). Users get the change the next time they open an item. You don't need to upload a package.
- **Manifest changes**, such as item names, icons or the app ID: increase `WORKLOAD_VERSION` in `.env.prod`, for example to `1.0.1`, build the release, deploy the frontend, and upload the new package. Fabric rejects a version that's already uploaded. Then select the workload, select **Edit**, select the new version, and select **Add**.

### Troubleshooting

| Problem | Cause and fix |
|---------|---------------|
| *Development workload startup failure*, with the workload shown as inactive and local | Fabric Developer mode is still on, but the dev gateway isn't running. Turn off Developer mode. |
| The item opens, but the page stays blank with no error | The frontend was built without the single-pass minifier change that `setup.ps1` makes to `webpack.config.js`. Use a workload folder that `setup.ps1` created, build the release, and deploy the frontend again. |
| The item page doesn't load, or the browser console reports `frame-ancestors` | The host doesn't send the CSP header. Check that `staticwebapp.config.json` is in `release/app` when you deploy. |
| A page route, such as `/EarthquakeMonitorItem-editor/…`, returns 404 | The host doesn't send page routes to `index.html`. Check the `navigationFallback` setting. |
| Sign-in or token errors | Check that the redirect URIs, Application ID URI and API permissions match step 3, that admin consent is granted, and that `FRONTEND_APPID` and `FRONTEND_URL` are correct in `.env.prod`. |
| *This package has already been uploaded* | Increase `WORKLOAD_VERSION`, and build the release again. |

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
- Developer mode registers the workload only for the developer who runs it, and the frontend runs on `localhost`. To let others use the workload, [publish it to your organization](#publish-it-to-your-organization).
- `setup.ps1` uses the toolkit commit it was tested with. Later toolkit versions can change the files it patches.
