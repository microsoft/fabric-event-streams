# USGS earthquake example connector {version}: deploy bundle

This bundle deploys the [USGS earthquake example connector](https://github.com/microsoft/fabric-event-streams/tree/main/Custom%20Stream%20Connector/examples/usgs-earthquakes) to Microsoft Fabric with one command. It's a sample for evaluation. It isn't supported for production use.

| File | Purpose |
|------|---------|
| `usgs-earthquake-source-connector-{version}.zip` | The connector package that the script uploads. You can also upload it yourself in the Fabric UI. Don't extract it. |
| `fabric-settings.md` | The settings to set in Fabric after the script runs. |
| `local/fabric-source.json` | Class name, connector configurations, and data converter that the script uses. |
| `scripts/deploy-fabric.ps1` | Uploads the package, and creates the connection and the eventstream. |
| `scripts/custom_stream_connector.svg` | The connector icon that the script uploads with the package. It's the default icon that Fabric uses. |

## Prerequisites

- PowerShell 7.
- The Azure CLI.
- A Fabric workspace on a Fabric (F or P) or trial capacity.

## Deploy

1. Open PowerShell in this folder.
1. Sign in with `az login`.
1. Run the script:

   ```powershell
   $cred = [pscredential]::new('anonymous', (ConvertTo-SecureString 'none' -AsPlainText -Force))
   ./scripts/deploy-fabric.ps1 -WorkspaceId <workspace-id> -ConnectorName 'USGS Earthquakes' `
       -PackagePath ./usgs-earthquake-source-connector-{version}.zip `
       -Server https://earthquake.usgs.gov -Credential $cred -EventstreamName usgs_earthquakes
   ```

   USGS doesn't need authentication, but Fabric connections need credentials, so the script uses placeholder values.

1. The REST API can't set package version settings. In the custom stream connector item, open the package version settings, set **Data converter component** to **JSON**, and set **Support data preview** to **Yes**. Without them, the eventstream still receives events, but data preview doesn't work. For all the settings, see `fabric-settings.md`.

To change the regions, magnitude, or lookback, edit `configurations` in `local/fabric-source.json` before you run the script. For what each setting does, see the example's [configuration](https://github.com/microsoft/fabric-event-streams/tree/main/Custom%20Stream%20Connector/examples/usgs-earthquakes#configuration).

Don't upload this bundle to Fabric. It isn't a connector package, so the upload fails.
