<#
.SYNOPSIS
    Creates the Contoso Earthquake Insights sample workload from the Fabric Extensibility Toolkit.

.DESCRIPTION
    Clones the Microsoft Fabric Extensibility Toolkit at a tested commit, adds the Earthquake Monitor item from the Workload
    folder next to this script, registers the item's editor route and dependencies, and downloads the USGS earthquake
    connector package from its GitHub release after checking its SHA-256 hash.

    After it finishes, follow the toolkit's setup guide in the destination folder, as described in this sample's README.

.PARAMETER Destination
    The folder to create. It must not exist yet. The default is the build folder next to this script, which git ignores.

.EXAMPLE
    ./setup.ps1
    ./setup.ps1 -Destination C:\src\contoso-earthquake-insights
#>
[CmdletBinding()]
param(
    [string]$Destination = (Join-Path $PSScriptRoot 'build')
)

$ErrorActionPreference = 'Stop'

# The toolkit commit this sample is tested with. Later commits can change the files that this script patches.
$ToolkitRepo = 'https://github.com/microsoft/fabric-extensibility-toolkit.git'
$ToolkitCommit = 'dacab1b391d03010ba61a0446126d05515c487f0'

# The USGS earthquake example connector package, from this repository's releases.
$ConnectorPackage = 'usgs-earthquake-source-connector-1.0.0.zip'
$ConnectorUrl = "https://github.com/microsoft/fabric-event-streams/releases/download/usgs-earthquakes-v1.0.0/$ConnectorPackage"
$ConnectorSha256 = 'f8fb60f976754e5d8c8a21cb79481f155bb8175b78a1271caf31d83c8f6c9ac2'

$Overlay = Join-Path $PSScriptRoot 'Workload'

foreach ($tool in 'git', 'node') {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "$tool is required. Install it and run the script again." }
}
if (Test-Path $Destination) { throw "$Destination already exists. Remove it or pass a different -Destination." }

Write-Host "Cloning the Fabric Extensibility Toolkit at $($ToolkitCommit.Substring(0, 7)) into $Destination"
git clone --quiet $ToolkitRepo $Destination
if ($LASTEXITCODE -ne 0) { throw 'git clone failed.' }
git -C $Destination -c advice.detachedHead=false checkout --quiet $ToolkitCommit
if ($LASTEXITCODE -ne 0) { throw "git checkout $ToolkitCommit failed." }
$Workload = Join-Path $Destination 'Workload'

Write-Host 'Adding the Earthquake Monitor item'
Get-ChildItem $Overlay -Recurse -File | ForEach-Object {
    $target = Join-Path $Workload $_.FullName.Substring($Overlay.Length + 1)
    New-Item -ItemType Directory -Force (Split-Path $target) | Out-Null
    Copy-Item $_.FullName $target -Force
}

# Register the editor route next to the Hello World item's.
$appPath = Join-Path $Workload 'app/App.tsx'
$app = Get-Content $appPath -Raw
$importAnchor = 'import { HelloWorldItemEditor} from "./items/HelloWorldItem";'
$routeAnchor = '            {/* Conditionally loaded playground routes (only in development) */}'
if (-not $app.Contains($importAnchor) -or -not $app.Contains($routeAnchor)) {
    throw "app/App.tsx doesn't have the expected content. Use toolkit commit $ToolkitCommit."
}
$nl = if ($app.Contains("`r`n")) { "`r`n" } else { "`n" }
$route = @(
    '            <Route path="/EarthquakeMonitorItem-editor/:itemObjectId">',
    '                <EarthquakeMonitorItemEditor',
    '                    workloadClient={workloadClient} data-testid="EarthquakeMonitorItem-editor" />',
    '            </Route>',
    '',
    ''
) -join $nl
$app = $app.Replace($importAnchor, $importAnchor + $nl + 'import { EarthquakeMonitorItemEditor } from "./items/EarthquakeMonitorItem";')
$app = $app.Replace($routeAnchor, $route + $routeAnchor)
[IO.File]::WriteAllText($appPath, $app)

# Webpack's default minifier compresses in two passes (compress.passes = 2). For this workload, that produces a production
# bundle where React never renders, so a published item shows a blank page. Minify with a single pass instead.
$webpackPath = Join-Path $Workload 'webpack.config.js'
$webpack = Get-Content $webpackPath -Raw
$requireAnchor = 'const HtmlWebpackPlugin = require("html-webpack-plugin");'
$outputAnchor = [regex]"(?m)^(        publicPath: '/',\r?\n    },)(\r?\n)"
if (-not $webpack.Contains($requireAnchor) -or -not $outputAnchor.IsMatch($webpack)) {
    throw "webpack.config.js doesn't have the expected content. Use toolkit commit $ToolkitCommit."
}
$nl = if ($webpack.Contains("`r`n")) { "`r`n" } else { "`n" }
$optimization = @(
    '    optimization: {',
    '        // A single compress pass. The default two passes produce a bundle that renders a blank item page.',
    '        minimizer: [new TerserPlugin({ terserOptions: { compress: { passes: 1 } } })],',
    '    },'
) -join $nl
$webpack = $webpack.Replace($requireAnchor, $requireAnchor + $nl + 'const TerserPlugin = require("terser-webpack-plugin");')
$webpack = $outputAnchor.Replace($webpack, { param($m) $m.Groups[1].Value + $nl + $optimization + $m.Groups[2].Value }, 1)
[IO.File]::WriteAllText($webpackPath, $webpack)

# The item uses newer Fluent UI icons. The dev server needs express, which the toolkit doesn't declare.
# terser-webpack-plugin is for the webpack.config.js change above; webpack already uses it, but doesn't expose it.
# @types/minimatch 6 is an empty stub that breaks the TypeScript build, so keep the version that has types.
$packagePath = Join-Path $Workload 'package.json'
$patch = @'
const fs = require("fs");
const file = process.argv[1];
const pkg = JSON.parse(fs.readFileSync(file, "utf8"));
pkg.dependencies["@fluentui/react-icons"] = "^2.0.348";
pkg.devDependencies.express = "^4.21.2";
pkg.devDependencies["terser-webpack-plugin"] = "^5.3.10";
pkg.devDependencies = Object.fromEntries(Object.entries(pkg.devDependencies).sort(([a], [b]) => a.localeCompare(b)));
pkg.overrides = { ...pkg.overrides, "@types/minimatch": "5.1.2" };
pkg.pnpm = { ...pkg.pnpm, overrides: { ...pkg.pnpm?.overrides, "@types/minimatch": "5.1.2" } };
fs.writeFileSync(file, JSON.stringify(pkg, null, 2) + "\n");
'@
node -e $patch $packagePath
if ($LASTEXITCODE -ne 0) { throw 'Updating package.json failed.' }

Write-Host "Downloading $ConnectorPackage"
$connectorPath = Join-Path $Workload "app/assets/items/EarthquakeMonitorItem/connector/$ConnectorPackage"
Invoke-WebRequest -Uri $ConnectorUrl -OutFile $connectorPath -UseBasicParsing
$hash = (Get-FileHash $connectorPath -Algorithm SHA256).Hash
if ($hash -ne $ConnectorSha256) {
    Remove-Item $connectorPath
    throw "$ConnectorPackage has SHA-256 $hash, not the expected $ConnectorSha256. The file was deleted."
}

Write-Host ''
Write-Host "Done. The workload is in $Destination. Next steps:"
Write-Host "  1. cd `"$Destination`""
Write-Host '  2. ./scripts/Setup/SetupWorkload.ps1 -WorkloadName "Org.ContosoEarthquake"'
Write-Host '  3. Follow "Run it in Developer mode" in this sample''s README.'
