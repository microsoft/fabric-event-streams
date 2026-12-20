<#
.SYNOPSIS
  Deploy the connector to Fabric with the public REST API: upload the package, create a connection, create an eventstream.

.DESCRIPTION
  Runs three steps. Each step can be skipped by passing the ID of an existing resource.
    1. Upload   POST /v1/workspaces/{ws}/items  (type CustomStreamConnector, package zip as a definition part)
    2. Connect  POST /v1/connections            (type CustomStreamSource)
    3. Create   POST /v1/workspaces/{ws}/items  (type Eventstream with a CustomStreamConnector source)

  Authentication uses the Azure CLI (az login). The workspace must be on a Fabric (F or P) or trial capacity.

  By default the script deploys what the last local test ran: the package and the settings file recorded in
  target/fabric/ by mvn verify or scripts/local-e2e (including -PluginZip with -FabricSource runs).
  Pass -PackagePath / -FabricSource to choose them explicitly.

  The package settings (Data converter component, Support data preview, default values) cannot be set with the
  REST API: an uploaded version starts with Data converter component None. A source runs with the converter of its
  package version, so when the settings file (see above) has "dataConverter": "JSON" the script adds
  value.converter = JsonConverter to the source's configurations. Default values set in Fabric only prefill the
  form in the UI; the script passes every configuration from the settings file.
  Set the package settings in Fabric as well, for data preview and for sources added in the UI.

.EXAMPLE
  # Upload, then create the connection and eventstream
  ./scripts/deploy-fabric.ps1 -WorkspaceId <ws> -ConnectorName 'My connector' -Server https://api.contoso.com `
      -Credential (Get-Credential) -EventstreamName my_eventstream

.EXAMPLE
  # Connection (API key) + eventstream for an already uploaded item. Configurations come from the tested
  # settings file; -Configurations adds or overrides entries.
  ./scripts/deploy-fabric.ps1 -WorkspaceId <ws> -ItemId <item> -Server https://api.contoso.com `
      -AuthType Key -ApiKey (Read-Host -AsSecureString 'API key') -EventstreamName my_eventstream
#>
param(
    [Parameter(Mandatory)][string]$WorkspaceId,

    # Fabric settings (format of local/fabric-source.json). Default: the file used by the last local test.
    [string]$FabricSource,

    # Step 1: upload. Skipped when -ItemId is given.
    [string]$ItemId,
    [string]$ConnectorName,
    [string]$Description = '',
    [string]$PackagePath,
    # Icon (SVG) shown for the connector in Fabric. Default: scripts/custom_stream_connector.svg, the Fabric default icon.
    [string]$IconPath,
    [string]$PackageVersion = 'v1',

    # Step 2: connection. Skipped when -ConnectionId is given.
    [string]$ConnectionId,
    [string]$ConnectionName,
    [string]$Server,
    [ValidateSet('Basic', 'Key')][string]$AuthType = 'Basic',
    [pscredential]$Credential,
    [securestring]$ApiKey,

    # Step 3: eventstream.
    [switch]$SkipEventstream,
    [string]$EventstreamName,
    [string]$ClassName,
    [hashtable]$Configurations = @{}
)
$ErrorActionPreference = 'Stop'

$Root = Split-Path -Parent $PSScriptRoot
$Api = 'https://api.fabric.microsoft.com/v1'
if (-not $FabricSource) {
    # The settings file of the last local test, recorded with the package path, so both come from the same run.
    $sourcePathFile = Join-Path $Root 'target/fabric/fabric-source-path.txt'
    $FabricSource = if (Test-Path $sourcePathFile) { (Get-Content $sourcePathFile -Raw).Trim() } else { Join-Path $Root 'local/fabric-source.json' }
}
if (-not (Test-Path $FabricSource -PathType Leaf)) { throw "FAILED: settings file not found: $FabricSource" }
Write-Host "Settings: $((Resolve-Path $FabricSource).Path)"
$Source = Get-Content $FabricSource -Raw | ConvertFrom-Json

function Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function Fail($msg) { throw "FAILED: $msg" }
function B64([byte[]]$bytes) { [Convert]::ToBase64String($bytes) }
function B64Text([string]$text) { B64 ([Text.Encoding]::UTF8.GetBytes($text)) }
function PlainText([securestring]$s) { [Net.NetworkCredential]::new('', $s).Password }

$token = az account get-access-token --resource https://api.fabric.microsoft.com --query accessToken -o tsv
if ($LASTEXITCODE -ne 0 -or -not $token) { Fail 'could not get a Fabric token. Run az login.' }
$Headers = @{ Authorization = "Bearer $token" }

# Calls the Fabric API and waits for long-running operations. Returns the created resource.
function Invoke-Fabric([string]$Method, [string]$Path, $Body) {
    $json = $Body | ConvertTo-Json -Depth 20 -Compress
    $r = Invoke-WebRequest -Method $Method -Uri "$Api$Path" -Headers $Headers -ContentType 'application/json' `
        -Body $json -SkipHttpErrorCheck
    if ($r.StatusCode -ge 400) { Fail "$Method $Path returned HTTP $($r.StatusCode): $($r.Content)" }
    if ($r.StatusCode -ne 202) { return $r.Content | ConvertFrom-Json }

    $operation = $r.Headers.Location[0]
    do {
        Start-Sleep -Seconds 5
        $status = Invoke-RestMethod -Uri $operation -Headers $Headers
    } while ($status.status -in 'NotStarted', 'Running')
    if ($status.status -ne 'Succeeded') { Fail "$Method $Path ended with $($status.status): $($status.error | ConvertTo-Json -Compress)" }
    return Invoke-RestMethod -Uri "$operation/result" -Headers $Headers
}

# ---------------------------------------------------------------- 1. Upload the package
if ($ItemId) {
    Step "Using existing custom stream connector item $ItemId"
} else {
    Step 'Upload the package (custom stream connector item)'
    if (-not $ConnectorName) { Fail '-ConnectorName is required when uploading.' }
    if (-not $PackagePath) {
        # The exact package of the last build (never an older zip left in target/).
        $pathFile = Join-Path $Root 'target/fabric/package-path.txt'
        if (-not (Test-Path $pathFile)) { Fail 'no package found. Run mvn verify or pass -PackagePath.' }
        $PackagePath = (Get-Content $pathFile -Raw).Trim()
    }
    $package = Get-Item $PackagePath
    Write-Host "Package: $($package.FullName)"

    $connectorJson = @{ connectorDescription = $Description; defaultVersion = $PackageVersion } | ConvertTo-Json -Compress
    $parts = @(
        @{ path = 'connector.json'; payload = (B64Text $connectorJson); payloadType = 'InlineBase64' },
        @{ path = "CustomConnectorPackages/$PackageVersion/$($package.Name)"
           payload = (B64 ([IO.File]::ReadAllBytes($package.FullName))); payloadType = 'InlineBase64' }
    )
    # Without an icon part the eventstream canvas shows an empty source icon, so default to the icon the Fabric UI uses.
    $defaultIcon = Join-Path $PSScriptRoot 'custom_stream_connector.svg'
    if (-not $IconPath -and (Test-Path $defaultIcon)) { $IconPath = $defaultIcon }
    if ($IconPath) {
        $icon = Get-Item $IconPath
        $parts += @{ path = "resources/$($icon.Name)"; payload = (B64 ([IO.File]::ReadAllBytes($icon.FullName))); payloadType = 'InlineBase64' }
    }
    $item = Invoke-Fabric Post "/workspaces/$WorkspaceId/items" @{
        displayName = $ConnectorName; description = $Description; type = 'CustomStreamConnector'; definition = @{ parts = $parts }
    }
    $ItemId = $item.id
    Write-Host "Item: $ItemId"
    if ($Source.dataConverter -eq 'JSON') {
        Write-Warning ('The package settings cannot be set with the API, so the Data converter component of the uploaded version is None. ' +
            'Eventstreams created by this script get value.converter from the settings file. For data preview and for ' +
            'sources added in the UI, set the Data converter component to JSON in Fabric (custom stream connector item > package settings).')
    }
}

if ($SkipEventstream) {
    Write-Host "`nDone. Re-run with -ItemId $ItemId to create the connection and eventstream." -ForegroundColor Green
    return
}

# ---------------------------------------------------------------- 2. Create the connection
if ($ConnectionId) {
    Step "Using existing connection $ConnectionId"
} else {
    Step 'Create the connection'
    if (-not $Server) { Fail '-Server is required when creating a connection (Fabric requires a server even if unused).' }
    if ($AuthType -eq 'Basic') {
        # Sources without authentication still need Basic credentials; any placeholder values work.
        if (-not $Credential) { Fail '-Credential is required for -AuthType Basic. For sources without auth, pass placeholder credentials.' }
        $credentials = @{ credentialType = 'Basic'; username = $Credential.UserName; password = $Credential.GetNetworkCredential().Password }
    } else {
        if (-not $ApiKey) { Fail '-ApiKey is required for -AuthType Key.' }
        $credentials = @{ credentialType = 'Key'; key = (PlainText $ApiKey) }
    }
    # Connection names are unique across the tenant, so the default includes the workspace to allow the same
    # eventstream name in other workspaces.
    if (-not $ConnectionName) { $ConnectionName = "$EventstreamName-connection-$($WorkspaceId.Substring(0, 8))" }
    $connection = Invoke-Fabric Post '/connections' @{
        connectivityType  = 'ShareableCloud'
        displayName       = $ConnectionName
        privacyLevel      = 'None'
        connectionDetails = @{
            type           = 'CustomStreamSource'
            creationMethod = 'CustomStreamSource.Contents'
            parameters     = @(@{ dataType = 'Text'; name = 'server'; value = $Server })
        }
        credentialDetails = @{
            singleSignOnType     = 'None'
            connectionEncryption = 'NotEncrypted'
            skipTestConnection   = $false
            credentials          = $credentials
        }
    }
    $ConnectionId = $connection.id
    Write-Host "Connection: $ConnectionId"
}

# ---------------------------------------------------------------- 3. Create the eventstream
Step 'Create the eventstream'
if (-not $EventstreamName) { Fail '-EventstreamName is required.' }
if (-not $ClassName) {
    # The UI discovers the class name; the API requires it. The local test checks the settings file's className
    # against the package.
    $ClassName = $Source.className
}
Write-Host "ClassName: $ClassName"

# Same configuration as tested locally (the settings file), including its ${...} variables.
$settings = [ordered]@{}
foreach ($entry in $Source.configurations) { $settings[$entry.key] = $entry.value }
foreach ($key in $Configurations.Keys) { $settings[$key] = [string]$Configurations[$key] }
# Eventstreams created with the API run with ByteArrayConverter regardless of the package's Data converter
# component, so pass the converter that the settings file (and the local test) uses.
if ($Source.dataConverter -eq 'JSON' -and -not $settings.Contains('value.converter')) {
    $settings['value.converter'] = 'org.apache.kafka.connect.json.JsonConverter'
    Write-Host 'value.converter: JsonConverter (dataConverter JSON in the settings file)'
}
$configList = @(@{ key = 'ClassName'; value = $ClassName })
$configList += $settings.Keys | ForEach-Object { @{ key = $_; value = $settings[$_] } }

$sourceName = 'custom-connector'
$eventstream = @{
    sources = @(@{
        name = $sourceName; type = 'CustomStreamConnector'
        properties = @{ dataConnectionId = $ConnectionId; workspaceId = $WorkspaceId; itemId = $ItemId; configurations = $configList }
    })
    destinations = @()
    streams = @(@{ name = "$EventstreamName-stream"; type = 'DefaultStream'; properties = @{}; inputNodes = @(@{ name = $sourceName }) })
    operators = @()
    compatibilityLevel = '1.1'
} | ConvertTo-Json -Depth 20

$created = Invoke-Fabric Post "/workspaces/$WorkspaceId/items" @{
    displayName = $EventstreamName; type = 'Eventstream'
    definition  = @{ parts = @(@{ path = 'eventstream.json'; payload = (B64Text $eventstream); payloadType = 'InlineBase64' }) }
}
Write-Host "Eventstream: $($created.id)"

Step 'Source status'
Start-Sleep -Seconds 30
$topology = Invoke-RestMethod -Uri "$Api/workspaces/$WorkspaceId/eventstreams/$($created.id)/topology" -Headers $Headers
$topology.sources | ForEach-Object { Write-Host "$($_.name): $($_.status)" }

Write-Host "`nDone. Open the eventstream to check the data preview and the source's runtime logs:" -ForegroundColor Green
Write-Host "https://app.fabric.microsoft.com/groups/$WorkspaceId/eventstreams/$($created.id)"
