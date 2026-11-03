param(
    [switch]$Install,
    [switch]$Execute,
    [switch]$Unregister,
    [switch]$ReplaceExisting,
    [switch]$DownloadViirs,
    [switch]$AutoTrain,
    [switch]$OfflineOnly,
    [ValidateRange(1, 24)]
    [int]$IntervalHours = 6,
    [ValidateRange(15, 1440)]
    [int]$IssueLeadMinutes = 90,
    [ValidateRange(0, 48)]
    [int]$ModelRunDelayHours = 8
)

$ErrorActionPreference = 'Stop'
$taskName = 'PTDLL Wildfire Operational Capture'
$projectRoot = $PSScriptRoot
$python = Join-Path $projectRoot '.venv\Scripts\python.exe'
$worker = Join-Path $projectRoot 'wildfire_operational_cycle.py'
$launcher = Join-Path $projectRoot 'RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1'
$powershell = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'

if ($Install -and $Unregister) {
    throw 'Choose either -Install or -Unregister.'
}
if ($OfflineOnly -and $DownloadViirs) {
    throw 'OfflineOnly cannot be combined with DownloadViirs.'
}
if ($Install -and -not $Execute) {
    if ($OfflineOnly) {
        throw 'Installing an offline-only task still requires -Execute to register the Windows scheduled task.'
    }
    throw 'Installing a collection task requires -Execute because scheduled runs call Open-Meteo and NASA providers.'
}
if ($Install -and -not $PSBoundParameters.ContainsKey('IntervalHours')) {
    throw 'Choose a collection cadence explicitly, for example -Install -IntervalHours 6.'
}
if ($Install -and -not $PSBoundParameters.ContainsKey('IssueLeadMinutes')) {
    throw 'Choose issue lead explicitly with -IssueLeadMinutes.'
}
if ($Install -and -not $PSBoundParameters.ContainsKey('ModelRunDelayHours')) {
    throw 'Choose model run delay explicitly with -ModelRunDelayHours.'
}

if ($Unregister) {
    $existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
    if ($null -eq $existing) {
        Write-Output "Task not found: $taskName"
        exit 0
    }
    Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
    Write-Output "Removed scheduled task: $taskName"
    exit 0
}

Write-Output "Task name: $taskName"
Write-Output "Project: $projectRoot"
Write-Output "Python: $python"
Write-Output "Worker: $worker"
Write-Output "Launcher: $launcher"
Write-Output "PowerShell: $powershell"
Write-Output "Temporary directory: $(Join-Path $projectRoot '.codex_runtime_tmp')"
Write-Output "Interval: every $IntervalHours hours"
Write-Output "Issue lead: at least $IssueLeadMinutes minutes, rounded up to the next UTC hour"
Write-Output "ECMWF run age: at least $ModelRunDelayHours hours, rounded down to its 6-hour cycle"
if ($OfflineOnly) {
    Write-Output 'Action: process only local outcomes, evidence, and VIIRS inventory; skip weather, FIRMS, and CMR provider stages.'
    Write-Output 'Offline-only execution can write a local cycle audit but performs no provider request.'
}
else {
    Write-Output 'Action: collect due FIRMS outcome snapshots and one new weather vintage.'
    Write-Output 'Due completed vintages also get a paginated NASA CMR VIIRS metadata inventory.'
}
if ($DownloadViirs -and -not $OfflineOnly) {
    Write-Output 'Raw VIIRS VJ114/VJ214 and geolocation candidates will be downloaded from LAADS; NASA_EARTHDATA_DOWNLOAD_TOKEN must be available to the task.'
}
elseif ($OfflineOnly) {
    Write-Output 'Raw VIIRS downloads and CMR inventory requests are suppressed in offline-only mode.'
}
else {
    Write-Output 'Raw VIIRS downloads are off; use -DownloadViirs only after configuring NASA_EARTHDATA_DOWNLOAD_TOKEN for the task.'
}
if ($AutoTrain) {
    Write-Output 'Auto-training is enabled; the worker trains only after a complete settled-label bundle passes all local policy, maturity, observability, split, and holdout checks.'
}
else {
    Write-Output 'Auto-training is disabled. Pass -AutoTrain to opt in; training still remains blocked until every local gate passes.'
}
if ($OfflineOnly) {
    Write-Output 'An installed task created with -Install -Execute -OfflineOnly suppresses all Open-Meteo, FIRMS, and CMR provider stages.'
}
else {
    Write-Output 'An installed task created with -Install -Execute sends 46 Gold grid coordinates to Open-Meteo, uses the NASA FIRMS key from .env, and queries CMR metadata during scheduled runs.'
    Write-Output 'The provider fetch has not yet completed successfully in this workspace.'
}

if (-not $Install) {
    if ($Execute) {
        if ($OfflineOnly) {
            Write-Output 'Plan only. No provider request or task registration is performed. Use -Install -Execute -OfflineOnly to register an offline-only task.'
        }
        else {
            Write-Output 'Plan only. No provider request or task registration is performed. Use -Install -Execute only after authorizing provider access.'
        }
    }
    else {
        Write-Output 'Plan only. No provider request or task registration is performed.'
    }
    exit 0
}

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw 'Project .venv Python is missing; create/restore the project environment before installation.'
}
if (-not (Test-Path -LiteralPath $worker -PathType Leaf)) {
    throw 'Operational cycle worker is missing.'
}
if (-not (Test-Path -LiteralPath $launcher -PathType Leaf)) {
    throw 'Operational cycle launcher is missing.'
}
if (-not (Test-Path -LiteralPath $powershell -PathType Leaf)) {
    throw 'Windows PowerShell executable is missing.'
}

$existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($null -ne $existing -and -not $ReplaceExisting) {
    throw "Task already exists. Use -ReplaceExisting to replace it: $taskName"
}

$arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File "{0}" -ForecastHours 72 -IssueLeadMinutes {1} -ModelRunDelayHours {2}' -f $launcher, $IssueLeadMinutes, $ModelRunDelayHours
if ($Execute) { $arguments += ' -Execute' }
if ($OfflineOnly) { $arguments += ' -OfflineOnly' }
if ($DownloadViirs) { $arguments += ' -DownloadViirs' }
if ($AutoTrain) { $arguments += ' -AutoTrain' }
$action = New-ScheduledTaskAction -Execute $powershell -Argument $arguments -WorkingDirectory $projectRoot
$firstRun = (Get-Date).AddMinutes(10)
$trigger = New-ScheduledTaskTrigger -Once -At $firstRun -RepetitionInterval ([TimeSpan]::FromHours($IntervalHours)) -RepetitionDuration ([TimeSpan]::FromDays(3650))
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::FromHours(2))
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited

$registerArgs = @{
    TaskName = $taskName
    Action = $action
    Trigger = $trigger
    Settings = $settings
    Principal = $principal
    Description = if ($OfflineOnly) {
        'Processes local wildfire outcomes, evidence, and VIIRS artifacts only; provider stages are suppressed. Optional gated auto-training. Does not publish forecasts.'
    }
    else {
        'Captures prospective weather vintages, FIRMS outcomes, and VIIRS inventories; optional raw download and gated auto-training. Does not publish forecasts.'
    }
}
if ($ReplaceExisting) { $registerArgs['Force'] = $true }
Register-ScheduledTask @registerArgs | Out-Null

Write-Output "Registered task under $identity. First run: $firstRun"
Write-Output 'The computer must be awake and this user must be signed in. Audit JSON files are written under data\wildfire_refresh\operational_cycles on D:.'
