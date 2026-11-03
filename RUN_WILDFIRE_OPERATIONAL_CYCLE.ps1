[CmdletBinding()]
param(
    [switch]$Execute,
    [switch]$OfflineOnly,
    [switch]$DownloadViirs,
    [switch]$AutoTrain,
    [ValidateRange(1, 168)]
    [int]$ForecastHours = 72,
    [ValidateRange(15, 1440)]
    [int]$IssueLeadMinutes = 90,
    [ValidateRange(0, 48)]
    [int]$ModelRunDelayHours = 8
)

$ErrorActionPreference = 'Stop'
$projectRoot = $PSScriptRoot
$python = Join-Path $projectRoot '.venv\Scripts\python.exe'
$worker = Join-Path $projectRoot 'wildfire_operational_cycle.py'
$temporaryRoot = Join-Path $projectRoot '.codex_runtime_tmp'

if (($DownloadViirs -or $AutoTrain) -and -not $Execute) {
    throw 'DownloadViirs and AutoTrain require Execute.'
}
if ($OfflineOnly -and $DownloadViirs) {
    throw 'OfflineOnly cannot be combined with DownloadViirs.'
}

$rootFull = [IO.Path]::GetFullPath($projectRoot).TrimEnd([IO.Path]::DirectorySeparatorChar)
$temporaryFull = [IO.Path]::GetFullPath($temporaryRoot)
if (-not $temporaryFull.StartsWith(
        $rootFull + [IO.Path]::DirectorySeparatorChar,
        [StringComparison]::OrdinalIgnoreCase
    )) {
    throw 'Temporary directory must remain under the project root on D:.'
}

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw 'Project .venv Python is missing.'
}
if (-not (Test-Path -LiteralPath $worker -PathType Leaf)) {
    throw 'Operational cycle worker is missing.'
}
if (-not (Test-Path -LiteralPath $temporaryFull -PathType Container)) {
    New-Item -ItemType Directory -Path $temporaryFull | Out-Null
}

# Keep Python's temporary files on the project drive without changing the
# user's machine-wide TEMP/TMP settings.
$env:TEMP = $temporaryFull
$env:TMP = $temporaryFull
$env:PYTHONDONTWRITEBYTECODE = '1'
if ([string]::IsNullOrWhiteSpace($env:OPENBLAS_NUM_THREADS)) {
    $env:OPENBLAS_NUM_THREADS = '1'
}
Set-Location -LiteralPath $projectRoot

$workerArguments = @(
    '--forecast-hours', [string]$ForecastHours,
    '--issue-lead-minutes', [string]$IssueLeadMinutes,
    '--model-run-delay-hours', [string]$ModelRunDelayHours
)
if ($DownloadViirs) { $workerArguments += '--download-viirs' }
if ($OfflineOnly) { $workerArguments += '--offline-only' }
if ($AutoTrain) { $workerArguments += '--auto-train' }
if ($Execute) { $workerArguments += '--execute' }

& $python $worker @workerArguments
exit $LASTEXITCODE
