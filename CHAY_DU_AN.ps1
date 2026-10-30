<#
.SYNOPSIS
    Khoi dong toan bo du an PTDLL chi voi mot lenh.

.DESCRIPTION
    Script tu dong:
      1. Kiem tra .env, tu mo Docker Desktop neu engine chua chay.
      2. docker compose up -d --build va cho PostgreSQL healthy.
      3. Cho Grafana, MLflow, S3 san sang.
      4. Nap run Gold moi nhat vao PostgreSQL (idempotent, khong nhan ban).
      5. Xuat ban dashboard neu chua co (hoac khi dung -ForcePublish).
      6. Chay check_environment.py, in dia chi dashboard va mo trinh duyet.

    Chay lan dau co the mat vai phut de tai image va build MLflow.
    Chay lai sau do chi mat vai giay vi du lieu da duoc nap truoc.

.PARAMETER SkipBuild
    Khong build lai image; chi docker compose up -d.

.PARAMETER SkipLoad
    Khong nap Gold vao PostgreSQL.

.PARAMETER SkipPublish
    Khong xuat ban dashboard Grafana.

.PARAMETER ForcePublish
    Xuat ban lai dashboard du da ton tai.

.PARAMETER NoBrowser
    Khong tu mo trinh duyet.

.PARAMETER Stop
    Chi dung cac container cua du an (giu nguyen volume va du lieu).

.PARAMETER WaitSeconds
    Thoi gian toi da cho moi buoc cho (mac dinh 300 giay).

.EXAMPLE
    .\CHAY_DU_AN.cmd

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\CHAY_DU_AN.ps1 -NoBrowser

.EXAMPLE
    .\CHAY_DU_AN.cmd -Stop
#>
[CmdletBinding()]
param(
    [switch]$SkipBuild,
    [switch]$SkipLoad,
    [switch]$SkipPublish,
    [switch]$ForcePublish,
    [switch]$NoBrowser,
    [switch]$Stop,
    [ValidateRange(30, 3600)]
    [int]$WaitSeconds = 300
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$Root = $PSScriptRoot
if (-not $Root) {
    $Root = Split-Path -Parent $MyInvocation.MyCommand.Path
}
Set-Location -LiteralPath $Root

function Write-Step {
    param([string]$Message)
    Write-Host ''
    Write-Host "==> $Message" -ForegroundColor Cyan
}

function Write-Ok {
    param([string]$Message)
    Write-Host "    OK: $Message" -ForegroundColor Green
}

function Write-Warn {
    param([string]$Message)
    Write-Host "    WARN: $Message" -ForegroundColor Yellow
}

function Write-Fail {
    param([string]$Message)
    Write-Host "    FAIL: $Message" -ForegroundColor Red
}

function Read-DotEnv {
    param([string]$Path)
    $values = @{}
    if (-not (Test-Path -LiteralPath $Path)) {
        return $values
    }
    foreach ($line in Get-Content -LiteralPath $Path) {
        $trimmed = $line.Trim()
        if (-not $trimmed -or $trimmed.StartsWith('#')) {
            continue
        }
        $index = $trimmed.IndexOf('=')
        if ($index -lt 1) {
            continue
        }
        $key = $trimmed.Substring(0, $index).Trim()
        $value = $trimmed.Substring($index + 1).Trim()
        if ($value.Length -ge 2) {
            if (($value.StartsWith('"') -and $value.EndsWith('"')) -or
                ($value.StartsWith("'") -and $value.EndsWith("'"))) {
                $value = $value.Substring(1, $value.Length - 2)
            }
        }
        $values[$key] = $value
    }
    return $values
}

function Resolve-Docker {
    $command = Get-Command -Name docker -ErrorAction SilentlyContinue
    if ($command) {
        if ($command.Source) {
            return $command.Source
        }
        return 'docker'
    }
    $candidates = @(
        (Join-Path $env:ProgramFiles 'Docker\Docker\resources\bin\docker.exe'),
        'C:\Program Files\Docker\Docker\resources\bin\docker.exe'
    )
    foreach ($candidate in $candidates) {
        if ($candidate -and (Test-Path -LiteralPath $candidate)) {
            return $candidate
        }
    }
    throw 'Khong tim thay lenh docker. Hay cai Docker Desktop hoac them docker vao PATH.'
}

function Test-DockerEngine {
    param([string]$Docker)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'SilentlyContinue'
    try {
        & $Docker info *> $null
        return ($LASTEXITCODE -eq 0)
    }
    catch {
        return $false
    }
    finally {
        $ErrorActionPreference = $previous
    }
}

function Wait-DockerEngine {
    param([string]$Docker, [int]$WaitSeconds)
    if (Test-DockerEngine -Docker $Docker) {
        Write-Ok 'Docker engine dang chay'
        return
    }

    $desktop = Join-Path $env:ProgramFiles 'Docker\Docker\Docker Desktop.exe'
    if (Test-Path -LiteralPath $desktop) {
        Write-Host '    Docker engine chua chay, dang mo Docker Desktop...'
        Start-Process -FilePath $desktop | Out-Null
    }
    else {
        throw 'Docker engine chua chay va khong tim thay Docker Desktop. Hay mo Docker Desktop roi chay lai.'
    }

    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    Write-Host '    Cho Docker engine khoi dong ' -NoNewline
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 5
        if (Test-DockerEngine -Docker $Docker) {
            Write-Host ''
            Write-Ok 'Docker engine da san sang'
            return
        }
        Write-Host '.' -NoNewline
    }
    Write-Host ''
    throw "Docker engine khong san sang sau $WaitSeconds giay. Hay mo Docker Desktop bang tay roi chay lai."
}

function Invoke-Compose {
    param([string]$Docker, [string[]]$ComposeArgs)
    & $Docker compose --project-directory $Root @ComposeArgs
    if ($LASTEXITCODE -ne 0) {
        throw ('docker compose ' + ($ComposeArgs -join ' ') + ' that bai (ma ' + $LASTEXITCODE + ')')
    }
}

function Wait-DbHealthy {
    param([string]$Docker, [int]$WaitSeconds)
    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    while ((Get-Date) -lt $deadline) {
        $previous = $ErrorActionPreference
        $ErrorActionPreference = 'SilentlyContinue'
        try {
            $containerId = (& $Docker compose --project-directory $Root ps -q db | Select-Object -First 1)
            if ($containerId) {
                $health = (& $Docker inspect --format '{{.State.Health.Status}}' $containerId)
                if ($health -eq 'healthy') {
                    return
                }
            }
        }
        finally {
            $ErrorActionPreference = $previous
        }
        Start-Sleep -Seconds 3
    }
    throw "PostgreSQL chua healthy sau $WaitSeconds giay."
}

function Wait-Http {
    param([string]$Url, [string]$Name, [int]$WaitSeconds)
    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 5
            if ($response.StatusCode -lt 500) {
                return
            }
        }
        catch {
            $status = $null
            if ($_.Exception.Response) {
                try {
                    $status = [int]$_.Exception.Response.StatusCode
                }
                catch {
                    $status = $null
                }
            }
            if ($status -and $status -lt 500) {
                return
            }
        }
        Start-Sleep -Seconds 3
    }
    throw "$Name khong san sang tai $Url sau $WaitSeconds giay."
}

function Resolve-Python {
    $venv = Join-Path $Root '.venv\Scripts\python.exe'
    if (Test-Path -LiteralPath $venv) {
        return $venv
    }
    $command = Get-Command -Name python -ErrorAction SilentlyContinue
    if ($command -and $command.Source) {
        return $command.Source
    }
    throw 'Khong tim thay Python. Hay tao .venv theo PYTHON_SETUP.md.'
}

function Get-LatestGoldRun {
    $goldRoot = Join-Path $Root 'data\gold'
    if (-not (Test-Path -LiteralPath $goldRoot)) {
        return $null
    }
    $runs = @(
        Get-ChildItem -LiteralPath $goldRoot -Directory | ForEach-Object {
            $report = Join-Path $_.FullName 'report.json'
            if (Test-Path -LiteralPath $report) {
                [pscustomobject]@{
                    RunId    = $_.Name
                    Report   = $report
                    Modified = (Get-Item -LiteralPath $report).LastWriteTimeUtc
                }
            }
        }
    )
    if ($runs.Count -eq 0) {
        return $null
    }
    return ($runs | Sort-Object -Property Modified -Descending | Select-Object -First 1)
}

function New-BasicAuthHeader {
    param([string]$User, [string]$Password)
    $pair = $User + ':' + $Password
    $token = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($pair))
    return @{ Authorization = 'Basic ' + $token }
}

function Test-DashboardExists {
    param([string]$BaseUrl, [hashtable]$Headers, [string]$Uid)
    try {
        $response = Invoke-WebRequest -Uri ($BaseUrl + '/api/dashboards/uid/' + $Uid) `
            -Headers $Headers -UseBasicParsing -TimeoutSec 15
        return ($response.StatusCode -eq 200)
    }
    catch {
        return $false
    }
}

function Invoke-Python {
    param([string]$Python, [string[]]$PythonArgs, [string]$Name)
    & $Python @PythonArgs
    if ($LASTEXITCODE -ne 0) {
        throw ($Name + ' that bai (ma ' + $LASTEXITCODE + ')')
    }
}

$exitCode = 0

try {
    $envPath = Join-Path $Root '.env'
    $docker = Resolve-Docker

    if ($Stop) {
        Write-Step 'Dung cac container cua du an'
        if (-not (Test-DockerEngine -Docker $docker)) {
            Write-Warn 'Docker engine khong chay, khong co container nao can dung.'
            exit 0
        }
        Invoke-Compose -Docker $docker -ComposeArgs @('stop')
        & $docker compose --project-directory $Root ps
        Write-Ok 'Da dung container. Du lieu trong volume duoc giu nguyen.'
        exit 0
    }

    Write-Step 'Kiem tra cau hinh .env'
    if (-not (Test-Path -LiteralPath $envPath)) {
        $example = Join-Path $Root '.env.example'
        if (Test-Path -LiteralPath $example) {
            Copy-Item -LiteralPath $example -Destination $envPath
            throw 'Da tao .env tu .env.example. Hay dien mat khau va API key roi chay lai.'
        }
        throw 'Khong tim thay .env va .env.example.'
    }

    $settings = Read-DotEnv -Path $envPath
    $requiredKeys = @(
        'POSTGRES_USER', 'POSTGRES_PASSWORD', 'POSTGRES_DB',
        'MINIO_ROOT_USER', 'MINIO_ROOT_PASSWORD',
        'GRAFANA_ADMIN_USER', 'GRAFANA_ADMIN_PASSWORD'
    )
    foreach ($key in $requiredKeys) {
        if (-not $settings.ContainsKey($key) -or [string]::IsNullOrWhiteSpace($settings[$key])) {
            throw ("Thieu bien $key trong .env.")
        }
    }
    foreach ($key in @('POSTGRES_PASSWORD', 'MINIO_ROOT_PASSWORD', 'GRAFANA_ADMIN_PASSWORD')) {
        if ($settings[$key] -eq 'change-me') {
            Write-Warn "$key van la gia tri mac dinh 'change-me'; chi phu hop cho may ca nhan."
        }
    }
    Write-Ok 'Cau hinh .env hop le'

    Write-Step 'Khoi dong Docker'
    Wait-DockerEngine -Docker $docker -WaitSeconds $WaitSeconds

    Write-Step 'Khoi dong cac dich vu (PostgreSQL, S3, MLflow, Grafana)'
    if ($SkipBuild) {
        Invoke-Compose -Docker $docker -ComposeArgs @('up', '-d')
    }
    else {
        Invoke-Compose -Docker $docker -ComposeArgs @('up', '-d', '--build')
    }
    Write-Ok 'Da gui lenh khoi dong container'

    Write-Step 'Cho cac dich vu san sang'
    Wait-DbHealthy -Docker $docker -WaitSeconds $WaitSeconds
    Write-Ok 'PostgreSQL healthy'

    $grafanaPort = $settings['GRAFANA_PORT']
    if ([string]::IsNullOrWhiteSpace($grafanaPort)) { $grafanaPort = '3000' }
    $mlflowPort = $settings['MLFLOW_PORT']
    if ([string]::IsNullOrWhiteSpace($mlflowPort)) { $mlflowPort = '5000' }
    $s3Port = $settings['MINIO_API_PORT']
    if ([string]::IsNullOrWhiteSpace($s3Port)) { $s3Port = '9000' }
    $grafanaUrl = 'http://127.0.0.1:' + $grafanaPort
    $mlflowUrl = 'http://127.0.0.1:' + $mlflowPort
    $s3Url = 'http://127.0.0.1:' + $s3Port

    Wait-Http -Url ($grafanaUrl + '/api/health') -Name 'Grafana' -WaitSeconds $WaitSeconds
    Write-Ok 'Grafana san sang'
    Wait-Http -Url ($mlflowUrl + '/health') -Name 'MLflow' -WaitSeconds $WaitSeconds
    Write-Ok 'MLflow san sang'
    Wait-Http -Url $s3Url -Name 'S3' -WaitSeconds 60
    Write-Ok 'S3 san sang'

    $python = Resolve-Python
    $goldRun = Get-LatestGoldRun

    if (-not $SkipLoad) {
        Write-Step 'Nap Gold moi nhat vao PostgreSQL'
        if ($goldRun) {
            Invoke-Python -Python $python -PythonArgs @(
                (Join-Path $Root 'load_gold_postgres.py'), '--gold-run', $goldRun.RunId
            ) -Name 'Nap Gold'
            Write-Ok ("Da nap Gold run " + $goldRun.RunId)
        }
        else {
            Write-Warn 'Khong tim thay data\gold\*\report.json; bo qua buoc nap Gold.'
        }
    }

    if (-not $SkipPublish) {
        Write-Step 'Xuat ban dashboard Grafana'
        $headers = New-BasicAuthHeader -User $settings['GRAFANA_ADMIN_USER'] `
            -Password $settings['GRAFANA_ADMIN_PASSWORD']
        $historyExists = Test-DashboardExists -BaseUrl $grafanaUrl -Headers $headers -Uid 'ptdll-history-v1'
        $evaluationExists = Test-DashboardExists -BaseUrl $grafanaUrl -Headers $headers -Uid 'ptdll-evaluation-v1'
        $evaluationReport = Join-Path $Root 'data\evaluation'

        if ($ForcePublish -or -not $historyExists) {
            if ($SkipLoad) {
                Write-Warn 'Da dung -SkipLoad nen bo qua xuat ban dashboard du lieu.'
            }
            elseif ($goldRun) {
                Invoke-Python -Python $python -PythonArgs @((Join-Path $Root 'grafana_dashboard.py')) `
                    -Name 'Xuat ban dashboard du lieu'
                Write-Ok 'Dashboard du lieu da xuat ban'
            }
            else {
                Write-Warn 'Khong co Gold de xuat ban dashboard du lieu.'
            }
        }
        else {
            Write-Ok 'Dashboard du lieu da ton tai (dung -ForcePublish de cap nhat)'
        }

        if ((Test-Path -LiteralPath $evaluationReport) -and
            (Get-ChildItem -LiteralPath $evaluationReport -Directory | Where-Object {
                Test-Path -LiteralPath (Join-Path $_.FullName 'report.json')
            })) {
            if ($ForcePublish -or -not $evaluationExists) {
                Invoke-Python -Python $python -PythonArgs @((Join-Path $Root 'publish_evaluation.py')) `
                    -Name 'Xuat ban dashboard danh gia'
                Write-Ok 'Dashboard danh gia da xuat ban'
            }
            else {
                Write-Ok 'Dashboard danh gia da ton tai (dung -ForcePublish de cap nhat)'
            }
        }
        else {
            Write-Warn 'Khong tim thay data\evaluation\*\report.json; bo qua dashboard danh gia.'
        }
    }

    Write-Step 'Kiem tra moi truong'
    & $python (Join-Path $Root 'check_environment.py')
    if ($LASTEXITCODE -ne 0) {
        Write-Warn 'check_environment.py bao loi; xem cac dong FAIL o tren.'
        $exitCode = 1
    }
    else {
        Write-Ok 'Tat ca kiem tra moi truong dat'
    }

    Write-Step 'Trang thai container'
    & $docker compose --project-directory $Root ps

    $historyUrl = $grafanaUrl + '/d/ptdll-history-v1'
    $evaluationUrl = $grafanaUrl + '/d/ptdll-evaluation-v1'
    $wildfireUrl = $grafanaUrl + '/d/ptdll-wildfire-v1'
    $wildfireHeaders = New-BasicAuthHeader -User $settings['GRAFANA_ADMIN_USER'] `
        -Password $settings['GRAFANA_ADMIN_PASSWORD']
    $wildfireExists = Test-DashboardExists -BaseUrl $grafanaUrl -Headers $wildfireHeaders -Uid 'ptdll-wildfire-v1'

    Write-Host ''
    Write-Host 'Du an da san sang:' -ForegroundColor Green
    if ($wildfireExists) {
        Write-Host ("  Du bao diem nong  : " + $wildfireUrl)
    }
    Write-Host ("  Dashboard du lieu : " + $historyUrl)
    Write-Host ("  Dashboard danh gia: " + $evaluationUrl)
    Write-Host ("  MLflow            : " + $mlflowUrl)
    Write-Host ("  S3                : " + $s3Url)
    Write-Host ''
    Write-Host 'Dung he thong: .\CHAY_DU_AN.cmd -Stop'

    if (-not $NoBrowser) {
        $dashboardUrl = if ($wildfireExists) { $wildfireUrl } else { $historyUrl }
        Start-Process -FilePath $dashboardUrl | Out-Null
    }
}
catch {
    Write-Fail $_.Exception.Message
    Write-Host ''
    Write-Host 'Goi y:' -ForegroundColor Yellow
    Write-Host '  - Neu Docker chua chay: mo Docker Desktop roi chay lai.'
    Write-Host '  - Xem trang thai: docker compose ps -a'
    Write-Host '  - Xem log: docker compose logs --tail 50 db'
    Write-Host '  - Bo qua nap du lieu: .\CHAY_DU_AN.cmd -SkipLoad'
    exit 1
}

exit $exitCode
