# Chỉ chạy khi muốn nạp Gold 90 ngày, cập nhật dashboard và tạo bản sao lưu mới.
# Đã thực thi thành công ngày 16/10/2026; chạy lại sẽ tạo thêm snapshot backup.
$ErrorActionPreference = 'Stop'
$ProjectRoot = 'D:\PTDLL'
$ProjectPython = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
$GoldRun = 'cce44436-084d-4777-bb3c-ef8961b210b6'
$GoldPath = Join-Path $ProjectRoot "data\gold\$GoldRun\station_hour_features.parquet"
$ExpectedGoldHash = '5fda92c2e85d126bf4460b5fc58747ae472b484986ecb9ba06c2f9e6aa9ec208'
$DashboardSource = Join-Path $PSScriptRoot 'grafana_dashboard.py'
$DashboardTarget = Join-Path $ProjectRoot 'grafana_dashboard.py'
$ExpectedNewDashboardHash = '88E66ECF6DA165C685AA12CCD631774F84616ECABB87AA34EB82C08F9AFD003D'
$AllowedOldDashboardHash = '08F08DF014FE7A9EA534C26C7237E5D6A1C676143D462D7B906EA7EFC8F2DE94'

if (-not (Test-Path -LiteralPath $ProjectPython -PathType Leaf)) {
    throw 'Khong tim thay Python cua du an tai D:\PTDLL\.venv.'
}
if ((Get-FileHash -LiteralPath $GoldPath -Algorithm SHA256).Hash -ne $ExpectedGoldHash) {
    throw 'Checksum Gold da thay doi. Dung lai de kiem tra.'
}
if ((Get-FileHash -LiteralPath $DashboardSource -Algorithm SHA256).Hash -ne $ExpectedNewDashboardHash) {
    throw 'Ban script Grafana ban giao da thay doi. Dung lai de kiem tra.'
}
$CurrentDashboardHash = (Get-FileHash -LiteralPath $DashboardTarget -Algorithm SHA256).Hash
if ($CurrentDashboardHash -notin @($AllowedOldDashboardHash, $ExpectedNewDashboardHash)) {
    throw 'Script Grafana tren D co thay doi khac. Khong ghi de chinh sua cua nguoi dung.'
}

function Invoke-ProjectStep {
    param([string[]]$Arguments)
    Write-Host ('Dang chay: ' + ($Arguments -join ' '))
    & $ProjectPython @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw ('Buoc bi loi, da dung cac buoc tiep theo: ' + $Arguments[0])
    }
}

Push-Location -LiteralPath $ProjectRoot
try {
    Invoke-ProjectStep -Arguments @('check_environment.py')
    if ($CurrentDashboardHash -ne $ExpectedNewDashboardHash) {
        Copy-Item -LiteralPath $DashboardSource -Destination $DashboardTarget
    }
    Invoke-ProjectStep -Arguments @('load_gold_postgres.py', '--gold-run', $GoldRun)
    Invoke-ProjectStep -Arguments @('load_gold_postgres.py', '--gold-run', $GoldRun)
    Invoke-ProjectStep -Arguments @('grafana_dashboard.py')
    Invoke-ProjectStep -Arguments @('verify_bronze.py')
    Write-Host 'Sao luu moi se tam dung Grafana ngan de sao chep SQLite nhat quan.'
    Invoke-ProjectStep -Arguments @('system_backup.py', 'snapshot-and-verify')
    Write-Host 'DA HOAN TAT: nap Gold 90 ngay, kiem tra khong nhan ban, cap nhat dashboard va thu phuc hoi ban sao moi.'
    Write-Host 'Dashboard: http://127.0.0.1:3000/d/ptdll-history-v1'
}
finally {
    Pop-Location
}
