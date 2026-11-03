[CmdletBinding()]
param(
    [ValidateRange(1024, 65535)]
    [int]$Port = 8080,

    [switch]$UseLocalModel
)

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$python = Join-Path $projectRoot ".venv\Scripts\python.exe"
$entrypoint = Join-Path $projectRoot "wildfire_assistant.py"

if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw "Không tìm thấy Python trong .venv: $python"
}
if (-not (Test-Path -LiteralPath $entrypoint -PathType Leaf)) {
    throw "Không tìm thấy trợ lý web: $entrypoint"
}

$previousHost = [Environment]::GetEnvironmentVariable("WILDFIRE_ASSISTANT_HOST", "Process")
$previousPort = [Environment]::GetEnvironmentVariable("WILDFIRE_ASSISTANT_PORT", "Process")
$previousLlm = [Environment]::GetEnvironmentVariable("OFFLINE_LLM_ENABLED", "Process")
$modelMode = if ($UseLocalModel) { "bật (127.0.0.1:8081)" } else { "tắt; dùng fallback xác định" }
$locationPushed = $false
$exitCode = 1
try {
    $env:WILDFIRE_ASSISTANT_HOST = "127.0.0.1"
    $env:WILDFIRE_ASSISTANT_PORT = [string]$Port
    $env:OFFLINE_LLM_ENABLED = if ($UseLocalModel) { "1" } else { "0" }

    Write-Host "Checkout: $projectRoot"
    Write-Host "Trợ lý ngoại tuyến: http://127.0.0.1:$Port/"
    Write-Host "Q&A sinh bằng model cục bộ: $modelMode"
    Write-Host "Dừng bằng Ctrl+C. Script không đăng ký lịch hoặc gọi provider ngoài."

    Push-Location -LiteralPath $projectRoot
    $locationPushed = $true
    & $python $entrypoint
    $exitCode = $LASTEXITCODE
}
finally {
    try {
        if ($locationPushed) {
            Pop-Location
        }
    }
    finally {
        [Environment]::SetEnvironmentVariable("WILDFIRE_ASSISTANT_HOST", $previousHost, "Process")
        [Environment]::SetEnvironmentVariable("WILDFIRE_ASSISTANT_PORT", $previousPort, "Process")
        [Environment]::SetEnvironmentVariable("OFFLINE_LLM_ENABLED", $previousLlm, "Process")
    }
}

if ($exitCode -ne 0) {
    throw "Trợ lý kết thúc với mã $exitCode. Nếu cổng đang được dùng, dừng server cũ bằng Ctrl+C rồi chạy lại."
}
