@echo off
setlocal
cd /d "%~dp0"
set "D_TEMP=%CD%\.codex_runtime_tmp"
if not exist "%D_TEMP%" mkdir "%D_TEMP%" >nul 2>&1
if not exist "%D_TEMP%" (
  echo Khong tao duoc thu muc tam tren D: "%D_TEMP%"
  exit /b 2
)
set "TEMP=%D_TEMP%"
set "TMP=%D_TEMP%"
set "PYTHONDONTWRITEBYTECODE=1"
if not defined OPENBLAS_NUM_THREADS set "OPENBLAS_NUM_THREADS=1"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" "refresh_wildfire_risk.py" %*
) else (
  py -3 "refresh_wildfire_risk.py" %*
)
exit /b %ERRORLEVEL%
