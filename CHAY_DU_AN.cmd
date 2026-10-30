@echo off
setlocal
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0CHAY_DU_AN.ps1" %*
endlocal
