@echo off
setlocal
cd /d "%~dp0"
set "LLAMA_SERVER=data\local_llm\runtime\llama-server.exe"
set "LLAMA_MODEL=data\local_llm\Qwen3-4B-Q4_K_M.gguf"
set "LLAMA_KEY=data\local_llm\api-key.txt"

if not exist "%LLAMA_SERVER%" (
  echo Khong tim thay llama-server.exe trong data\local_llm\runtime.
  exit /b 1
)
if not exist "%LLAMA_MODEL%" (
  echo Khong tim thay model GGUF trong data\local_llm.
  exit /b 1
)

if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" check_local_llm_resources.py
) else (
  where py >nul 2>nul
  if errorlevel 1 (
    echo Can Python de kiem tra RAM truoc khi chay model.
    exit /b 1
  )
  py -3 check_local_llm_resources.py
)
if /I "%~1"=="--preflight-only" exit /b %ERRORLEVEL%
if errorlevel 2 goto LowMemory
if errorlevel 1 exit /b 1
goto CreateKey

:LowMemory
echo.
set "CONTINUE="
set /p "CONTINUE=RAM thap hon peak tham chieu. Van khoi chay model? [y/N]: "
if /I not "%CONTINUE%"=="Y" (
  echo Da dung theo mac dinh. Khong co model nao duoc khoi chay.
  exit /b 2
)

:CreateKey
if not exist "%LLAMA_KEY%" (
  if exist ".venv\Scripts\python.exe" (
    ".venv\Scripts\python.exe" -c "from pathlib import Path; import secrets; Path(r'data\local_llm\api-key.txt').write_text(secrets.token_urlsafe(32) + '\n', encoding='utf-8')"
  ) else (
    py -3 -c "from pathlib import Path; import secrets; Path(r'data\local_llm\api-key.txt').write_text(secrets.token_urlsafe(32) + '\n', encoding='utf-8')"
  )
  if errorlevel 1 exit /b 1
)

:StartServer
"%LLAMA_SERVER%" -m "%LLAMA_MODEL%" --host 127.0.0.1 --port 8081 -c 8192 -t 4 -np 1 --api-key-file "%LLAMA_KEY%" --cors-origins http://127.0.0.1:8080 --no-webui
endlocal
