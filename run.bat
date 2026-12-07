@echo off
setlocal
cd /d "%~dp0"

REM ============================================================
REM  5번 수신 프로그램 기동 (2차 시험, PC5 receiver)
REM  Single port (default 8090) serving every route:
REM    POST /api/v1/telemetry/<id>  test-1 REST (sender PC1 posts here)
REM    POST /api/v1/report/<id>     test-2 REST (edge PC3 posts here)
REM    POST /run/start|end, GET /status|/latest|/events (control+query)
REM  Kafka/MQTT lanes start per-test on /run/start (fresh end-offset
REM  assign). At boot only REST waits + /checks probing runs.
REM  All settings come from .env (exported below into the environment).
REM  For split firewall ports (8080/8081/8090) run instead:
REM    .venv\Scripts\python.exe main.py
REM  (same process, ports from configs/receiver2.json).
REM ============================================================

REM --- 0. venv check ---
if not exist ".venv\Scripts\uvicorn.exe" (
  echo [run] .venv\Scripts\uvicorn.exe not found.
  echo [run] Create it first:
  echo [run]   py -3.12 -m venv .venv
  echo [run]   .venv\Scripts\python.exe -m pip install -r requirements.txt
  exit /b 1
)

REM --- 1. create .env on first run ---
if not exist ".env" (
  echo [run] .env not found, copying from .env.example
  copy /y .env.example .env >nul
)

REM --- 2. export .env into the process environment (skip # and blanks) ---
for /f "usebackq eol=# tokens=1,* delims==" %%A in (".env") do (
  if not "%%A"=="" set "%%A=%%B"
)

REM --- 3. port (default 8090, .env PORT wins) ---
if not defined PORT set "PORT=8090"

REM --- 4. preflight summary ---
echo [run] PORT=%PORT%  DATABASE=%DATABASE%  RULES_DIR=%RULES_DIR%
echo [run] SENDER=%SENDER%  EDGE=%EDGE%
echo [run] QUESTDB_URL=%QUESTDB_URL%
echo [run] PRODUCT_INGEST_URL=%PRODUCT_INGEST_URL%  OMNIVERSE_PUSH_ENABLED=%OMNIVERSE_PUSH_ENABLED%
if not exist "data\rules2\rules2.yaml" (
  if not exist "%RULES_DIR%\rules2.yaml" (
    echo [run] ERROR: rules home missing. Check RULES_DIR=%RULES_DIR%
    exit /b 1
  )
)

REM --- 5. serve ---
echo [run] uvicorn main:app --host 0.0.0.0 --port %PORT%
.venv\Scripts\uvicorn.exe main:app --host 0.0.0.0 --port %PORT%
