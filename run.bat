@echo off
setlocal
cd /d "%~dp0"

REM ============================================================
REM  Receiver (5-hop relay) launcher.
REM  main.py serve_all: one app on three ports.
REM    8080  test1 REST /api/v1/telemetry/<id>   (PC1 sender)
REM    8081  test2 REST /api/v1/report/<id>      (PC3 edge, keep-alive 65s)
REM    8090  control /run/start|end, /status, /checks (127.0.0.1)
REM  Kafka/MQTT lanes open per-test on /run/start.
REM  Logs print to this terminal and append to results\receiver.log
REM  (RECEIVER_LOG_FILE, wired in main.py).
REM ============================================================

REM --- 0. venv check ---
if not exist ".venv\Scripts\python.exe" (
  echo [run] .venv\Scripts\python.exe not found.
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

REM --- 3. preflight summary ---
if not defined RESULTS_DIR2 set "RESULTS_DIR2=./results"
if not exist "results" mkdir "results"
if not defined RECEIVER_LOG_FILE set "RECEIVER_LOG_FILE=results\receiver.log"
REM UTF-8 stdio so the summary box glyphs (■/ㅁ) survive the terminal.
if not defined PYTHONUTF8 set "PYTHONUTF8=1"
echo [run] REST test1=8080 test2=8081 control=8090 (configs/receiver2.json + .env)
echo [run] PRODUCT_INGEST_URL=%PRODUCT_INGEST_URL%
echo [run] SENDER=%SENDER%  EDGE=%EDGE%
echo [run] logs print below and append to %RECEIVER_LOG_FILE%
echo.

REM --- 4. serve (3 ports, keep-alive 65s in main.py) ---
REM No redirect: stdout/stderr stay on this terminal (summary boxes
REM every RECEIVER_SUMMARY_INTERVAL_S); main.py mirrors to the file.
echo [run] python -u main.py
.venv\Scripts\python.exe -u main.py
