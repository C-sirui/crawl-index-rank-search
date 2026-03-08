@echo off
setlocal EnableExtensions EnableDelayedExpansion

cd /d "%~dp0"

call :locate_java
if errorlevel 1 exit /b 1

if "%~1"=="" goto :help

set "COMMAND=%~1"

if /i "%COMMAND%"=="help" goto :help
if /i "%COMMAND%"=="--help" goto :help
if /i "%COMMAND%"=="-h" goto :help
if /i "%COMMAND%"=="build" goto :build

if /i "%COMMAND%"=="start" (
  call :parse_start %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="stop" (
  call :parse_stop %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="status" (
  call :parse_status %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="crawl" (
  call :parse_crawl %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="index" (
  call :parse_index %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="pagerank" (
  call :parse_pagerank %*
  exit /b %errorlevel%
)
if /i "%COMMAND%"=="query" (
  call :parse_query %*
  exit /b %errorlevel%
)

echo Unknown command: %COMMAND%
echo.
goto :help

:reset_defaults
set "CP=classes;integrated/lib/lucene-analysis-common-10.0.0.jar;integrated/lib/lucene-core-10.0.0.jar"
set "DATA_ROOT=data"
set "RUNTIME_ROOT=runtime"
set "LOG_ROOT=logs"
set "KVS_COORD_PORT=8000"
set "FLAME_COORD_PORT=9000"
set "QUERY_PORT=8100"
set "FRONTEND_PORT=8080"
set "KVS_WORKER_PORTS=8001"
set "FLAME_WORKER_PORTS=9002"
set "START_QUERY=1"
set "START_FRONTEND=1"
set "BUILD_FIRST=0"
set "CRAWL_SEED="
set "CRAWL_LIMIT=100000"
set "CRAWL_HOST="
set "PAGERANK_THRESHOLD=0.01"
set "PAGERANK_COVERAGE=100"
set "QUERY_TEXT="
set "QUERY_LIMIT=10"
exit /b 0

:locate_java
set "JAVA_EXE=C:\Program Files\Java\jdk-21\bin\java.exe"
if exist "%JAVA_EXE%" exit /b 0
set "JAVA_EXE=java"
where java >nul 2>nul
if errorlevel 1 (
  echo java executable not found. Install JDK 21 and add it to PATH.
  exit /b 1
)
exit /b 0

:ensure_compiled
if "%BUILD_FIRST%"=="1" (
  call compile.bat
  exit /b %errorlevel%
)
if not exist classes (
  echo classes directory not found. Running compile.bat...
  call compile.bat
  exit /b %errorlevel%
)
exit /b 0

:ensure_job_artifacts
call :ensure_compiled
if errorlevel 1 exit /b 1
if not exist crawler.jar call compile.bat
if errorlevel 1 exit /b 1
if not exist indexer.jar call compile.bat
if errorlevel 1 exit /b 1
if not exist pagerank.jar call compile.bat
exit /b %errorlevel%

:append_csv
call set "CURRENT_VALUE=%%%~1%%"
if not defined CURRENT_VALUE (
  set "%~1=%~2"
) else (
  set "%~1=%CURRENT_VALUE%,%~2"
)
exit /b 0

:parse_start
shift
call :reset_defaults
set "PORT_TARGET="
:parse_start_loop
if "%~1"=="" goto :start
set "ARG=%~1"
if defined PORT_TARGET if not "!ARG:~0,2!"=="--" (
  if /i "%PORT_TARGET%"=="KVS" call :append_csv KVS_WORKER_PORTS %~1
  if /i "%PORT_TARGET%"=="FLAME" call :append_csv FLAME_WORKER_PORTS %~1
  shift
  goto :parse_start_loop
)
set "PORT_TARGET="
if /i "%~1"=="--kvs" (
  set "KVS_WORKER_PORTS=%~2"
  set "PORT_TARGET=KVS"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--flame" (
  set "FLAME_WORKER_PORTS=%~2"
  set "PORT_TARGET=FLAME"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--kvs-coord" (
  set "KVS_COORD_PORT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--query-port" (
  set "QUERY_PORT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--frontend-port" (
  set "FRONTEND_PORT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--data-root" (
  set "DATA_ROOT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--runtime-root" (
  set "RUNTIME_ROOT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--log-root" (
  set "LOG_ROOT=%~2"
  shift
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--no-ui" (
  set "START_QUERY=0"
  set "START_FRONTEND=0"
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--no-query" (
  set "START_QUERY=0"
  set "START_FRONTEND=0"
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--no-frontend" (
  set "START_FRONTEND=0"
  shift
  goto :parse_start_loop
)
if /i "%~1"=="--build" (
  set "BUILD_FIRST=1"
  shift
  goto :parse_start_loop
)
echo Unknown start option: %~1
exit /b 1

:start
call :ensure_compiled
if errorlevel 1 exit /b 1
if "%START_FRONTEND%"=="1" if "%START_QUERY%"=="0" (
  echo Frontend requires query service. Remove --no-query or add --no-frontend.
  exit /b 1
)

if not exist "%DATA_ROOT%" mkdir "%DATA_ROOT%"
if not exist "%RUNTIME_ROOT%" mkdir "%RUNTIME_ROOT%"
if not exist "%LOG_ROOT%" mkdir "%LOG_ROOT%"

set "KVS_PREPARE_OUTPUT=%RUNTIME_ROOT%\kvs-prepare.env"
if exist "%KVS_PREPARE_OUTPUT%" del /q "%KVS_PREPARE_OUTPUT%" 2>nul
"%JAVA_EXE%" -cp "%CP%" cis5550.kvs.RebalanceTool prepare "%DATA_ROOT%" "%KVS_WORKER_PORTS%" > "%KVS_PREPARE_OUTPUT%"
if errorlevel 1 exit /b 1
for /f "usebackq delims=" %%L in ("%KVS_PREPARE_OUTPUT%") do %%L
del /q "%KVS_PREPARE_OUTPUT%" 2>nul
if "%KVS_WORKER_PORTS_NORMALIZED%"=="" (
  echo Failed to prepare KVS layout.
  exit /b 1
)

echo Starting KVS coordinator on port %KVS_COORD_PORT%...
start "KVS Coordinator" /min "%JAVA_EXE%" -cp "%CP%" cis5550.kvs.Coordinator %KVS_COORD_PORT%
timeout /t 2 >nul

for %%P in (%KVS_WORKER_PORTS_NORMALIZED:,= %) do (
  call set "CURRENT_KVS_DATA_DIR=%%KVS_DATA_DIR_%%P%%"
  echo Starting KVS worker %%P with data dir !CURRENT_KVS_DATA_DIR!...
  start "KVS Worker %%P" /min "%JAVA_EXE%" -cp "%CP%" cis5550.kvs.Worker %%P "!CURRENT_KVS_DATA_DIR!" localhost:%KVS_COORD_PORT%
  timeout /t 2 >nul
)

if "%KVS_REBALANCE_REQUIRED%"=="1" (
  echo Rebalancing persistent KVS tables into the new worker layout...
  "%JAVA_EXE%" -cp "%CP%" cis5550.kvs.RebalanceTool localhost:%KVS_COORD_PORT% %KVS_WORKER_COUNT% "%KVS_REBALANCE_SOURCES%"
  if errorlevel 1 (
    "%JAVA_EXE%" -cp "%CP%" cis5550.kvs.RebalanceTool rollback "%KVS_CURRENT_LAYOUT_FILE%" "%KVS_CURRENT_LAYOUT_BACKUP_FILE%" "%KVS_STAGE_ROOT%" >nul
    echo KVS rebalance failed. Restored the previous layout metadata.
    exit /b 1
  )
)

"%JAVA_EXE%" -cp "%CP%" cis5550.kvs.RebalanceTool finalize "%KVS_CURRENT_LAYOUT_BACKUP_FILE%" "%KVS_STAGE_ROOT%" >nul

if not exist "%RUNTIME_ROOT%\flame-coordinator" mkdir "%RUNTIME_ROOT%\flame-coordinator"
echo Starting Flame coordinator on port %FLAME_COORD_PORT%...
start "Flame Coordinator" /min "%JAVA_EXE%" -cp "%CP%" cis5550.flame.Coordinator %FLAME_COORD_PORT% localhost:%KVS_COORD_PORT% "%RUNTIME_ROOT%\flame-coordinator"
timeout /t 2 >nul

for %%P in (%FLAME_WORKER_PORTS:,= %) do (
  if not exist "%RUNTIME_ROOT%\flame-worker-%%P" mkdir "%RUNTIME_ROOT%\flame-worker-%%P"
  echo Starting Flame worker %%P...
  start "Flame Worker %%P" /min "%JAVA_EXE%" -cp "%CP%" cis5550.flame.Worker %%P localhost:%FLAME_COORD_PORT% "%RUNTIME_ROOT%\flame-worker-%%P"
  timeout /t 2 >nul
)

if "%START_QUERY%"=="1" (
  echo Starting query service on port %QUERY_PORT%...
  start "Query Service %QUERY_PORT%" /min "%JAVA_EXE%" -cp "%CP%" cis5550.jobs.Query %QUERY_PORT% localhost:%KVS_COORD_PORT%
  timeout /t 1 >nul
)

if "%START_FRONTEND%"=="1" (
  echo Starting frontend on port %FRONTEND_PORT%...
  start "Frontend %FRONTEND_PORT%" /min "%JAVA_EXE%" -cp "%CP%" cis5550.frontend.Frontend %FRONTEND_PORT% localhost:%QUERY_PORT%
)

echo.
echo Services started.
echo   KVS coordinator:   http://localhost:%KVS_COORD_PORT%
echo   KVS workers:       %KVS_WORKER_PORTS_NORMALIZED%
echo   Flame coordinator: http://localhost:%FLAME_COORD_PORT%
echo   Flame workers:     %FLAME_WORKER_PORTS%
if "%START_QUERY%"=="1" echo   Query API:         http://localhost:%QUERY_PORT%/query?query=test^&pos=10
if "%START_FRONTEND%"=="1" echo   Frontend:         http://localhost:%FRONTEND_PORT%
exit /b 0

:parse_stop
shift
call :reset_defaults
:parse_stop_loop
if "%~1"=="" goto :stop
if /i "%~1"=="--kvs-coord" (
  set "KVS_COORD_PORT=%~2"
  shift
  shift
  goto :parse_stop_loop
)
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_stop_loop
)
if /i "%~1"=="--query-port" (
  set "QUERY_PORT=%~2"
  shift
  shift
  goto :parse_stop_loop
)
if /i "%~1"=="--frontend-port" (
  set "FRONTEND_PORT=%~2"
  shift
  shift
  goto :parse_stop_loop
)
echo Unknown stop option: %~1
exit /b 1

:stop
powershell -NoProfile -Command ^
  "try { Get-CimInstance Win32_Process -ErrorAction Stop | Where-Object { $_.Name -eq 'java.exe' -and $_.CommandLine -match 'cis5550\.(kvs|flame|jobs\.Query|frontend\.Frontend)' } | ForEach-Object { try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop } catch {} } } catch {}"
echo Stopped project Java services.
exit /b 0

:parse_status
shift
call :reset_defaults
:parse_status_loop
if "%~1"=="" goto :status
if /i "%~1"=="--kvs-coord" (
  set "KVS_COORD_PORT=%~2"
  shift
  shift
  goto :parse_status_loop
)
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_status_loop
)
if /i "%~1"=="--query-port" (
  set "QUERY_PORT=%~2"
  shift
  shift
  goto :parse_status_loop
)
if /i "%~1"=="--frontend-port" (
  set "FRONTEND_PORT=%~2"
  shift
  shift
  goto :parse_status_loop
)
echo Unknown status option: %~1
exit /b 1

:status
echo Project Java processes:
powershell -NoProfile -Command ^
  "try {" ^
  "  $procs = Get-CimInstance Win32_Process -ErrorAction Stop | Where-Object { $_.Name -eq 'java.exe' -and $_.CommandLine -match 'cis5550\.(kvs|flame|jobs\.Query|frontend\.Frontend)' } | Select-Object ProcessId, CreationDate, CommandLine;" ^
  "  if (-not $procs) { Write-Host '  none' } else { $procs | Format-Table -AutoSize }" ^
  "} catch {" ^
  "  Write-Host '  unavailable in this shell; use the endpoint checks below.'" ^
  "}"
echo.
echo KVS workers endpoint:
call :print_http "http://localhost:%KVS_COORD_PORT%/workers"
echo.
echo Flame workers endpoint:
call :print_http "http://localhost:%FLAME_COORD_PORT%/workers"
echo.
echo Query endpoint:
call :print_http_status "http://localhost:%QUERY_PORT%/query?query=test&pos=1"
echo.
echo Frontend endpoint:
call :print_http_status "http://localhost:%FRONTEND_PORT%/"
exit /b 0

:print_http
powershell -NoProfile -Command "try { $r = Invoke-WebRequest -UseBasicParsing '%~1' -TimeoutSec 5; Write-Host $r.Content } catch { Write-Host '  offline' }"
exit /b 0

:print_http_status
powershell -NoProfile -Command "try { $r = Invoke-WebRequest -UseBasicParsing '%~1' -TimeoutSec 5; Write-Host ('  HTTP ' + [int]$r.StatusCode) } catch { if ($_.Exception.Response) { Write-Host ('  HTTP ' + [int]$_.Exception.Response.StatusCode.value__) } else { Write-Host '  offline' } }"
exit /b 0

:parse_crawl
shift
call :reset_defaults
:parse_crawl_loop
if "%~1"=="" goto :crawl
if /i "%~1"=="--seed" (
  set "CRAWL_SEED=%~2"
  shift
  shift
  goto :parse_crawl_loop
)
if /i "%~1"=="--limit" (
  set "CRAWL_LIMIT=%~2"
  shift
  shift
  goto :parse_crawl_loop
)
if /i "%~1"=="--host" (
  set "CRAWL_HOST=%~2"
  shift
  shift
  goto :parse_crawl_loop
)
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_crawl_loop
)
if /i "%~1"=="--build" (
  set "BUILD_FIRST=1"
  shift
  goto :parse_crawl_loop
)
if not defined CRAWL_SEED (
  set "CRAWL_SEED=%~1"
  shift
  goto :parse_crawl_loop
)
echo Unknown crawl option: %~1
exit /b 1

:crawl
if not defined CRAWL_SEED (
  echo Usage: run.bat crawl ^<seedUrl^> [--limit N] [--host host] [--flame-coord 9000]
  exit /b 1
)
call :ensure_job_artifacts
if errorlevel 1 exit /b 1
if defined CRAWL_HOST (
  "%JAVA_EXE%" -cp "%CP%;crawler.jar" cis5550.flame.FlameSubmit localhost:%FLAME_COORD_PORT% crawler.jar cis5550.jobs.Crawler "%CRAWL_SEED%" %CRAWL_LIMIT% "%CRAWL_HOST%"
  exit /b %errorlevel%
)
"%JAVA_EXE%" -cp "%CP%;crawler.jar" cis5550.flame.FlameSubmit localhost:%FLAME_COORD_PORT% crawler.jar cis5550.jobs.Crawler "%CRAWL_SEED%" %CRAWL_LIMIT%
exit /b %errorlevel%

:parse_index
shift
call :reset_defaults
:parse_index_loop
if "%~1"=="" goto :index
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_index_loop
)
if /i "%~1"=="--build" (
  set "BUILD_FIRST=1"
  shift
  goto :parse_index_loop
)
echo Unknown index option: %~1
exit /b 1

:index
call :ensure_job_artifacts
if errorlevel 1 exit /b 1
"%JAVA_EXE%" -cp "%CP%;indexer.jar" cis5550.flame.FlameSubmit localhost:%FLAME_COORD_PORT% indexer.jar cis5550.jobs.Indexer
exit /b %errorlevel%

:parse_pagerank
shift
call :reset_defaults
:parse_pagerank_loop
if "%~1"=="" goto :pagerank
if /i "%~1"=="--threshold" (
  set "PAGERANK_THRESHOLD=%~2"
  shift
  shift
  goto :parse_pagerank_loop
)
if /i "%~1"=="--coverage" (
  set "PAGERANK_COVERAGE=%~2"
  shift
  shift
  goto :parse_pagerank_loop
)
if /i "%~1"=="--flame-coord" (
  set "FLAME_COORD_PORT=%~2"
  shift
  shift
  goto :parse_pagerank_loop
)
if /i "%~1"=="--build" (
  set "BUILD_FIRST=1"
  shift
  goto :parse_pagerank_loop
)
echo Unknown pagerank option: %~1
exit /b 1

:pagerank
call :ensure_job_artifacts
if errorlevel 1 exit /b 1
"%JAVA_EXE%" -cp "%CP%;pagerank.jar" cis5550.flame.FlameSubmit localhost:%FLAME_COORD_PORT% pagerank.jar cis5550.jobs.PageRank %PAGERANK_THRESHOLD% %PAGERANK_COVERAGE%
exit /b %errorlevel%

:parse_query
shift
call :reset_defaults
:parse_query_loop
if "%~1"=="" goto :query
if /i "%~1"=="--pos" (
  set "QUERY_LIMIT=%~2"
  shift
  shift
  goto :parse_query_loop
)
if /i "%~1"=="--query-port" (
  set "QUERY_PORT=%~2"
  shift
  shift
  goto :parse_query_loop
)
if not defined QUERY_TEXT (
  set "QUERY_TEXT=%~1"
  shift
  goto :parse_query_loop
)
echo Unknown query option: %~1
exit /b 1

:query
if not defined QUERY_TEXT (
  echo Usage: run.bat query "^<search text^>" [--pos N] [--query-port 8100]
  exit /b 1
)
curl.exe -sG "http://localhost:%QUERY_PORT%/query" --data-urlencode "query=%QUERY_TEXT%" --data "pos=%QUERY_LIMIT%"
if errorlevel 1 (
  echo Query service is offline or unreachable.
  exit /b 1
)
exit /b 0

:build
call compile.bat
exit /b %errorlevel%

:help
echo Search Engine Command Utility
echo.
echo Usage:
echo   run.bat build
echo   run.bat start [options]
echo   run.bat stop
echo   run.bat status
echo   run.bat crawl ^<seedUrl^> [options]
echo   run.bat index [options]
echo   run.bat pagerank [options]
echo   run.bat query "^<search text^>" [options]
echo.
echo Start options:
echo   --kvs 8001 8002 8003
echo   --flame 9001 9002 9003
echo   --kvs-coord 8000
echo   --flame-coord 9000
echo   --query-port 8100
echo   --frontend-port 8080
echo   --data-root data
echo   --runtime-root runtime
echo   --no-ui
echo   --build
echo.
echo Crawl options:
echo   --limit 100000
echo   --host arxiv.org
echo   --flame-coord 9000
echo   --build
echo.
echo PageRank options:
echo   --threshold 0.01
echo   --coverage 100
echo   --flame-coord 9000
echo   --build
echo.
echo Query options:
echo   --pos 10
echo   --query-port 8100
echo.
echo Examples:
echo   run.bat start --kvs 8001 8002 8003 --flame 9001 9002 9003
echo   run.bat crawl https://arxiv.org/ --limit 100000 --host arxiv.org
echo   run.bat index
echo   run.bat pagerank --threshold 0.01 --coverage 100
echo   run.bat query "graph neural networks" --pos 10
exit /b 0
