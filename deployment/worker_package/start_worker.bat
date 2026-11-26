@echo off
setlocal
cd /d "%~dp0"
if errorlevel 1 (
    echo [ERROR] Cannot access the Worker package directory.
    exit /b 1
)

if exist ".env" (
    for /f "usebackq eol=# tokens=1,* delims==" %%A in (".env") do (
        if not "%%A"=="" if not defined %%A set "%%A=%%B"
    )
)

if not exist ".venv\Scripts\python.exe" (
    echo [ERROR] Virtual environment not found. Run setup_worker.bat first.
    exit /b 1
)

if not "%~1"=="" (
    ".venv\Scripts\python.exe" worker\main.py %*
    exit /b %errorlevel%
)

if not defined WORKER_ID set /p "WORKER_ID=Enter this PC's unique Worker ID: "
if not defined MASTER_HOST set /p "MASTER_HOST=Enter the Master IP or hostname: "
if not defined MASTER_PORT set "MASTER_PORT=5000"

if not defined WORKER_ID (
    echo [ERROR] WORKER_ID is required.
    exit /b 1
)
if not defined MASTER_HOST (
    echo [ERROR] MASTER_HOST is required.
    exit /b 1
)

".venv\Scripts\python.exe" worker\main.py --worker-id "%WORKER_ID%" --master-host "%MASTER_HOST%" --port "%MASTER_PORT%"
