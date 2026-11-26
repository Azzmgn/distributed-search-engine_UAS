@echo off
setlocal
cd /d "%~dp0"
if errorlevel 1 (
    echo [ERROR] Cannot access the Master package directory.
    exit /b 1
)

if exist ".env" (
    for /f "usebackq eol=# tokens=1,* delims==" %%A in (".env") do (
        if not "%%A"=="" if not defined %%A set "%%A=%%B"
    )
)

if not defined MASTER_HOST set "MASTER_HOST=0.0.0.0"
if not defined MASTER_PORT set "MASTER_PORT=5000"
if not defined EXPECTED_WORKERS set "EXPECTED_WORKERS=9"

if not exist ".venv\Scripts\python.exe" (
    echo [ERROR] Virtual environment not found. Run setup_master.bat first.
    exit /b 1
)

".venv\Scripts\python.exe" master\main.py --host "%MASTER_HOST%" --port "%MASTER_PORT%" --expected-workers "%EXPECTED_WORKERS%"
