@echo off
setlocal
cd /d "%~dp0"
if errorlevel 1 (
    echo [ERROR] Cannot access the Worker package directory.
    exit /b 1
)

python --version
if errorlevel 1 (
    echo [ERROR] Python is not installed or is not on PATH.
    exit /b 1
)

echo [1/2] Creating the Worker virtual environment...
python -m venv .venv
if errorlevel 1 (
    echo [ERROR] Failed to create .venv.
    exit /b 1
)

echo [2/2] Installing Worker runtime requirements...
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 (
    echo [ERROR] Failed to install Worker requirements.
    exit /b 1
)

echo Worker setup complete. Configure the Worker ID and Master address, then run start_worker.bat.
