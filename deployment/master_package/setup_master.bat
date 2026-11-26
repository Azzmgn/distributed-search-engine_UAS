@echo off
setlocal
cd /d "%~dp0"
if errorlevel 1 (
    echo [ERROR] Cannot access the Master package directory.
    exit /b 1
)

python --version
if errorlevel 1 (
    echo [ERROR] Python is not installed or is not on PATH.
    exit /b 1
)

echo [1/2] Creating the Master virtual environment...
python -m venv .venv
if errorlevel 1 (
    echo [ERROR] Failed to create .venv.
    exit /b 1
)

echo [2/2] Installing Master runtime requirements...
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 (
    echo [ERROR] Failed to install Master requirements.
    exit /b 1
)

echo Master setup complete. Run start_master.bat to launch.
