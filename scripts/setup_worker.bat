@echo off
REM Setup script untuk Komputer Worker (PC 2-10)
echo ========================================================
echo   SETUP DISTRIBUTED SEARCH ENGINE - WORKER NODE (PC 2-10)
echo ========================================================

cd /d "%~dp0\.."
if %errorlevel% neq 0 (
    echo [ERROR] Direktori proyek tidak dapat diakses.
    exit /b 1
)

REM Cek instalasi Python
python --version >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Python 3 tidak ditemukan. Harap install Python 3.10+ terlebih dahulu.
    pause
    exit /b 1
)

echo [1/3] Membuat Virtual Environment (.venv)...
python -m venv .venv

echo [2/3] Mengaktifkan Virtual Environment...
call .venv\Scripts\activate.bat

echo [3/3] Menginstall dependencies Worker...
pip install -r requirements-worker.txt

echo.
echo ========================================================
echo   Setup Worker selesai!
echo   Pastikan telah terhubung ke Hotspot Master.
echo   Jalankan dengan ID Worker unik dan IP Master:
echo     python worker/main.py --worker-id WORKER_01 --master-host 192.168.137.1
echo ========================================================
pause
