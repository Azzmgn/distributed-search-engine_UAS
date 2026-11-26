@echo off
REM Setup script untuk Komputer Master (PC 1)
echo ========================================================
echo   SETUP DISTRIBUTED SEARCH ENGINE - MASTER NODE (PC 1)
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

echo [3/3] Menginstall dependencies Master...
pip install -r requirements-master.txt

echo.
echo ========================================================
echo   Setup Master selesai!
echo   Pastikan Windows Mobile Hotspot aktif dan port 5555
echo   diizinkan pada Windows Defender Firewall.
echo   Jalankan Master dengan:
echo     python master/main.py --host 0.0.0.0 --port 5555
echo ========================================================
pause
