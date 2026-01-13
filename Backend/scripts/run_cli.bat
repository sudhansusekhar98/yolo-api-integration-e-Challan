@echo off
echo ========================================
echo Traffic Violation Detection - CLI Mode
echo ========================================
echo.

REM Activate virtual environment
call "D:\VA_BQ\Yolo_v8\.venv\Scripts\activate.bat"

REM Change to backend directory
cd /d "D:\VA_BQ\Yolo_v8\backend"

REM Run CLI with verbose logging
python cli.py -v

echo.
echo ========================================
echo CLI execution complete!
echo Check logs at: backend\logs\
echo ========================================
pause