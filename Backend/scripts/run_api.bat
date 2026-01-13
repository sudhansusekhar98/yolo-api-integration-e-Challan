@echo off
echo ========================================
echo Traffic Violation Detection - API Server
echo ========================================
echo.

REM Activate virtual environment
call "D:\VA_BQ\Yolo_v8\.venv\Scripts\activate.bat"

REM Change to backend directory
cd /d "D:\VA_BQ\Yolo_v8\backend"

REM Run FastAPI server
uvicorn api:app --host 0.0.0.0 --port 8000 --reload

echo.
echo ========================================
echo API server stopped
echo Check logs at: backend\logs\
echo ========================================
pause
