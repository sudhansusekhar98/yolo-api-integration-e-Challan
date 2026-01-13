@echo off
echo ========================================
echo Testing Configuration
echo ========================================
echo.

call "D:\VA_BQ\Yolo_v8\.venv\Scripts\activate.bat"
cd /d "D:\VA_BQ\Yolo_v8\backend"

python -c "from config import config; import os; print('Model Path:', config.MODEL_PATH); print('Model Exists:', os.path.exists(config.MODEL_PATH)); print('XML Folder:', config.XML_FOLDER); print('Log Dir:', config.LOG_DIR)"

echo.
pause