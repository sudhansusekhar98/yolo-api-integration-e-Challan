@echo off
REM Activate the virtual environment
call "E:\Yolo_v8\yoloenv\Scripts\activate.bat"

REM Run the Python script
streamlit run "E:\Yolo_v8\StreamlitUI.py"

REM Deactivate the virtual environment
deactivate
