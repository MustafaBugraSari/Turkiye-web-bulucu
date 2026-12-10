@echo off
chcp 65001 >nul
cd /d "%~dp0"
python turkiye_app.py
if errorlevel 1 py turkiye_app.py
pause
