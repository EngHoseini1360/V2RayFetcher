@echo off
chcp 65001 >nul
cd /d "%~dp0"
python fetch_configs.py %*
echo.
pause
