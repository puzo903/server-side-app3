@echo off
setlocal
cd /d "%~dp0"
set "PYTHONPATH=%~dp0"

if exist ".venv\Scripts\python.exe" (
    ".venv\Scripts\python.exe" -m src.server --config config.json %*
) else (
    python -m src.server --config config.json %*
)