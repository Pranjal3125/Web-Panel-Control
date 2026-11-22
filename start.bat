@echo off
title ClasherControl - Admin Control Center
echo Starting ClasherControl on http://127.0.0.1:8766/ ...
echo Press Ctrl+C to stop.
echo.

start "" /b cmd /c "timeout /t 2 /nobreak >nul & start "" http://127.0.0.1:8766/"
where py >nul 2>&1
if %errorlevel%==0 (
  py "%~dp0server.py"
) else (
  python "%~dp0server.py"
)
pause
