@echo off
setlocal
cd /d "%~dp0"
where powershell.exe >nul 2>nul
if errorlevel 1 (
  echo PowerShell is required to run the cache comparison benchmarks.
  echo Run this script on Windows with Windows PowerShell available.
  pause
  exit /b 1
)
powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0benchmark.ps1" %*
exit /b %ERRORLEVEL%
