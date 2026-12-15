@echo off
setlocal
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run-dry-run.ps1" %*
exit /b %ERRORLEVEL%
