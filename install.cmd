@echo off
rem Windows one-click install: double-click this file. Uninstall: install.cmd uninstall
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0install.ps1" %*
echo.
pause
