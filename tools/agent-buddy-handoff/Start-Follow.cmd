@echo off
setlocal
"%~dp0together.exe" --follow
if errorlevel 1 pause
