@echo off
setlocal
cd /d "%~dp0"

echo ============================================================
echo  Multi-Source Data Quality ^& CDC Reconciliation Platform
echo  Local autonomous mode - no login, no credentials required
echo ============================================================
echo.

powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\run_full_demo.ps1" %*
set EXITCODE=%ERRORLEVEL%

echo.
if %EXITCODE% neq 0 (
    echo Something went wrong ^(exit code %EXITCODE%^). See logs\pipeline.log
) else (
    echo Everything finished successfully.
)
pause
exit /b %EXITCODE%
