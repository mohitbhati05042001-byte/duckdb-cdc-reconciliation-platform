# =============================================================================
# run_full_demo.ps1 - what START_HERE.bat executes:
#   bootstrap -> pipeline -> tests -> verification report -> open dashboard.
# Nothing is deleted unless -Reset is passed AND confirmed.
# =============================================================================
param(
    [switch]$Reset,
    [switch]$SkipTests,
    [switch]$NoOpen
)

$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

& "$PSScriptRoot\bootstrap.ps1"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

if ($Reset) {
    $answer = Read-Host "This deletes ONLY this project's generated data (database, raw data, reports, dashboard). Type RESET to continue"
    if ($answer -ne "RESET") {
        Write-Host "Reset cancelled - running incrementally." -ForegroundColor Yellow
        $Reset = $false
    }
}

& "$PSScriptRoot\run_pipeline.ps1" -Reset:$Reset
$pipelineExit = $LASTEXITCODE

if (-not $SkipTests) {
    Write-Host ""
    Write-Host "Running the automated test suite..." -ForegroundColor Cyan
    & "$PSScriptRoot\run_tests.ps1"
    $testExit = $LASTEXITCODE
}
else {
    $testExit = 0
}

Write-Host ""
Write-Host "Generating the final verification report..." -ForegroundColor Cyan
$Python = Join-Path $Root ".venv\Scripts\python.exe"
& $Python -m dq_platform.cli report | Out-Host

if (-not $NoOpen) {
    & $Python -m dq_platform.cli dashboard --open | Out-Null
}

Write-Host ""
Write-Host "==============================================================" -ForegroundColor Green
Write-Host " DEMO COMPLETE" -ForegroundColor Green
Write-Host "  Pipeline exit code : $pipelineExit"
Write-Host "  Test exit code     : $testExit"
Write-Host "  Dashboard          : $Root\dashboard\index.html"
Write-Host "  Verification report: $Root\data\reports\final_verification_report.md"
Write-Host "==============================================================" -ForegroundColor Green
if ($pipelineExit -ne 0) { exit $pipelineExit }
exit $testExit
