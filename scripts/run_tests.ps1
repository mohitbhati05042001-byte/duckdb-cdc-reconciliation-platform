# =============================================================================
# run_tests.ps1 - execute the pytest suite with coverage and JUnit artifacts.
# =============================================================================
param([switch]$NoCoverage)

$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$Python = Join-Path $Root ".venv\Scripts\python.exe"

if (-not (Test-Path $Python)) {
    & "$PSScriptRoot\bootstrap.ps1"
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

New-Item -ItemType Directory -Force -Path (Join-Path $Root "data\reports") | Out-Null
$junit = "data/reports/junit.xml"

if ($NoCoverage) {
    & $Python -m pytest -q --junitxml=$junit
}
else {
    & $Python -m pytest -q --cov=dq_platform --cov-report=term `
        --cov-report=xml:data/reports/coverage.xml --junitxml=$junit
}
exit $LASTEXITCODE
