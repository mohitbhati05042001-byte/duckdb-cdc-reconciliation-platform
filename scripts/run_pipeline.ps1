# =============================================================================
# run_pipeline.ps1 - run the complete local pipeline (incremental by default).
# Historical data is preserved; use -Reset for an explicit clean rebuild.
# =============================================================================
param(
    [switch]$Reset,
    [switch]$Open,
    [switch]$NoGenerate
)

$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$Python = Join-Path $Root ".venv\Scripts\python.exe"

if (-not (Test-Path $Python)) {
    & "$PSScriptRoot\bootstrap.ps1"
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$cliArgs = @("-m", "dq_platform.cli", "run")
if ($Reset) { $cliArgs += @("--reset", "--yes") }
if ($Open) { $cliArgs += "--open" }
if ($NoGenerate) { $cliArgs += "--no-generate" }

& $Python @cliArgs
exit $LASTEXITCODE
