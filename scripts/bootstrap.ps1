# =============================================================================
# bootstrap.ps1 - create the project-local environment and install dependencies.
# No administrator rights, no global installs, no credentials.
# =============================================================================
param([switch]$Force)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

function Fail([string]$Message) {
    Write-Host "ERROR: $Message" -ForegroundColor Red
    exit 1
}

$Python = Join-Path $Root ".venv\Scripts\python.exe"

if ((-not (Test-Path $Python)) -or $Force) {
    $Uv = Get-Command uv -ErrorAction SilentlyContinue
    if ($Uv) {
        Write-Host "Creating project virtual environment with uv..." -ForegroundColor Cyan
        if ((Test-Path ".venv") -and $Force) { Remove-Item -Recurse -Force ".venv" }
        uv venv .venv --python 3.13
        if ($LASTEXITCODE -ne 0) { uv venv .venv }
        if ($LASTEXITCODE -ne 0) { Fail "uv could not create the virtual environment." }
    }
    else {
        $candidates = @()
        $PyLauncher = Get-Command py -ErrorAction SilentlyContinue
        if ($PyLauncher) { $candidates += ,@("py", "-3") }
        foreach ($name in @("python", "python3")) {
            $cmd = Get-Command $name -ErrorAction SilentlyContinue
            if ($cmd -and $cmd.Source -notlike "*WindowsApps*") { $candidates += ,@($name) }
        }
        if ($candidates.Count -eq 0) {
            Fail "No usable Python 3.10+ found. Install Python from https://www.python.org/downloads/ (check 'Add to PATH') or install uv (https://docs.astral.sh/uv/)."
        }
        $candidate = $candidates[0]
        $exe = $candidate[0]
        $preArgs = @($candidate | Select-Object -Skip 1)
        Write-Host "Creating project virtual environment with $exe..." -ForegroundColor Cyan
        & $exe @preArgs -m venv .venv
        if ($LASTEXITCODE -ne 0) { Fail "Could not create the virtual environment with $exe." }
    }
}

if (-not (Test-Path $Python)) { Fail "Virtual environment creation failed (.venv\Scripts\python.exe missing)." }

Write-Host "Installing pinned dependencies..." -ForegroundColor Cyan
$Uv = Get-Command uv -ErrorAction SilentlyContinue
if ($Uv) {
    uv pip install --python $Python -r requirements.txt
    if ($LASTEXITCODE -ne 0) { Fail "Dependency installation failed (network?)." }
    uv pip install --python $Python -e . --no-deps
    if ($LASTEXITCODE -ne 0) { Fail "Editable package installation failed." }
}
else {
    & $Python -m pip install --upgrade pip
    & $Python -m pip install -r requirements.txt
    if ($LASTEXITCODE -ne 0) { Fail "Dependency installation failed (network?)." }
    & $Python -m pip install -e . --no-deps
    if ($LASTEXITCODE -ne 0) { Fail "Editable package installation failed." }
}

$Manifest = Join-Path $Root "data\raw\manifest.json"
if (-not (Test-Path $Manifest)) {
    Write-Host "Generating synthetic datasets..." -ForegroundColor Cyan
    & $Python -m dq_platform.cli generate-data
    if ($LASTEXITCODE -ne 0) { Fail "Dataset generation failed." }
}

Write-Host "Initializing the local DuckDB database..." -ForegroundColor Cyan
& $Python -m dq_platform.cli init
if ($LASTEXITCODE -ne 0) { Fail "Database initialization failed." }

Write-Host "Bootstrap complete: $Python" -ForegroundColor Green
