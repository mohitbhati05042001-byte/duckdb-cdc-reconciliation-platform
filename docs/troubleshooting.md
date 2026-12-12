# Troubleshooting

## "python" opens the Microsoft Store or does nothing

Windows ships an app-execution alias instead of Python. `START_HERE.bat` and the PowerShell
scripts skip that alias and prefer an existing `.venv`, then `uv`, then a real `py`/`python`.
If nothing is found, install Python 3.10+ from <https://www.python.org/downloads/> (enable
"Add python.exe to PATH") or install `uv`.

## PowerShell says scripts are disabled

The batch file already calls PowerShell with `-ExecutionPolicy Bypass`. If you run a `.ps1`
directly, use:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_full_demo.ps1
```

## Dependency installation fails

* Check the internet connection (only the first setup needs it).
* `uv` errors - retry with `uv pip install --python .venv\Scripts\python.exe -r requirements.txt`.
* Corporate proxy - configure `UV_HTTP_TIMEOUT` / proxy environment variables.
* Force a rebuild: `.\scripts\bootstrap.ps1 -Force` (recreates only the project `.venv`).

## `ModuleNotFoundError: dq_platform`

The package is not installed in the active environment:

```powershell
uv pip install --python .venv\Scripts\python.exe -e . --no-deps
```

or run through the project scripts, which use `.venv\Scripts\python.exe` directly.

## Database is locked / IO error

DuckDB allows one writer at a time. Close other Python processes, notebooks or dashboards that
opened `data/db/customer360.duckdb`, then rerun. The dashboard itself is static HTML and does
not hold the database.

## Pipeline status is DEGRADED or FAILED

* `logs/pipeline.log` has structured errors.
* Check `audit.failed_executions` and `audit.pipeline_stage_runs` in the database.
* A missing source CSV: regenerate with
  `python -m dq_platform.cli generate-data --force` (or run without `--no-generate`).
* A quality gate `BLOCKED`: inspect `quality.gate_results`; the batch exceeded the critical
  ratio threshold (default 50%). Downstream publication was intentionally skipped.

## Ingestion says "different content"

A batch/source was already ingested with another file hash. The platform refuses to double-load
a changed file. Use a new batch id or an explicit reset:

```powershell
python -m dq_platform.cli reset --yes
python -m dq_platform.cli run
```

## I want a clean rebuild

```powershell
.\START_HERE.bat -Reset     # asks you to type RESET to confirm
# or
python -m dq_platform.cli run --reset --yes
```

Reset deletes **only** this project's generated state (database, raw CSV data, reports,
dashboard output). It never touches source code, docs, tests or unrelated files.

## Dashboard does not open

Open `dashboard\index.html` manually in a browser. It is self-contained and works offline.
Regenerate it with `python -m dq_platform.cli dashboard`.

## Tests fail after moving the project

Delete caches and rerun:

```powershell
Remove-Item -Recurse -Force .pytest_cache, src\*.egg-info -ErrorAction SilentlyContinue
.\scripts\run_tests.ps1
```

## Snowflake scripts fail

They are not deployed automatically and are not live-tested. Make sure you:

* run them in an authenticated Snowflake account with the needed privileges;
* create `DQ_PLATFORM_WH` (or rename the warehouse consistently) before resuming tasks;
* run files in order 01..10;
* read `snowflake/README.md` and `docs/snowflake_deployment.md`.

See also `logs/pipeline.log` for structured JSON log lines with batch and stage context.
