# Contributing

Thanks for your interest in this project. It is primarily a data engineering portfolio
project, but issues, suggestions and pull requests are welcome.

## Development setup

```powershell
# Windows (from the repository root)
.\scripts\bootstrap.ps1

# or manually, any OS, with Python 3.10+ / uv:
uv venv .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
uv pip install --python .venv\Scripts\python.exe -e . --no-deps
```

## Running things

```powershell
python -m dq_platform.cli run                 # full local pipeline
python -m dq_platform.cli dashboard --open    # regenerate/open the dashboard
.\scripts\run_tests.ps1                       # pytest + coverage
```

## Pull request checklist

1. Keep the existing architecture; small, focused changes are preferred.
2. Add or update tests for behaviour changes (`tests/unit`, `tests/integration`, `tests/failure`).
3. Run the full suite and make sure it passes without weakening assertions.
4. Do not commit generated artifacts (`data/`, `dashboard/`, `logs/`, `.venv/`, caches).
5. Never commit credentials, tokens, private keys or `.env` files.
6. Update the README or `docs/` when behaviour or commands change.
7. The Snowflake scripts under `snowflake/` are not live-tested - clearly state
   whether a change was verified against a real Snowflake account.

## Code style

* Python standard library only for core logic (no new runtime dependency without a good reason).
* Type hints on public functions, docstrings explaining the "why".
* SQL: explicit column lists, comments for business rules, no destructive statements.
* Determinism matters: never use unseeded randomness or Python's salted `hash()` for data.

## Commit messages

Use a short imperative summary followed by an optional body, e.g.
`Fix reconciliation aggregate comparison across quarantined rows`.

## Reporting issues

Include the command you ran, the expected and actual result, and the relevant part of
`logs/pipeline.log`. Do not paste secrets.
