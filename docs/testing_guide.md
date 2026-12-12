# Testing Guide

## Summary

The project uses **pytest** (plus pytest-cov). The suite contains **127 tests** split into
unit, integration and failure tests, and covers idempotency and regression scenarios.

Run everything:

```powershell
.\scripts\run_tests.ps1
```

or directly:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pytest -q --cov=dq_platform --cov-report=term
```

Artifacts are written to `data/reports/junit.xml` and `data/reports/coverage.xml` by the helper
script (the verification report reads them).

## Layout

```
tests/
  conftest.py               settings/con fixtures + session-wide demo pipeline run
  helpers.py                bronze/silver/quarantine row builders
  unit/
    test_normalization.py   email/phone/name/date/number helpers
    test_generator.py       determinism, sizes, injected issues, schema drift
    test_quality.py         every major rule, score formula, gate, idempotency
    test_identity.py        email/CRM-ref/phone matching, ambiguity, stability, no name merge
    test_reconciliation.py  match, missing, unexpected, mismatch, duplicates, aggregates
    test_cdc.py             insert/update/delete, replay, rejection, transactional rollback
    test_scd2.py            history, idempotency, multiple updates, tombstones, invariants
    test_audit.py           stage/run/failure audit
  integration/
    test_ingestion.py       all three sources, drift, missing/empty/malformed, duplicate batch
    test_pipeline.py        full pipeline, quality consistency, CDC terminal states, SCD2 demo,
                            reconciliation, dashboard prerequisites, idempotent rerun, gate block,
                            missing file degradation
    test_dashboard.py       sections, real metrics, self-contained HTML, regeneration
  failure/
    test_failures.py        invalid config, env overrides/defaults, rollback, atomic ingestion,
                            reset safety
```

## Test design

* **Fresh database per test** (`con` fixture) except read-only tests that share one
  session-scoped pipeline execution (`demo_project`, 60 records per source).
* **Deterministic data** - fixed seed; no network, no external services.
* **Real database** - no mocking of DuckDB; tests assert actual stored rows.
* **Failure tests assert behaviour, not just exceptions** - e.g. a CDC apply failure must leave
  the silver row unchanged and the event `PENDING`.
* **Idempotency tests** run the same batch or the whole pipeline twice and compare row counts,
  event counts and SCD2 versions.
* Assertions were not weakened to make tests pass; underlying bugs (empty `executemany`,
  reconciliation key collapse, unstable master ids, phone ambiguity, generator index
  collisions) were fixed.

## Coverage

Latest local run: **85% overall**, with 96-100% on core modules (`cdc`, `quality`,
`reconciliation`, `scd2`, `identity`, `generator`, `ingestion`, `customer360`). CLI, logging
setup and reporting are exercised manually rather than by pytest, which lowers the total.

## Adding tests

Use `load_batch` / `silver_row` from `tests/helpers.py` to set up state, then call the module
under test with the `con` and `settings` fixtures. For pipeline-level scenarios build a small
`Settings` pointing at `tmp_path` (see `small_settings` in `tests/integration/test_pipeline.py`).

## Notes

* Tests do not require Snowflake, AWS, GitHub or any credentials.
* The suite takes about a minute on a modest laptop.
* `pytest -m "not slow"` is supported through the `slow` marker if you add slow tests.
