# Final Verification Report

Generated: 2026-12-13T02:10:21

> Every number below comes from an actual local execution, the DuckDB database,
> or the pytest/coverage artifacts. Nothing is fabricated.

## Environment

- Detected OS: Windows 11 (10.0.26300)
- Python: 3.13.16
- CPU threads: 12
- RAM: total 7.42 GB / available 2.12 GB
- Selected architecture: DuckDB 2.0.1 (local mode A) (memory limit 1GB, threads 4)

## Data

- CRM records ingested: 5,111
- Billing records ingested: 4,956
- Support records ingested: 4,970
- Total ingested: 15,037 across 5 batches

## Data Quality

- Valid records: 14,985
- Invalid records (critical): 52
- Warning records: 118
- Quarantined records: 52
- Duplicate primary-key findings: 16
- Average quality score: 93.86 / 100
- Batches blocked by the quality gate: 0

## Reconciliation

- Source count: 14,968
- Target count: 14,971
- Matched: 14,968
- Missing: 0
- Unexpected: 0
- Mismatched: 0
- Explained by quarantine: 20
- Statuses: {'WARNING': 11, 'PASSED': 4}
- Final reconciliation status: **WARNING**

## CDC

- Insert events: 3,037
- Update events: 80
- Delete events: 38
- Successfully applied: 3,140
- Rejected (quarantined data): 15
- Pending: 0
- Failed: 0

## SCD Type 2

- Total versions: 1,081
- Current records: 1,043
- Historical versions: 38
- Versions created: 1,081
- Changed records (expired versions): 38
- Delete tombstones (current): 12
- Invariant violations: 0

## Testing

- Tests executed: 127
- Passed: 127
- Failed/errors: 0
- Skipped: 0
- Duration: 58.62 s
- Coverage: 85.3

## Performance

- Local pipeline execution time: 80.04 s
- Approximate database size: 22.01 MB
- Memory: {'total_gb': 7.42, 'available_gb': 2.12}

## Snowflake Deployment Package

- SQL scripts generated: 10 (01_create_database.sql, 02_create_schemas.sql, 03_create_tables.sql, 04_create_streams.sql, 05_create_tasks.sql, 06_cdc_processing.sql, 07_scd_type2.sql, 08_data_quality.sql, 09_reconciliation.sql, 10_analytics_views.sql)
- Features implemented: database/schemas/tables, Streams, Tasks, MERGE-based CDC,
  SCD Type 2, data quality, reconciliation, analytics views.
- **Live Snowflake connectivity: NOT TESTED** - it requires an authenticated Snowflake
  account. Mode B is optional and is not required for the local project.
- Unverified cloud functionality: all Snowflake SQL has been written against official
  Snowflake syntax but has not been executed against a live account.

## Git

- Repository initialized: True
- Branch: master
- Uncommitted files: 0
- Last commit: 3b0e8af Initial commit: multi-source data quality, CDC and reconciliation platform
- Excluded from git: .venv/, data/db/, data/raw/, data/reports/, dashboard output, logs/, credentials.

## Final Status

- Pipeline status: **SUCCESS**
- Completed functionality: local end-to-end pipeline, quality/quarantine, identity,
  reconciliation, CDC, SCD2, Customer 360, audit, dashboard, Snowflake SQL package,
  automated tests.
- Known limitations: Snowflake scripts are not live-tested; synthetic data only;
  local CDC is snapshot-based rather than log-based.
- Remaining blockers: none for local mode. Snowflake deployment requires an account.

## Rerun Commands

```powershell
.\.venv\Scripts\python.exe -m dq_platform.cli run            # incremental run
.\.venv\Scripts\python.exe -m dq_platform.cli run --reset --yes  # explicit clean rebuild
.\.venv\Scripts\python.exe -m dq_platform.cli dashboard --open
.\.venv\Scripts\python.exe -m pytest -q
```
