# Multi-Source Data Quality & CDC Reconciliation Platform

[![CI](https://github.com/mohitbhati05042001-byte/duckdb-cdc-reconciliation-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/mohitbhati05042001-byte/duckdb-cdc-reconciliation-platform/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A complete, locally runnable data engineering portfolio project that ingests customer data
from three independent source systems (CRM, Billing, Customer Support), validates it against
18 data quality rules, quarantines unsafe records, resolves customer identities, reconciles
source and target, processes change data capture batches, maintains an SCD Type 2 history
and publishes a unified Customer 360 dataset plus a self-contained HTML dashboard.

Everything runs locally with **DuckDB** - no Snowflake account, AWS account, API key, login,
download or manual setup is required. A genuine **Snowflake deployment package** (Streams,
Tasks, MERGE, SCD2, quality and reconciliation SQL) is included as optional Mode B.

**GitHub description:**
`Multi-source customer data quality, CDC, reconciliation and SCD Type 2 platform built with Python, SQL and DuckDB, with an optional Snowflake deployment package.`

**Suggested topics:** `data-engineering` `data-quality` `cdc` `scd2` `duckdb` `snowflake`
`python` `sql` `reconciliation` `data-pipeline` `pytest` `portfolio-project`

---

## Business problem

A company receives customer information from three systems that disagree with each other:
duplicate customers, missing or invalid emails, inconsistent phone formats, negative billing
amounts, orphan references, schema drift, deleted records and stale attributes. Analysts
cannot trust the resulting customer list and nobody knows which source is right.

This platform makes the data **clean, reliable and traceable**:

* bad records are isolated (never silently deleted),
* the same customer is unified across systems,
* every source-to-target difference is measured,
* every change is captured and historical values are preserved,
* every pipeline action is audited.

## Technical objectives

1. Ingest three heterogeneous customer sources idempotently and preserve the raw payload.
2. Detect, classify, score and quarantine data quality defects instead of dropping records.
3. Resolve the same customer across systems deterministically and traceably.
4. Prove source-to-target correctness with reconciliation (counts, keys, fields, aggregates, schema).
5. Capture INSERT/UPDATE/DELETE changes and apply them safely and repeatably.
6. Preserve full customer history with SCD Type 2 while keeping exactly one current version.
7. Publish a unified Customer 360 mart and an observability dashboard.
8. Demonstrate genuine Snowflake concepts (Streams, Tasks, MERGE) without requiring an account.
9. Prove all of the above with automated tests, including idempotency and failure scenarios.

## Disclosures

To keep the documentation accurate:

* All customer data is **synthetic** and generated locally with a fixed seed.
* The local CDC implementation is **snapshot-based** (diffing full source snapshots), not a
  database transaction log.
* The Snowflake package uses **genuine Snowflake Streams and Tasks** SQL, but it has been
  **syntax-reviewed against official documentation and NOT live-executed**.
* **Live Snowflake connectivity has not been tested** - it requires an authenticated account.
* The dashboard is a **statically generated snapshot** refreshed by re-running the pipeline.
* No production deployment or real-world benchmark is claimed.

## Architecture

Mermaid view (renders on GitHub):

```mermaid
flowchart TD
    A[CRM CSV] --> D[Python ingestion<br/>idempotent + schema drift audit]
    B[Billing CSV] --> D
    C[Support CSV] --> D
    D --> E[BRONZE<br/>raw VARCHAR + _raw_row JSON]
    E --> F[Data quality engine<br/>18 rules / severity / score]
    F -->|clean or warning| G[SILVER<br/>current trusted state]
    F -->|critical| H[QUARANTINE<br/>raw record retained]
    G --> I[CDC processing<br/>snapshot diff to INSERT/UPDATE/DELETE]
    I --> J[Identity resolution<br/>email → CRM ref → unique phone]
    J --> K[Reconciliation<br/>counts, keys, fields, duplicates, aggregates, schema]
    K --> L[SCD Type 2<br/>versioned customer dimension]
    L --> M[GOLD Customer 360]
    M --> N[Audit & observability]
    N --> O[Self-contained HTML dashboard]
```

The same flow in text:

```
sources -> ingestion -> bronze -> quality (+ quarantine) -> silver -> CDC
        -> identity -> reconciliation -> SCD2 -> gold -> audit -> dashboard
```

## Technology stack

| Layer | Technology |
| --- | --- |
| Language | Python 3.13 (3.10+ supported) |
| Analytical database | DuckDB 2.0 (local, file-based) |
| Processing | Python standard library + SQL (no pandas/Spark/Airflow) |
| Cloud blueprint | Snowflake SQL (Streams, Tasks, MERGE, Snowflake Scripting) |
| Testing | pytest + pytest-cov |
| UI | Generated HTML/CSS/vanilla JavaScript |
| VCS | Git |

### Python components

| Module (`src/dq_platform`) | Purpose |
| --- | --- |
| `config.py` | Settings, source schemas, environment overrides |
| `db.py` | DuckDB connection, resource limits, transactions, schema bootstrap |
| `generator.py` | Deterministic synthetic data and five CDC batches |
| `ingestion.py` | Idempotent CSV ingestion, schema drift detection, ingestion audit |
| `quality.py` | Rule registry, 18 checks, scoring, quarantine, quality gate |
| `identity.py` | Union-find identity resolution and mapping history |
| `reconciliation.py` | Source-to-target measurement and row-level evidence |
| `cdc.py` | Snapshot diff, event log, transactional apply |
| `scd2.py` | SCD Type 2 versioning, tombstones, invariants |
| `customer360.py` | Gold unified customer mart |
| `audit.py` | Pipeline/stage/failure audit and structured logging |
| `dashboard.py` | Self-contained HTML dashboard |
| `pipeline.py` | Orchestration, reset safety, run summary |
| `reporting.py` | Final verification report |
| `cli.py` | Cross-platform command line (`python -m dq_platform.cli`) |

### SQL scripts and their purposes

Local SQL lives in `src/dq_platform/sql/local_schema.sql` (all DuckDB schemas, tables and views).
The optional Snowflake package contains:

| Script | Purpose |
| --- | --- |
| `snowflake/01_create_database.sql` | Database + low-cost warehouse recommendation |
| `snowflake/02_create_schemas.sql` | RAW, STAGING, CORE, MART, QUALITY, QUARANTINE, AUDIT |
| `snowflake/03_create_tables.sql` | Tables and identity/canonical helper views |
| `snowflake/04_create_streams.sql` | Genuine Snowflake Streams |
| `snowflake/05_create_tasks.sql` | Task graph (schedule, `WHEN` stream has data, `AFTER` chain) |
| `snowflake/06_cdc_processing.sql` | MERGE CDC for stream INSERT/UPDATE/DELETE rows |
| `snowflake/07_scd_type2.sql` | SCD2 procedure with tombstones |
| `snowflake/08_data_quality.sql` | Quality rules, summary, gate, quarantine procedure |
| `snowflake/09_reconciliation.sql` | Source vs target reconciliation procedure |
| `snowflake/10_analytics_views.sql` | Customer 360, quality, reconciliation, SCD2, source-health views |

## Source systems

| System | Key columns | Business meaning |
| --- | --- | --- |
| CRM | `crm_customer_id`, name, email, phone, city, country, status, timestamps | Master customer contact data |
| Billing | `billing_customer_id`, `crm_reference_id`, name, contact, invoices, paid, outstanding | Financial view |
| Support | `support_customer_id`, name, email, tickets, satisfaction | Service view |

## Synthetic data

All customer data is **synthetic** and generated with a fixed random seed (default `42`).
Nothing is downloaded. The default dataset is ~1,000 records per source per batch, five batches
(initial, inserts, updates, deletes, invalid data + schema drift). The same seed always produces
byte-identical CSV files. Sizes are configurable (`DQ_RECORDS_PER_SOURCE`, `--size`).

Intentional defects include duplicate rows/IDs, missing and invalid emails, capitalization and
whitespace inconsistencies, invalid phones, missing timestamps, invalid numerics, negative
billing amounts, orphan CRM references, missing source records, conflicting names, and an
unexpected `loyalty_tier` column in batch 5.

## Local pipeline

1. **Ingestion** - validates headers, hashes files, refuses to reload a changed batch, writes
   raw text rows + a `_raw_row` JSON copy (so drifted columns are never lost), and records every
   attempt in `bronze.ingestion_batches` inside one transaction.
2. **Quality** - 18 reusable rules with severity; failures are stored per record; critical
   records are copied to `quarantine.records`; each source gets a quality score.
3. **CDC** - consecutive snapshots are diffed into deterministic events (event id = hash), then
   applied to `silver.customers` in a transaction together with their processed status.
4. **Identity resolution** - deterministic union-find: normalized email, verified CRM reference,
   unique phone; names never merge records; master IDs are stable across runs.
5. **Reconciliation** - per source and batch: counts, primary keys, missing/unexpected rows,
   field-level comparison, duplicates, aggregates and schema drift.
6. **SCD Type 2** - record-hash based versioning with exactly one current version per master,
   delete tombstones and no duplicate versions on reruns.
7. **Customer 360** - gold mart with source precedence `CRM > BILLING > SUPPORT` for contact
   fields, plus billing and support metrics.
8. **Audit & dashboard** - every stage is timed and recorded; the dashboard is rendered from
   real database queries.

### DuckDB implementation

DuckDB is an embedded analytical database, so the whole platform runs in one Python process
with a persistent file (`data/db/customer360.duckdb`):

* schemas `bronze`, `quality`, `quarantine`, `silver`, `gold`, `reconciliation`, `audit`;
* CSV files are read in Python and loaded into text columns with a JSON copy of the raw row;
* set-based SQL handles joins, windows, aggregations, reconciliation and gold views;
* transactions guard ingestion, CDC application, SCD2 versioning and mart rebuilds;
* the connection is limited to `memory_limit = 1GB` and 4 threads by default;
* no server, Docker container or background service is required.

## Quality framework

* **CRITICAL** - record cannot be published: quarantined (never deleted), downstream CDC event
  rejected. Examples: duplicate primary key, missing ID, negative amount, invalid numeric.
* **WARNING** - published but flagged: invalid email/phone, orphan reference, missing timestamp.
* **INFORMATIONAL** - logged only: whitespace, capitalization, missing cross-source record.

Score formula (per source and batch):

```
record_penalty = max penalty of failed rules on that record
                 (CRITICAL 1.0, WARNING 0.5, INFORMATIONAL 0.25)
quality_score  = 100 * (1 - sum(record_penalty) / total_records)
```

A batch gate blocks publishing when the critical record ratio exceeds 50% (configurable).

## Identity resolution

1. Exact normalized email.
2. Verified CRM reference id (`billing.crm_reference_id = crm.crm_customer_id`).
3. Exact normalized phone when it maps to exactly one cluster.
4. Otherwise `UNMATCHED`; phone collisions across established clusters are `AMBIGUOUS`.

Master ids are `MC-<sha1(anchor)[:12]>`, and existing mappings are reused so an email change does
not fork a customer's history.

## Reconciliation

Record counts, primary-key sets (missing/unexpected), field-level normalized comparison,
duplicate detection, aggregate totals (billing outstanding amount) and schema reconciliation.
Quarantined source records are reported as *explained* differences, not hidden. Status is
`PASSED`, `WARNING` (only explained differences) or `FAILED`.

## CDC

Local mode uses **snapshot-based CDC**: each batch is a full source snapshot; the engine diffs
it against the previous snapshot, stores INSERT/UPDATE/DELETE events with previous and current
values, and applies valid events transactionally. Snowflake mode uses **genuine Streams**
(table-versioning based) with `METADATA$ACTION` / `METADATA$ISUPDATE` and MERGE in Tasks. The two
mechanisms are deliberately kept separate and documented in `docs/cdc_explanation.md`.

## SCD Type 2

`gold.customer_scd2` keeps every version with `valid_from`, `valid_to`, `is_current`,
`record_hash` and `is_deleted`. Changes expire the current row and insert a new one; repeated
runs create nothing; deleting all source records creates a tombstone; a returning customer gets
a new active version. The demo customer `CRM-000008` changes email and city in batch 3 and both
versions remain queryable.

The local implementation uses a Python/SQL change-wise comparison and version inserts. The
Snowflake package implements the same pattern with **MERGE CDC** into `CORE.CUSTOMER` and a
MERGE (expire) + INSERT (new version) procedure for SCD2, with record hashes making it
idempotent.

## Streams and Tasks (Snowflake Mode B)

A Snowflake **Stream** tracks table changes using table versioning and exposes
`METADATA$ACTION`, `METADATA$ISUPDATE` and `METADATA$ROW_ID`: an UPDATE appears as a DELETE row
plus an INSERT row (both `ISUPDATE = TRUE`), while a physical DELETE has `ISUPDATE = FALSE`.
A Snowflake **Task** runs SQL on a schedule (`SCHEDULE = '5 MINUTE'`) or after another task
(`AFTER`), forming a DAG. The package conditionally runs only when a stream has data:

```sql
CREATE TASK STAGING.TASK_CDC_CRM
  WAREHOUSE = DQ_PLATFORM_WH
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('RAW.CRM_STREAM')
AS
  MERGE INTO CORE.CUSTOMER t USING (SELECT * FROM RAW.CRM_STREAM) s ...
```

Tasks are created suspended; nothing runs until an operator resumes them. This is documented in
`snowflake/README.md` and `docs/cdc_explanation.md`.

## Audit & observability

`audit.pipeline_runs`, `audit.pipeline_stage_runs`, `audit.failed_executions`,
`bronze.ingestion_batches`, `quality.dq_summary`, `silver.cdc_audit`,
`reconciliation.summary`, `gold.scd2_audit` and unified `audit.v_*` views.
Structured JSON logging goes to `logs/pipeline.log`.

## Dashboard

`dashboard/index.html` is generated after every run: pipeline health, ingested records, quality
score, valid vs invalid, duplicates, reconciliation status, missing records, schema drift, CDC
insert/update/delete, SCD2 history, source health and execution history. It is fully
self-contained (no CDN) and refreshable. Open it with:

```powershell
.\.venv\Scripts\python.exe -m dq_platform.cli dashboard --open
```

## Installation and execution

### Prerequisites

* Windows 10/11 (the one-click scripts are PowerShell-based) or any OS for the Python CLI.
* Python 3.10+ **or** [uv](https://docs.astral.sh/uv/) (the scripts prefer `uv` when present).
* ~150 MB free disk for the virtual environment and generated data.
* Internet access only for the first dependency installation; afterwards everything is offline.
* No database server, Docker, Snowflake account or credentials.

### One click (Windows)

Double-click **`START_HERE.bat`**. It bootstraps the environment, generates data if missing,
runs the pipeline, runs the tests, prints the verification report and opens the dashboard.
It is **not destructive**: existing history is preserved. For an explicit clean rebuild:

```powershell
.\START_HERE.bat -Reset      # asks you to type RESET to confirm
```

### Cross-platform CLI

```powershell
# create an environment with your own Python 3.10+ / uv:
uv venv .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
uv pip install --python .venv\Scripts\python.exe -e . --no-deps

python -m dq_platform.cli generate-data      # deterministic synthetic data
python -m dq_platform.cli init               # create DuckDB schema
python -m dq_platform.cli run                # full pipeline (incremental)
python -m dq_platform.cli run --reset --yes  # explicit clean rebuild
python -m dq_platform.cli dashboard --open   # regenerate/open the dashboard
python -m dq_platform.cli report             # final verification report
python -m dq_platform.cli status             # latest run summary
python -m dq_platform.cli reset --yes        # delete ONLY project-generated state
```

Helper scripts: `scripts/bootstrap.ps1`, `scripts/run_pipeline.ps1`,
`scripts/run_tests.ps1`, `scripts/run_full_demo.ps1`.

## Expected outputs

After a successful run:

| Artifact | Location |
| --- | --- |
| DuckDB database with all layers | `data/db/customer360.duckdb` |
| Deterministic source snapshots + manifest | `data/raw/<batch>/<source>.csv`, `data/raw/manifest.json` |
| Latest run summary (JSON) | `data/reports/latest_run.json` |
| Final verification report | `data/reports/final_verification_report.md` |
| Test + coverage artifacts | `data/reports/junit.xml`, `data/reports/coverage.xml` |
| Dashboard (offline) | `dashboard/index.html`, `dashboard/dashboard_data.json` |
| Structured logs | `logs/pipeline.log` |

Console summary includes the run status, ingested records, quality score, valid/invalid counts,
reconciliation status, CDC event counts, SCD2 versions and Customer 360 row count.

## Testing

```powershell
.\scripts\run_tests.ps1
# or
.\.venv\Scripts\python.exe -m pytest -q --cov=dq_platform
```

127 tests cover unit, integration, failure and idempotency scenarios. Coverage artifacts are
written to `data/reports/coverage.xml` and `data/reports/junit.xml`.

## Snowflake deployment package (Mode B)

See `snowflake/README.md` and `docs/snowflake_deployment.md`. Ten SQL scripts implement
database/schemas/tables, genuine Streams, Tasks, MERGE-based CDC, SCD2, quality, reconciliation
and analytics views. **They have not been executed against a live Snowflake account** - doing so
requires an authenticated account, which this project intentionally never asks for. The local
project is complete without Mode B.

**Integration requirements for Mode B:** an authenticated Snowflake account; a role that can
create databases, schemas, tables, streams, tasks and procedures (e.g. `SYSADMIN`); a warehouse
(X-SMALL with 60-second auto-suspend is recommended); and a way to load the generated CSVs into
the RAW tables (SnowSQL `PUT` + `COPY INTO`, or INSERT statements). No credentials are stored in
this repository.

## Local vs cloud

| | Local (default) | Snowflake (optional) |
| --- | --- | --- |
| Engine | DuckDB file database | Snowflake account |
| CDC | Snapshot diff in Python/SQL | Native Streams + Tasks |
| Credentials | None | Account authentication required |
| Tested here | Yes (127 tests) | **No** - SQL only, not live-verified |

## Future enhancements

* Live Snowflake deployment test in an account (validate Streams/Tasks end to end).
* Log-based CDC for the local engine (e.g. reading a source change log instead of snapshots).
* dbt models on top of the DuckDB/Snowflake layers for lineage and documentation.
* Fuzzy/probabilistic identity matching with confidence scores and a stewardship review queue.
* Incremental SCD2 processing with event-level timestamps instead of batch-level versions.
* Dashboard served from a small local HTTP API so it can refresh data without a pipeline rerun.
* GitHub Actions CI (a workflow is included for tests; Snowflake integration is intentionally
  not tested there).

## Limitations

* Synthetic data only; no real customer data is used.
* Local CDC is snapshot-based, not a database transaction log.
* Snowflake scripts are syntax-reviewed but not live-tested.
* Identity resolution is deterministic and conservative; ambiguous records are reported rather
  than guessed.
* SCD2 collapses multiple changes of one customer inside a single batch into one version.
* Dashboard is a static generated snapshot (refresh by reloading after a new run).

## Troubleshooting

See `docs/troubleshooting.md` for Python detection, PowerShell execution policy, locked database
files, failed dependencies and reset instructions.

## License

Released under the [MIT License](LICENSE).

Contributions are welcome - see [CONTRIBUTING.md](CONTRIBUTING.md).

---

Project layout:

```
START_HERE.bat              one-click demo (non-destructive)
pyproject.toml              package metadata, pytest/coverage config
requirements.txt            pinned local dependencies
config/settings.toml        seed, dataset size, memory limit, thresholds
src/dq_platform/
  __init__.py __main__.py
  config.py db.py           settings, DuckDB connection/transactions
  generator.py              deterministic synthetic data + CDC batches
  ingestion.py              idempotent CSV ingestion + schema drift audit
  quality.py                rule registry, scoring, quarantine, gate
  identity.py               cross-source identity resolution
  reconciliation.py         source-to-target reconciliation
  cdc.py                    event derivation and transactional apply
  scd2.py                   SCD Type 2 dimension
  customer360.py            unified gold mart
  audit.py                  pipeline/stage/failure audit
  dashboard.py              self-contained HTML dashboard
  pipeline.py               orchestration and run summary
  reporting.py              final verification report
  cli.py                    command line interface
  sql/local_schema.sql      complete DuckDB schema
scripts/                    bootstrap / pipeline / tests / full demo (PowerShell)
snowflake/                  Mode B: 10 SQL scripts + deployment README
docs/                       architecture, data dictionary, quality rules,
                            reconciliation, CDC, SCD2, Snowflake, testing,
                            troubleshooting, interview guide, verification report
tests/                      unit/, integration/, failure/ (127 pytest tests)
data/                       generated raw data, DuckDB database, reports (gitignored)
dashboard/                  generated HTML dashboard (gitignored)
logs/                       structured pipeline logs (gitignored)
.github/workflows/ci.yml    GitHub Actions: run the test suite
```
