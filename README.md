# Multi-Source Data Quality & CDC Reconciliation Platform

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

## Architecture

```
 CRM CSV        Billing CSV      Support CSV        (deterministic synthetic snapshots)
    |               |                |
    +---------------+----------------+
                    v
            PYTHON INGESTION           idempotent, schema validation, audit
                    v
            BRONZE (DuckDB)            raw VARCHAR snapshots + _raw_row JSON
                    v
            DATA QUALITY ENGINE        18 rules, CRITICAL/WARNING/INFO, quality score
              /              \
             v                v
       SILVER            QUARANTINE        bad records retained with reasons
             v
       CDC PROCESSING                 snapshot diff -> INSERT/UPDATE/DELETE events
             v
       IDENTITY RESOLUTION            email -> CRM reference -> unique phone
             v
       RECONCILIATION                 counts, PK sets, fields, duplicates, aggregates, schema
             v
       SCD TYPE 2                     versioned customer dimension, idempotent hashes
             v
       GOLD CUSTOMER 360              unified customer mart
             v
       AUDIT & OBSERVABILITY          pipeline/stage/ingestion/quality/CDC/SCD2 audit
             v
       LOCAL HTML DASHBOARD           self-contained, no CDN, no login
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

## Local vs cloud

| | Local (default) | Snowflake (optional) |
| --- | --- | --- |
| Engine | DuckDB file database | Snowflake account |
| CDC | Snapshot diff in Python/SQL | Native Streams + Tasks |
| Credentials | None | Account authentication required |
| Tested here | Yes (127 tests) | **No** - SQL only, not live-verified |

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

---

Project layout:

```
START_HERE.bat            one-click demo
config/settings.toml      configurable seed, size, memory, thresholds
src/dq_platform/          Python package (generator, ingestion, quality, identity,
                          reconciliation, cdc, scd2, customer360, audit, dashboard,
                          pipeline, reporting, cli) + SQL schema
scripts/                  PowerShell automation
snowflake/                Mode B SQL package (10 scripts + README)
docs/                     architecture, dictionary, rules, guides
tests/                    127 pytest tests
data/                     generated data, DuckDB database, reports (gitignored)
dashboard/                generated HTML dashboard
```
