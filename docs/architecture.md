# Architecture

## Goal

Turn three inconsistent customer source systems into one trustworthy, traceable customer
dataset while proving - with audits and tests - that nothing was silently lost.

## Layered design (DuckDB local mode)

| Layer | Schema | Objects | Responsibility |
| --- | --- | --- | --- |
| Landing | `bronze` | `crm`, `billing`, `support`, `ingestion_batches`, `schema_drift` | Preserve exactly what the source sent (all text + `_raw_row` JSON) |
| Quality | `quality` | rule registry/results, record failures, summaries, gates | Evaluate, score, classify |
| Isolation | `quarantine` | `records` | Keep every critically invalid record with reasons |
| Cleansed | `silver` | `customers`, `identity_*`, `cdc_events`, `cdc_audit` | Current trusted state, identity map, change log |
| History | `gold` | `customer_scd2`, `scd2_audit`, `customer_360` | Versioned dimension and unified mart |
| Measurement | `reconciliation` | `summary`, `row_results` | Source-to-target evidence |
| Observability | `audit` | `pipeline_runs`, `pipeline_stage_runs`, `failed_executions`, `v_*` views | Execution history |

## Module map (`src/dq_platform`)

| Module | Responsibility |
| --- | --- |
| `config.py` | Settings, source schemas, env overrides |
| `db.py` | DuckDB connection, transactions, schema bootstrap |
| `generator.py` | Deterministic synthetic data + five CDC batches |
| `ingestion.py` | Idempotent CSV loading, schema drift, ingestion audit |
| `quality.py` | Rule registry, 18 checks, scoring, quarantine, gate |
| `identity.py` | Deterministic union-find identity resolution |
| `reconciliation.py` | Source vs target measurement |
| `cdc.py` | Snapshot diff, event log, transactional apply |
| `scd2.py` | SCD Type 2 versioning and invariants |
| `customer360.py` | Gold mart with source precedence |
| `audit.py` | Pipeline/stage/failure audit and structured logging |
| `dashboard.py` | Self-contained HTML report |
| `pipeline.py` | Orchestration, reset safety, run summary |
| `reporting.py` | Final verification report |
| `cli.py` | Cross-platform command line |

## Data flow

```
data/raw/<batch>/<source>.csv
   -> ingest_source()            bronze.<source> + ingestion_batches + schema_drift
   -> run_quality()              dq_rule_results / dq_record_failures / dq_summary / gate
                                 + quarantine.records (critical only)
   -> process_batch()            snapshot diff -> cdc_events -> silver.customers
   -> resolve_identities()       identity_map / history / ambiguous / unmatched
   -> reconcile_source()         reconciliation.summary / row_results
   -> process_scd2()             gold.customer_scd2 + scd2_audit
   -> build_customer_360()       gold.customer_360
   -> generate_dashboard()       dashboard/index.html
```

Each batch goes through the whole chain before the next batch is processed, so the target
state at reconciliation time is the state that batch produced. Reconciliation results are
stored per batch and reused on reruns to keep measurements stable.

## Key design decisions

* **Everything raw is preserved.** Bronze columns are text; the complete original row is kept
  as JSON, so schema-drifted columns survive.
* **Bad data is never deleted.** Critical records are copied to quarantine with the rule ids and
  raw payload; warning records are published but flagged.
* **CDC is applied only for valid records.** A quarantined UPDATE is stored as a REJECTED event
  and leaves the last good silver value untouched.
* **Idempotency everywhere:** ingestion is keyed by `(batch, source)` and file hash; CDC event
  ids are content hashes; SCD2 uses `record_hash`; reconciliation uses deterministic results.
* **Transactions:** ingestion, event application + status, SCD2 versioning and gold rebuilds
  run in explicit transactions.
* **Determinism:** seeded generation, stable sorting, hash-based ids.
* **Stable master ids:** an existing identity mapping is reused before deriving a new master
  id, so email changes do not fork history.
* **Source precedence for the unified customer:** CRM wins for contact/status fields, Billing
  supplies financial fields, Support supplies service fields. A field is only taken from the
  highest-precedence source that actually has a non-empty value.
* **Low resource use:** ~1000 records/source/batch, DuckDB with a 1 GB memory limit and 4
  threads, no pandas, no orchestration framework.

## Local vs Snowflake modes

Mode A (default) is fully implemented and tested locally with DuckDB. Mode B is a separate
SQL package under `snowflake/` using genuine Snowflake Streams, Tasks, MERGE and Snowflake
Scripting. It is not executed by the local pipeline and has not been run against a live
account. DuckDB execution is never presented as Snowflake execution.
