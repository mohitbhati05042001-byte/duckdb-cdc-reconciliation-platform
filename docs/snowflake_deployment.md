# Snowflake Deployment (Mode B)

## Status

The Snowflake package is **implemented as SQL but not live-tested**. Doing so requires an
authenticated Snowflake account and credentials; this project intentionally requires neither
and never asks for them. Everything reported as tested was tested locally with DuckDB.

## Package contents

```
snowflake/
  01_create_database.sql      database + low-cost warehouse recommendation
  02_create_schemas.sql       RAW, STAGING, CORE, MART, QUALITY, QUARANTINE, AUDIT
  03_create_tables.sql        all tables + identity/canonical helper views
  04_create_streams.sql       genuine Snowflake Streams
  05_create_tasks.sql         task graph (root schedule + WHEN stream has data)
  06_cdc_processing.sql       manual MERGE logic for stream rows
  07_scd_type2.sql            SCD2 procedure with tombstones
  08_data_quality.sql         quality procedure (rules, summary, quarantine)
  09_reconciliation.sql       reconciliation procedure
  10_analytics_views.sql      Customer 360 / quality / recon / SCD2 views
  README.md                   deployment guide
```

## How the Snowflake version works

* **Streams** (`RAW.*_STREAM`) track changes on the landing tables using table versioning.
  An UPDATE is represented by a DELETE row and an INSERT row with `METADATA$ISUPDATE = TRUE`;
  a physical DELETE has `METADATA$ISUPDATE = FALSE`.
* **Tasks** are created suspended. The root task runs every 5 minutes only when one of the
  streams has data; child tasks run `AFTER` their predecessor succeeded. Task bodies are real
  SQL: MERGE for CDC, and Snowflake Scripting blocks for quality, SCD2, reconciliation and the
  Customer 360 mart.
* **MERGE** applies inserts/updates/deletes to `CORE.CUSTOMER`; soft deletes keep history.
* **SCD2** compares a `record_hash` and maintains one current version per master, with
  tombstone handling in `07_scd_type2.sql`.
* **Quality** writes `QUALITY.DQ_SUMMARY`, `QUALITY.DQ_RULE_RESULTS` and
  `QUARANTINE.RECORDS`, with the same gate concept as the local pipeline.
* **Reconciliation** compares RAW key sets with `CORE.CUSTOMER` per source.

## Deployment outline

1. Log in to your own Snowflake account (this repository contains no credentials).
2. Review the scripts, then execute `01` .. `10` in order in a worksheet.
3. Create the X-SMALL warehouse with `AUTO_SUSPEND = 60` (recommended statement is in
   `snowflake/01_create_database.sql`, commented out by default).
4. Load source CSVs into `RAW.CRM`, `RAW.BILLING`, `RAW.SUPPORT`.
5. Resume the tasks at the bottom of `05_create_tasks.sql`.
6. Monitor with `SHOW TASKS`, `SHOW STREAMS` and
   `SELECT * FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY())`.

## What is verified vs unverified

| Item | Status |
| --- | --- |
| Local DuckDB pipeline, CDC, SCD2, quality, reconciliation, dashboard | Verified by 127 automated tests |
| Snowflake Streams/Tasks/MERGE SQL syntax | Written against official Snowflake documentation, reviewed manually |
| Execution on a real Snowflake account | **Not tested** - no account/credentials available |
| Cost/credit behaviour | **Not measured** - recommendation only (X-SMALL, 60s auto-suspend) |

## Why not use the Snowflake connector locally?

`snowflake-connector-python` is listed as an optional extra (`pip install .[snowflake]`) so the
code can be extended, but the local pipeline never imports it and never attempts a connection.
No environment variables, private keys or profiles are needed.

## Difference from the local implementation

DuckDB is an embedded analytical database; Snowflake is a cloud data platform with native
streams, tasks, warehouses and role-based access control. The SQL is intentionally similar in
business logic, but the scripts are kept separate: DuckDB SQL lives in
`src/dq_platform/sql/local_schema.sql` and Python modules, Snowflake SQL lives in `snowflake/`.
