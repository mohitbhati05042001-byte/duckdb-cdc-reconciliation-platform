# Mode B - Snowflake Deployment Package (optional)

This folder contains a genuine Snowflake implementation of the platform. It is
**optional**: the local project runs fully on DuckDB with no account, login,
credentials or internet access.

> **Status: SQL scripts written against official Snowflake syntax, NOT executed
> against a live Snowflake account.** No Snowflake credentials were used while
> building this project. Treat these scripts as a deployment blueprint that must
> be reviewed and tested in your own account.

## What is implemented

| File | Contents |
| --- | --- |
| `01_create_database.sql` | Database `DQ_PLATFORM`, low-cost warehouse recommendation (commented out) |
| `02_create_schemas.sql` | `RAW`, `STAGING`, `CORE`, `MART`, `QUALITY`, `QUARANTINE`, `AUDIT` |
| `03_create_tables.sql` | Raw feeds, core customer/SCD2 tables, quality, quarantine, audit, mart tables + identity/canonical views |
| `04_create_streams.sql` | Three genuine Snowflake Streams (`APPEND_ONLY = FALSE`) |
| `05_create_tasks.sql` | Task graph (root schedule + `WHEN SYSTEM$STREAM_HAS_DATA(...)`, child tasks via `AFTER`) |
| `06_cdc_processing.sql` | Manual/replay MERGE logic for INSERT / UPDATE / DELETE stream rows |
| `07_scd_type2.sql` | SCD2 procedure with history, idempotent `record_hash`, delete tombstones |
| `08_data_quality.sql` | Rule results, quality summary, gate and quarantine procedure |
| `09_reconciliation.sql` | Source vs target reconciliation procedure |
| `10_analytics_views.sql` | Customer 360, quality, reconciliation, SCD2 and source-health views |

## Deployment

1. Have an authenticated Snowflake account and a role allowed to create
   databases, warehouses, schemas, tables, streams and tasks (e.g. `SYSADMIN`).
2. Review every script - nothing here is destructive, all objects use
   `IF NOT EXISTS` / `CREATE OR REPLACE` on views and procedures.
3. Run `01` .. `10` in order in a Snowflake worksheet (Snowsight) or SnowSQL.
4. Create the warehouse if you have not already (see below), then resume the
   tasks (commands are at the bottom of `05_create_tasks.sql`).
5. Load source data into `RAW.CRM`, `RAW.BILLING`, `RAW.SUPPORT` (for example
   with `PUT` + `COPY INTO` from the generated CSVs, or `INSERT` statements).

### Low-cost warehouse recommendation

```sql
CREATE WAREHOUSE IF NOT EXISTS DQ_PLATFORM_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
         AUTO_SUSPEND = 60
         AUTO_RESUME = TRUE
         INITIALLY_SUSPENDED = TRUE;
```

An X-SMALL warehouse with 60-second auto-suspend is more than enough for this
demo workload. Credits are only consumed while the warehouse is running. The
tasks run every 5 minutes only when a stream has data, so keep the schedule
or suspend the root task when you are not demonstrating the project.

### Loading the generated CSVs (example)

```sql
CREATE FILE FORMAT IF NOT EXISTS RAW.CSV_FORMAT
    TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1
    EMPTY_FIELD_AS_NULL = TRUE TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS';

-- from SnowSQL on your machine:
-- PUT file://C:\path\to\data\raw\b001_initial\crm.csv @DQ_PLATFORM.RAW.%CRM;
COPY INTO RAW.CRM (crm_customer_id, first_name, last_name, email, phone, city, country,
                   customer_status, created_at, updated_at)
FROM @DQ_PLATFORM.RAW.%CRM FILE_FORMAT = RAW.CSV_FORMAT
ON_ERROR = 'CONTINUE';
```

## Local CDC vs Snowflake Streams

| | Local (DuckDB) | Snowflake (Mode B) |
| --- | --- | --- |
| Mechanism | Python diffs consecutive full snapshots | Native Streams backed by table versioning |
| Event storage | `silver.cdc_events` table with previous/current values | Stream rows with `METADATA$ACTION`, `METADATA$ISUPDATE`, `METADATA$ROW_ID` |
| UPDATE representation | One `UPDATE` event | DELETE row + INSERT row (both `ISUPDATE = TRUE`) |
| DELETE | Explicit `DELETE` event | `DELETE` row with `ISUPDATE = FALSE` |
| Processing | Python + DuckDB transaction, idempotent event ids | MERGE inside a task, stream offset advances on consumption |
| Tested here | Yes, 127 automated tests | **No - requires an authenticated account** |

## Notes and limitations

- Tasks are created suspended, by design. Nothing runs until you resume them.
- Snowflake validates task bodies when they run; review statements first.
- No credentials, private keys or connection profiles are stored in this
  repository.
- The scripts assume the warehouse `DQ_PLATFORM_WH`; rename it consistently if
  you prefer another name.
- Use `SHOW TASKS` / `SELECT * FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY())` to
  monitor runs and `SHOW STREAMS` to check for stale streams.
