# CDC Explanation

## What CDC is

Change Data Capture (CDC) turns changes in a source system into a stream of events:
`INSERT`, `UPDATE`, `DELETE`. Downstream systems replay those events instead of reloading
everything, which keeps data fresh and auditable.

## Two implementations in this project

| | Local (DuckDB) | Snowflake (Mode B) |
| --- | --- | --- |
| Mechanism | Consecutive full-snapshot diff | Native Streams (table versioning) |
| Where events live | `silver.cdc_events` | Stream rows (`METADATA$ACTION`, `METADATA$ISUPDATE`, `METADATA$ROW_ID`) |
| UPDATE | One `UPDATE` event with previous + current values | DELETE row + INSERT row, both `ISUPDATE = TRUE` |
| DELETE | One `DELETE` event | DELETE row with `ISUPDATE = FALSE` |
| Apply | Python + DuckDB MERGE-like upsert in a transaction | Snowflake MERGE inside a Task |
| Tested locally | Yes | No (needs an authenticated account) |

A Snowflake Stream is a real, database-backed change-tracking object. The local event log is a
**simulated** CDC implementation derived from snapshot comparison - it is never described as a
Snowflake Stream.

## Local CDC internals (`src/dq_platform/cdc.py`)

The generator writes each batch as a full snapshot of all three sources. For a batch:

1. **Previous snapshot** - latest successfully ingested batch before this one, per source.
2. **Current snapshot** - this batch, deduplicated by primary key (last row wins). Rows without
   a primary key are skipped (they are quarantined by the quality engine, which is where they
   are reported).
3. **Diff** - by primary key:
   * id only in current -> `INSERT`
   * id in both with a different row hash -> `UPDATE` (previous values stored)
   * id only in previous -> `DELETE` (previous values stored)
4. **Event id** - SHA-1 of source, record id, operation, batch, previous hash and current hash.
   Deterministic, so replaying a batch can never duplicate an event (`ON CONFLICT DO NOTHING`).
5. **Apply** - events in `PENDING` state are applied in a single transaction:
   * `DELETE` -> soft-delete the silver row (`is_deleted = TRUE`);
   * `INSERT`/`UPDATE` -> if the record is quarantined, mark `REJECTED` with the reason;
     otherwise upsert the silver row with its quality status;
   * the event status and the silver change are committed together.
6. **Audit** - counts per batch/source in `silver.cdc_audit`.

If the process is interrupted after events are stored but before they are applied, they remain
`PENDING` and the next run applies them. If a failure happens during application, the
transaction rolls back both the silver change and the status, so no half-applied event exists.

## Generation of the change batches

| Batch | Content |
| --- | --- |
| `b001_initial` | Full initial data with injected quality issues |
| `b002_inserts` | 30 new customers across the sources |
| `b003_updates` | ~25 customers updated (email, city, billing, support); demo customer `CRM-000008` changes email and city |
| `b004_deletes` | 12 customers removed from every source (+ 2 support-only, 2 billing-only deletions) |
| `b005_invalid` | New invalid rows, existing rows mutated to invalid values, duplicate rows, and an extra `loyalty_tier` column |

The same seed always produces the same batches and therefore the same events.

## Event lifecycle

```
PENDING --(valid record)--> APPLIED
PENDING --(quarantined)----> REJECTED
PENDING --(interruption)----> PENDING (retried on next run)
```

`APPLIED` and `REJECTED` events are never reprocessed.

## Snowflake Streams (Mode B)

In `snowflake/04_create_streams.sql` and `05_create_tasks.sql`:

* `CREATE STREAM ... ON TABLE ... APPEND_ONLY = FALSE` creates a standard delta stream.
* A task runs `MERGE` every five minutes only when `SYSTEM$STREAM_HAS_DATA('...')` is true.
* MERGE clauses distinguish update-inserts (`METADATA$ACTION='INSERT'`), physical deletes
  (`DELETE` with `METADATA$ISUPDATE=FALSE`) and ignore the delete half of an update pair.
* Consuming the stream advances its offset; the change set is gone afterwards.
* Task bodies are genuine Snowflake SQL and include multi-statement Snowflake Scripting blocks
  for quality, SCD2, reconciliation and the mart.

See `docs/snowflake_deployment.md` for the deployment caveats.
