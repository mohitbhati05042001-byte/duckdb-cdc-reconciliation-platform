# SCD Type 2 Explanation

## What SCD2 is

A Slowly Changing Dimension Type 2 keeps the full history of a dimension record. Instead of
overwriting an attribute, the old version is closed and a new version is inserted. Each version
has a validity interval and a current flag.

```
customer_sk | master_id | email               | city   | valid_from | valid_to | is_current
SK-A        | MC-1      | nikhil@example.com  | Mumbai | t1         | t2       | false
SK-B        | MC-1      | demo.updated@ex.com | Pune   | t2         | null     | true
```

## Implementation (`src/dq_platform/scd2.py`)

Input: `silver.current_customers` joined with `silver.identity_map` (master customer id),
grouped per master. Canonical attributes are chosen with precedence
`CRM > BILLING > SUPPORT` (latest record per source wins, first non-empty value per field).
`record_hash` = SHA-1 of the canonical attributes + `is_deleted`.

For each master:

1. **No current row** -> insert version 1 (`valid_from = now`, `is_current = TRUE`).
2. **Hash unchanged** -> do nothing (idempotent).
3. **Hash changed** -> set `valid_to`/`is_current = FALSE` on the current row, insert a new
   current version.
4. **All source records deleted** -> expire the current row and insert a tombstone
   (`is_deleted = TRUE`, `customer_status = 'DELETED'`) keeping the last known attributes.
5. **Customer reappears** -> tombstone is expired and a new active version is inserted.
6. **Master merged into another identity** -> current row is expired without a tombstone
   (the identity no longer exists; the mapping history records the merge).

Surrogate keys are deterministic hashes of master id + record hash + valid-from timestamp.

## Business rules

* Exactly one current version per master customer id (verified by
  `check_scd2_invariants` and tests).
* Versions never overlap.
* Multiple changes of one customer inside a single batch collapse into one version (the batch
  is the atomic unit); changes across batches are preserved individually.
* Deletes are soft - history is never physically removed.
* Re-running the same batch creates no new versions.

## Demonstration

The synthetic generator changes the email and city of `CRM-000008` (email
`demo.updated@example.com`, city `Pune`) in batch `b003_updates`. After the pipeline:

```sql
SELECT email, city, valid_from, valid_to, is_current
FROM gold.customer_scd2
WHERE master_customer_id = (
    SELECT master_customer_id FROM silver.identity_map
    WHERE source_system = 'CRM' AND source_customer_id = 'CRM-000008')
ORDER BY valid_from;
```

returns two rows: the original email/city (expired, `is_current = false`) and the updated one
(current). Integration tests assert exactly this.

## SCD2 vs CDC

CDC answers *"what changed in the source?"* (events). SCD2 answers *"what did this entity look
like during each period of time?"* (versioned dimension). CDC is the input; SCD2 is a way of
consuming it to preserve history.

## Snowflake variant

`snowflake/07_scd_type2.sql` implements the same idea with MERGE + INSERT in a Snowflake
Scripting procedure, including tombstone handling. It has not been executed against a live
Snowflake account.
