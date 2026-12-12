# Interview Guide

A practical way to explain this project in a Data Engineer interview - and the questions you
should be ready to answer.

## 1. Thirty-second pitch

> "I built a multi-source data quality and CDC platform. It ingests customer data from CRM,
> Billing and Support into a bronze layer, validates it with 18 quality rules, quarantines
> bad records instead of deleting them, matches the same customer across systems, reconciles
> source against target, captures changes, keeps an SCD Type 2 history and publishes a
> Customer 360 table and dashboard. It runs fully locally on DuckDB, and I also wrote a
> Snowflake deployment package with Streams and Tasks. It has 127 automated tests."

## 2. Why this project?

It demonstrates the problems real data teams face every day: inconsistent sources, duplicates,
missing keys, schema drift, bad numerics, and the need to prove that what reached the target is
correct. Instead of a single happy-path ETL script, it shows a layered pipeline with quality,
quarantine, identity resolution, reconciliation, history and observability.

## 3. Why Python?

* Orchestration, deterministic data generation, identity resolution and reconciliation are
  easier to express and test in Python.
* DuckDB has an excellent Python API, so Python and SQL stay in one process.
* pytest gives strong, fast automated tests.
* Only the standard library is used for the logic (no pandas), keeping it light.

## 4. Why SQL?

SQL is the right language for set-based work: loading, joining, aggregating, diffing snapshots,
merging into dimensions and reconciling counts. Doing these operations in the database
(DuckDB or Snowflake) is faster and closer to how production pipelines work. The project uses
SQL for storage and set operations and Python for rules, orchestration and reporting.

## 5. Why Snowflake (if asked)?

Snowflake is a common cloud warehouse with native change tracking (Streams), scheduling
(Tasks), MERGE, semi-structured data and separation of storage and compute. I wanted to show I
understand the real cloud concepts, so I wrote the deployment package with genuine Streams and
Tasks - while keeping the project runnable without an account. I'm explicit that the Snowflake
part is not live-tested.

## 6. CDC vs SCD Type 2

| CDC | SCD Type 2 |
| --- | --- |
| Detects *what changed* in a source | Stores *what an entity looked like over time* |
| Produces INSERT/UPDATE/DELETE events | Produces versioned dimension rows |
| A mechanism (streams, logs, snapshot diff) | A modelling pattern consuming changes |
| Example: `silver.cdc_events` | Example: `gold.customer_scd2` |

CDC is the input; SCD2 is one way to preserve history from it. A pipeline can have CDC without
SCD2 (just upsert), or SCD2 without CDC (compare snapshots).

## 7. How Snowflake Streams work

A Stream is a change-tracking object on a table. Snowflake keeps table versions; the stream
exposes the difference between its offset and the current table version with metadata columns:

* `METADATA$ACTION` - `INSERT` or `DELETE`
* `METADATA$ISUPDATE` - true when the row is part of an update
* `METADATA$ROW_ID` - immutable row identifier

An UPDATE appears as a DELETE (old values) plus INSERT (new values), both `ISUPDATE = TRUE`.
Consuming the stream in a DML statement advances its offset. My package handles the update pair
in MERGE and uses `WHEN SYSTEM$STREAM_HAS_DATA('RAW.CRM_STREAM')` to avoid empty runs.

## 8. How Snowflake Tasks work

Tasks run SQL on a schedule or after a predecessor task (`AFTER`), forming a DAG. They need a
warehouse (or serverless compute), are created suspended and are resumed explicitly. In this
project the root task runs every 5 minutes only when a stream has data; child tasks run CDC,
quality, SCD2, reconciliation and the Customer 360 mart in order.

## 9. Why reconciliation matters

Quality checks validate individual records; reconciliation validates the *movement* of data:
did every source record arrive in the target, did anything appear that shouldn't be there, did
values change on the way? It catches pipeline bugs (joins dropping rows, filters, truncation,
wrong keys) that record-level checks cannot see. It is the evidence that the pipeline is
correct, and it is what I'd show an auditor.

## 10. How duplicate records are detected

* **Same primary key** - a dataset-level rule groups by the key and flags every row in a group
  with count > 1 (`DQ001`). Duplicates are quarantined and excluded from the clean source set.
* **Same business key** - normalized email appearing more than once (`DQ010`), a warning.
* **Snapshots** - bronze keeps every row, CDC deduplicates by key (last row wins) and
  reconciliation reports extra duplicate rows.

SQL example:

```sql
SELECT crm_customer_id, COUNT(*) AS occurrences
FROM bronze.crm
WHERE _batch_id = 'b001_initial'
GROUP BY 1
HAVING COUNT(*) > 1;
```

## 11. How invalid data is quarantined

Every failing record-rule finding is stored in `quality.dq_record_failures`. Records with a
CRITICAL finding are copied to `quarantine.records` with rule ids, messages and the raw JSON
row - nothing is deleted. When CDC applies their event, their status is looked up and the event
is marked `REJECTED`, so silver keeps the last good value. Warnings are published with a
`WARNING` quality flag.

## 12. How idempotency is implemented

* Ingestion: unique `(batch_id, source_system)` plus a file hash - re-running is a no-op,
  changed content is refused.
* CDC: event id is a content hash, `ON CONFLICT DO NOTHING`; already applied events are not
  reprocessed.
* SCD2: `record_hash` comparison - unchanged attributes create no version.
* Reconciliation: stored per batch and reused.
* Transactions make apply + status atomic, so a crash cannot half-apply an event.
* Tests run the same batch/pipeline twice and compare counts.

## 13. How pipeline failures are handled

Each stage is wrapped in an audit context: failures are recorded in
`audit.pipeline_stage_runs` and `audit.failed_executions`, then handled (a failed source
ingestion degrades the run and skips downstream stages for that batch). Transactions roll back
partial writes. A bad batch does not corrupt earlier batches. The run status becomes
`DEGRADED` or `FAILED` instead of pretending success.

## 14. How data quality is measured

Per source and batch:

```
penalty per record = max(1.0 critical, 0.5 warning, 0.25 info)
score = 100 * (1 - sum(penalty) / total_records)
```

Records with a critical failure are invalid, the rest valid; the gate blocks a batch when the
critical ratio exceeds the threshold. All rule results are stored, so a score can always be
explained.

## 15. How source-to-target validation works

For each source and batch, the clean source key set is compared with the current target key set:
matched = intersection; missing = source - target; unexpected = target - source. Matched records
are compared field by field after normalization (case, whitespace, phone digits, rounding).
Aggregates and schema drift are checked too. Differences caused by quarantined records are
explicitly classified as explained.

## 16. How historical changes are tracked

SCD Type 2: each version has `valid_from`, `valid_to`, `is_current` and a `record_hash`. A
change expires the old row and inserts a new one; deletions create tombstones. The identity map
keeps master ids stable so history is not forked by an email change. The demo customer
`CRM-000008` has two versions after its batch-3 update.

## 17. Useful SQL examples

**Deduplicate a snapshot (last row wins)**

```sql
SELECT * EXCLUDE (rn)
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY crm_customer_id ORDER BY _row_number DESC) AS rn
    FROM bronze.crm WHERE _batch_id = 'b001_initial'
) WHERE rn = 1;
```

**Find records changed between two snapshots**

```sql
WITH cur AS (SELECT * FROM bronze.crm WHERE _batch_id = 'b003_updates'),
     prev AS (SELECT * FROM bronze.crm WHERE _batch_id = 'b002_inserts')
SELECT cur.crm_customer_id
FROM cur JOIN prev USING (crm_customer_id)
WHERE cur.email IS DISTINCT FROM prev.email OR cur.city IS DISTINCT FROM prev.city;
```

**Quality score by source**

```sql
SELECT source_system, ROUND(AVG(quality_score), 2) AS avg_score,
       SUM(valid_records) AS valid, SUM(invalid_records) AS invalid
FROM quality.dq_summary GROUP BY 1 ORDER BY 1;
```

**Current SCD2 version**

```sql
SELECT * FROM gold.customer_scd2 WHERE is_current;
```

**Versions of one customer**

```sql
SELECT email, city, valid_from, valid_to, is_current
FROM gold.customer_scd2
WHERE master_customer_id = (
    SELECT master_customer_id FROM silver.identity_map
    WHERE source_system = 'CRM' AND source_customer_id = 'CRM-000008')
ORDER BY valid_from;
```

**Upsert in Snowflake (MERGE)**

```sql
MERGE INTO CORE.CUSTOMER t
USING (SELECT * FROM RAW.CRM_STREAM) s
ON t.source_system = 'CRM' AND t.source_customer_id = s.crm_customer_id
WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' AND NOT s.METADATA$ISUPDATE
    THEN UPDATE SET is_deleted = TRUE
WHEN MATCHED AND s.METADATA$ACTION = 'INSERT'
    THEN UPDATE SET email = s.email, is_deleted = FALSE
WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT'
    THEN INSERT (source_system, source_customer_id, email)
         VALUES ('CRM', s.crm_customer_id, s.email);
```

## 18. Likely interview questions

1. **What happens if a record is invalid?** Quarantined with its raw payload; its CDC event is
   rejected; silver keeps the last good value; it still appears in quality and reconciliation
   reports.
2. **How do you avoid duplicate SCD2 rows on rerun?** `record_hash` equality and the
   "no current row with same hash" insert condition, inside a transaction.
3. **What if two sources disagree on a customer's email?** Precedence CRM > Billing > Support,
   documented and implemented centrally; invalid values never override valid ones because they
   are quarantined before silver.
4. **How do you know the pipeline is correct?** 127 tests plus reconciliation evidence and
   audit tables; every stage is recorded.
5. **How would you scale this?** Larger warehouse/compute, incremental bronze loads, Snowflake
   streams/tasks, partitioning/clustering, and keeping the same quality/reconciliation contracts.
6. **Why not pandas?** It isn't needed: DuckDB handles SQL and CSV loading, and the standard
   library handles generation/reporting. Fewer dependencies mean faster setup on a small laptop.
7. **How do you handle schema drift?** Extra columns are preserved in `_raw_row` JSON and
   flagged (warning); missing expected columns are flagged critically and lead to nullability
   failures instead of a crash.
8. **What is the trickiest bug you fixed?** Master ids were derived from the anchor email, so
   changing an email created a new identity and broke SCD2 history; I made identity mapping
   reuse existing assignments and added a regression test. Another one: reconciliation keyed the
   target by the source-system column, collapsing all target rows into one.
9. **How would you deploy this to production?** Object storage landing zone, Snowflake
   Streams/Tasks (or an orchestrator), secrets in a vault (never in git), CI running pytest and
   SQL linting, monitoring/alerting, and a real reconciliation SLO.
10. **What are the limitations?** Synthetic data, snapshot-based local CDC, untested Snowflake
    scripts, simple deterministic identity matching, static dashboard.

## 19. One-minute demo flow

1. Open the dashboard - pipeline health, quality score, CDC counts.
2. Show `gold.customer_scd2` for the demo customer: old email/city expired, new one current.
3. Show a quarantined record and its rejected CDC event.
4. Show reconciliation summary: zero missing/mismatched, explained differences only.
5. Run the tests: 127 passed.
