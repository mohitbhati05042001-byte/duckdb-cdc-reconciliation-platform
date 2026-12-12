# Reconciliation Logic

Reconciliation answers one question: **does the target contain exactly what the source says it
should, and if not, why?** It is a measurement only - it never modifies data.

## Inputs

* **Source** - the current batch snapshot in `bronze.<source>`, cleaned:
  rows with a non-empty primary key that are **not quarantined**, deduplicated by primary key
  (last row wins). Records with no primary key cannot be keyed and are reported by the quality
  engine instead.
* **Target** - current rows of `silver.customers` for that source with `is_deleted = FALSE`.
  The pipeline runs reconciliation right after CDC applied the batch.

## Checks

| Check | Implementation |
| --- | --- |
| A. Record-count reconciliation | `source_count` (clean) vs `target_count` (active) |
| B. Primary-key reconciliation | Set intersection of source and target keys (`matched_count`) |
| C. Missing-record detection | Source keys absent from target (`missing_count`) |
| D. Unexpected-record detection | Target keys absent from source (`unexpected_count`) |
| E. Field-level comparison | Normalized comparison of email, phone, name, city, country, status, amounts, tickets, dates per source |
| F. Duplicate detection | Extra raw source rows sharing a primary key (`duplicate_count`) |
| G. Aggregate-value reconciliation | Billing `SUM(outstanding_amount)` with a configurable tolerance (0.01) |
| H. Schema reconciliation | Missing expected columns recorded at ingestion -> `FAILED` |

Normalized comparison means case/whitespace differences, phone formatting and decimal rounding
do not produce false mismatches; amounts are compared with the configured tolerance.

## Difference classification

Some differences are *expected* and are not hidden:

* **Quarantined records.** If the target contains a key whose raw source row was quarantined
  (the target keeps the last good version), it is counted as `explained`, not as an unexplained
  unexpected record.
* **Quarantined duplicates.** Extra duplicate source rows whose key was quarantined are counted
  in `explained_count`.
* `duplicate_count` still reports the total number of duplicate rows for visibility.

## Status

| Status | Condition |
| --- | --- |
| `PASSED` | No missing, unexpected, mismatched, duplicate or aggregate differences |
| `WARNING` | No failures, but some differences were explained by quarantined records |
| `FAILED` | Any missing/unexpected/mismatched/unexplained duplicate record, aggregate mismatch or missing column |

## Row-level evidence

`reconciliation.row_results` stores one row per difference:

* `MISSING` - source record not in target
* `UNEXPECTED` - target record with no clean source record
* `MISMATCH` - matched key with a differing field (`field_name`, normalized source/target values)

## Per-source reports and idempotency

`reconciliation.summary` has one row per `(batch_id, source_system)` with all counts, status,
aggregate values and execution time. Because a batch is measured at the point in time it was
processed, an existing result is reused on reruns (`force=True` recomputes). Re-running the
pipeline on unchanged data therefore produces identical reconciliation results and no
duplicate summary rows.
