# Data Quality Rules

The rule registry lives in `dq_platform.quality.RULES` and is persisted in
`quality.dq_rule_registry`. Every rule is executed per source and batch; results are stored in
`quality.dq_rule_results`, record-level failures in `quality.dq_record_failures`.

## Severity model

| Severity | Meaning | Action |
| --- | --- | --- |
| CRITICAL | Record is unsafe for downstream use | Record is quarantined (`quarantine.records`), its CDC event is rejected, raw row is retained |
| WARNING | Suspicious but usable | Record is published with `data_quality_status = 'WARNING'` and logged |
| INFORMATIONAL | Observation only | Logged in the quality tables; no status change |

Bad records are **never silently deleted**.

## Rule catalogue

| ID | Rule | Severity | Scope | Detects |
| --- | --- | --- | --- | --- |
| DQ001 | duplicate_primary_key | CRITICAL | dataset | Same source primary key appears more than once in a batch |
| DQ002 | missing_customer_id | CRITICAL | record | Empty source customer id |
| DQ003 | invalid_email_format | WARNING | record | Non-empty email failing the email pattern |
| DQ004 | missing_email | WARNING | record | Empty email |
| DQ005 | missing_mandatory_name | CRITICAL | record | Empty customer name (or first/last name) |
| DQ006 | invalid_date | WARNING | record | Non-empty date/timestamp that cannot be parsed |
| DQ007 | invalid_phone_format | WARNING | record | Phone that cannot be normalized to 10-15 digits |
| DQ008 | negative_billing_amount | CRITICAL | record | Negative `outstanding_amount` or `total_paid` |
| DQ009 | invalid_numeric_value | CRITICAL | record | Non-numeric or out-of-range numeric value |
| DQ010 | duplicate_business_key | WARNING | dataset | Normalized email appears on multiple records of one source |
| DQ011 | nullability_violation | WARNING | record | Missing required `updated_at` |
| DQ012 | whitespace_inconsistency | INFORMATIONAL | record | Leading/trailing or repeated whitespace |
| DQ013 | inconsistent_capitalization | INFORMATIONAL | record | Email not lowercase/trimmed |
| DQ014 | orphan_reference | WARNING | cross_source | Billing `crm_reference_id` not present in CRM |
| DQ015 | missing_source_record | INFORMATIONAL | cross_source | Customer absent from another source system |
| DQ016 | inconsistent_customer_attributes | INFORMATIONAL | cross_source | Same normalized email maps to different names |
| DQ017 | unexpected_column | WARNING | dataset | Source file contains an unexpected column (schema drift) |
| DQ018 | missing_column | CRITICAL | dataset | Source file is missing an expected column |

Cross-source rules run after all three sources of a batch have been ingested. Schema drift is
recorded during ingestion and surfaced by DQ017/DQ018.

## Quality score

Documented formula, implemented in `quality._score`:

```
record_penalty(record) = max penalty over failed rules of that record
                         CRITICAL = 1.00
                         WARNING  = 0.50
                         INFORMATIONAL = 0.25
quality_score = 100 * (1 - sum(record_penalty) / total_records)
```

The score is clamped to `[0, 100]`. A record with several critical findings is penalized once
(max penalty), not multiple times. `valid_records = total_records - invalid_records`, where a
record is invalid when it has at least one CRITICAL failure. Warning records are published.

Example: 2 records, one warning-only record and one record with a warning + info
(`max = 0.5` each) -> `100 * (1 - 1.0 / 2) = 50`.

## Quality gate

`quality.gate_results.critical_ratio = quarantined_records / total_records` for the batch.
If it exceeds `max_critical_ratio` (default 0.50, configurable) the gate is `BLOCKED` and the
pipeline skips CDC/SCD2/gold publication for that batch. With the synthetic dataset the ratio is
a few percent, so the gate passes while still demonstrating blocked scenarios in tests.

## Quarantine workflow

1. A record with any CRITICAL failure is written to `quarantine.records` keyed by
   `(batch, source, record_key)` with all rule ids, messages and the raw JSON row.
2. The CDC engine looks up the record's quality status when applying its event:
   `QUARANTINED` -> event status `REJECTED`, silver keeps the previous good value.
3. A quarantined record is still visible in quality, reconciliation (as *explained*) and the
   dashboard - it is isolated, not lost.
4. Fixing the source data in a later batch produces a new event that can be applied.
