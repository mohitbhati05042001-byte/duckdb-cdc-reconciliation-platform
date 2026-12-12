# Data Dictionary

All tables live in the local DuckDB database `data/db/customer360.duckdb`.
Business keys are text; raw values are stored as text to avoid losing bad data.

## BRONZE

### `bronze.crm`, `bronze.billing`, `bronze.support`
One row per CSV row of a batch snapshot.

| Column | Type | Meaning |
| --- | --- | --- |
| source columns | VARCHAR | Exactly the source schema (see `config.SOURCE_COLUMNS`) |
| `_batch_id` | VARCHAR | Batch that produced the row (`b001_initial` ... `b005_invalid`) |
| `_source_file` | VARCHAR | Original CSV path |
| `_row_number` | INTEGER | 1-based row number inside the file |
| `_ingested_at` | TIMESTAMP | Ingestion time |
| `_raw_row` | JSON | Complete original row (including unexpected columns) |

Primary key: `(_batch_id, _row_number)`.

### `bronze.ingestion_batches`
| Column | Meaning |
| --- | --- |
| `batch_id`, `source_system` | Composite key |
| `file_path`, `file_hash` | File identity (SHA-256) |
| `row_count` | Loaded rows |
| `status` | `SUCCESS` / `FAILED` |
| `error_message` | Failure reason |
| `run_id`, `started_at`, `finished_at` | Audit |

### `bronze.schema_drift`
`drift_id`, `batch_id`, `source_system`, `drift_type` (`EXTRA_COLUMN` / `MISSING_COLUMN`),
`column_name`, `details`, `detected_at`.

## QUALITY

### `quality.dq_rule_registry`
`rule_id`, `name`, `severity`, `scope`, `description`.

### `quality.dq_runs`
`batch_id`, `run_id`, `status` (`PROCESSING` / `COMPLETE`), `started_at`, `finished_at`.

### `quality.dq_rule_results`
`batch_id`, `source_system`, `rule_id`, `severity`, `evaluated`, `failed`, `status`
(`PASS` / `FAIL`), `executed_at`.

### `quality.dq_record_failures`
`batch_id`, `source_system`, `record_key`, `rule_id`, `severity`, `field_name`, `message`,
`raw_row`. `record_key` is the trimmed source primary key or `ROW-<n>` when it is missing.

### `quality.dq_summary`
`batch_id`, `source_system`, `total_records`, `valid_records`, `warning_records`,
`invalid_records`, `quarantined_records`, `critical_failures`, `warning_failures`,
`info_failures`, `quality_score`, `executed_at`.

### `quality.gate_results`
`batch_id`, `critical_ratio`, `threshold`, `gate_status` (`PASSED` / `BLOCKED`), `evaluated_at`.

## QUARANTINE

### `quarantine.records`
`quarantine_id`, `batch_id`, `source_system`, `record_key`, `severity`, `rule_ids`, `reasons`,
`raw_row`, `quarantined_at`. Unique on `(batch_id, source_system, record_key)`.

## SILVER

### `silver.customers`
Current trusted state, one row per `(source_system, source_customer_id)`.

| Column | Meaning |
| --- | --- |
| `source_system`, `source_customer_id` | Composite primary key |
| `crm_reference_id` | Billing's CRM pointer |
| `first_name`, `last_name`, `customer_name` | Name parts depending on source |
| `email`, `phone`, `city`, `country`, `customer_status` | Contact attributes |
| `total_invoices`, `total_paid`, `outstanding_amount`, `last_payment_date` | Billing metrics |
| `total_tickets`, `resolved_tickets`, `open_tickets`, `last_ticket_date`, `satisfaction_score` | Support metrics |
| `source_updated_at` | Parsed source timestamp |
| `data_quality_status` | `PASS` or `WARNING` |
| `is_deleted` | Soft delete flag (source record disappeared) |
| `last_batch_id`, `last_event_id`, `applied_at` | CDC lineage |

View `silver.current_customers` excludes deleted rows.

### `silver.identity_map`
`source_system`, `source_customer_id`, `master_customer_id`, `mapping_method`
(`EMAIL` / `CRM_REFERENCE` / `PHONE` / `NONE`), `match_status`
(`MATCHED_EMAIL`, `MATCHED_CRM_REFERENCE`, `MATCHED_PHONE`, `AMBIGUOUS`, `UNMATCHED`),
`mapped_at`, `run_id`. Primary key `(source_system, source_customer_id)`.

### `silver.identity_map_history`
`history_id`, `source_system`, `source_customer_id`, `master_customer_id`, `match_status`,
`run_id`, `recorded_at` - appended only when a mapping changes.

### `silver.identity_ambiguous` / `silver.identity_unmatched`
Records with colliding phones / no match, with candidate clusters or reason.

### `silver.cdc_events`
`event_id` (content hash PK), `batch_id`, `source_system`, `source_record_id`,
`operation` (`INSERT` / `UPDATE` / `DELETE`), `previous_values` (JSON), `current_values`
(JSON), `event_timestamp`, `status` (`PENDING` / `APPLIED` / `REJECTED`), `reject_reason`,
`processed_at`, `created_at`.

### `silver.cdc_audit`
`batch_id`, `source_system`, `insert_events`, `update_events`, `delete_events`, `applied`,
`rejected`, `pending`, `failed`, `processed_at`.

## GOLD

### `gold.customer_scd2`
`customer_sk` (hash surrogate key), `master_customer_id`, `customer_name`, `email`, `phone`,
`city`, `country`, `customer_status`, `is_deleted`, `valid_from`, `valid_to`, `is_current`,
`record_hash`, `created_at`.

### `gold.scd2_audit`
`audit_id`, `run_id`, `batch_id`, `masters_processed`, `new_versions`, `expired_versions`,
`unchanged`, `delete_tombstones`, `executed_at`.

### `gold.customer_360`
`master_customer_id` (PK), `customer_name`, `primary_email`, `phone`, `city`, `country`,
`customer_status`, billing metrics, support metrics, `match_status`, `data_quality_status`,
`source_count`, `last_updated_at`, `built_at`.

## RECONCILIATION

### `reconciliation.summary`
`rec_id`, `run_id`, `batch_id`, `source_system`, `source_count`, `target_count`, `matched_count`,
`missing_count`, `unexpected_count`, `mismatched_count`, `duplicate_count`, `explained_count`,
`aggregate_source`, `aggregate_target`, `status`, `executed_at`. Unique per batch+source.

### `reconciliation.row_results`
`batch_id`, `source_system`, `record_key`, `category` (`MISSING` / `UNEXPECTED` / `MISMATCH`),
`field_name`, `source_value`, `target_value`, `detail`.

## AUDIT

### `audit.pipeline_runs`
`run_id`, `mode`, `status`, `started_at`, `finished_at`, `duration_seconds`,
`batches_processed`, `error_summary`, `summary_json`.

### `audit.pipeline_stage_runs`
`stage_id`, `run_id`, `batch_id`, `stage`, `status`, `started_at`, `finished_at`,
`duration_seconds`, `records_in`, `records_out`, `details`.

### `audit.failed_executions`
`failure_id`, `run_id`, `stage`, `batch_id`, `error_type`, `error_message`, `occurred_at`.

### Unified views
`audit.v_ingestion_audit`, `audit.v_quality_audit`, `audit.v_reconciliation_audit`,
`audit.v_cdc_audit`, `audit.v_scd2_audit`, plus `gold.v_customer_360_active`,
`gold.v_scd2_history`, `gold.v_quality_trend`, `gold.v_cdc_summary`, `gold.v_source_health`.
