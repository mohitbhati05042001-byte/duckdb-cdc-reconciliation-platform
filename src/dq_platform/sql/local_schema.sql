-- ============================================================================
-- Local DuckDB schema for the Multi-Source Data Quality & CDC Platform.
-- All objects are created IF NOT EXISTS so the pipeline can be re-run safely.
-- Layering: BRONZE (raw) -> QUALITY -> SILVER (cleansed) -> GOLD (analytics)
--           plus QUARANTINE and AUDIT schemas.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS reconciliation;
CREATE SCHEMA IF NOT EXISTS audit;

-- ============================================================================
-- BRONZE: raw source snapshots, everything stored as text to preserve exactly
-- what the source system sent. `_raw_row` keeps the complete JSON row so that
-- unexpected/schema-drifted columns are never lost.
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze.crm (
    crm_customer_id VARCHAR, first_name VARCHAR, last_name VARCHAR, email VARCHAR,
    phone VARCHAR, city VARCHAR, country VARCHAR, customer_status VARCHAR,
    created_at VARCHAR, updated_at VARCHAR,
    _batch_id VARCHAR NOT NULL, _source_file VARCHAR NOT NULL,
    _row_number INTEGER NOT NULL, _ingested_at TIMESTAMP NOT NULL, _raw_row JSON,
    PRIMARY KEY (_batch_id, _row_number)
);

CREATE TABLE IF NOT EXISTS bronze.billing (
    billing_customer_id VARCHAR, crm_reference_id VARCHAR, customer_name VARCHAR,
    email VARCHAR, phone VARCHAR, total_invoices VARCHAR, total_paid VARCHAR,
    outstanding_amount VARCHAR, last_payment_date VARCHAR, updated_at VARCHAR,
    _batch_id VARCHAR NOT NULL, _source_file VARCHAR NOT NULL,
    _row_number INTEGER NOT NULL, _ingested_at TIMESTAMP NOT NULL, _raw_row JSON,
    PRIMARY KEY (_batch_id, _row_number)
);

CREATE TABLE IF NOT EXISTS bronze.support (
    support_customer_id VARCHAR, email VARCHAR, customer_name VARCHAR,
    total_tickets VARCHAR, resolved_tickets VARCHAR, open_tickets VARCHAR,
    last_ticket_date VARCHAR, satisfaction_score VARCHAR, updated_at VARCHAR,
    _batch_id VARCHAR NOT NULL, _source_file VARCHAR NOT NULL,
    _row_number INTEGER NOT NULL, _ingested_at TIMESTAMP NOT NULL, _raw_row JSON,
    PRIMARY KEY (_batch_id, _row_number)
);

-- Ingestion audit. One row per (batch, source); idempotency is enforced here.
CREATE TABLE IF NOT EXISTS bronze.ingestion_batches (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL,
    file_path VARCHAR, file_hash VARCHAR, row_count INTEGER DEFAULT 0,
    status VARCHAR NOT NULL, error_message VARCHAR, run_id VARCHAR,
    started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP,
    PRIMARY KEY (batch_id, source_system)
);

-- Schema drift detected while reading source files.
CREATE TABLE IF NOT EXISTS bronze.schema_drift (
    drift_id VARCHAR PRIMARY KEY, batch_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL, drift_type VARCHAR NOT NULL,
    column_name VARCHAR, details VARCHAR, detected_at TIMESTAMP NOT NULL,
    UNIQUE (batch_id, source_system, drift_type, column_name)
);

-- ============================================================================
-- QUALITY: rule registry, execution history, failures and per-source summary.
-- ============================================================================

CREATE TABLE IF NOT EXISTS quality.dq_rule_registry (
    rule_id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, severity VARCHAR NOT NULL,
    scope VARCHAR NOT NULL, description VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS quality.dq_runs (
    batch_id VARCHAR PRIMARY KEY, run_id VARCHAR NOT NULL, status VARCHAR NOT NULL,
    started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS quality.dq_rule_results (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL, rule_id VARCHAR NOT NULL,
    severity VARCHAR NOT NULL, evaluated INTEGER NOT NULL, failed INTEGER NOT NULL,
    status VARCHAR NOT NULL, executed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (batch_id, source_system, rule_id)
);

CREATE TABLE IF NOT EXISTS quality.dq_record_failures (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL,
    record_key VARCHAR NOT NULL, rule_id VARCHAR NOT NULL, severity VARCHAR NOT NULL,
    field_name VARCHAR, message VARCHAR, raw_row JSON,
    PRIMARY KEY (batch_id, source_system, record_key, rule_id)
);

CREATE TABLE IF NOT EXISTS quality.dq_summary (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL,
    total_records INTEGER NOT NULL, valid_records INTEGER NOT NULL,
    warning_records INTEGER NOT NULL, invalid_records INTEGER NOT NULL,
    quarantined_records INTEGER NOT NULL, critical_failures INTEGER NOT NULL,
    warning_failures INTEGER NOT NULL, info_failures INTEGER NOT NULL,
    quality_score DOUBLE NOT NULL, executed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (batch_id, source_system)
);

CREATE TABLE IF NOT EXISTS quality.gate_results (
    batch_id VARCHAR PRIMARY KEY, critical_ratio DOUBLE NOT NULL,
    threshold DOUBLE NOT NULL, gate_status VARCHAR NOT NULL, evaluated_at TIMESTAMP NOT NULL
);

-- ============================================================================
-- QUARANTINE: bad records are retained, never silently deleted.
-- ============================================================================

CREATE TABLE IF NOT EXISTS quarantine.records (
    quarantine_id VARCHAR PRIMARY KEY, batch_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL, record_key VARCHAR NOT NULL,
    severity VARCHAR NOT NULL, rule_ids VARCHAR, reasons VARCHAR,
    raw_row JSON, quarantined_at TIMESTAMP NOT NULL,
    UNIQUE (batch_id, source_system, record_key)
);

-- ============================================================================
-- SILVER: cleansed current-state records, identity mapping and CDC engine.
-- ============================================================================

CREATE TABLE IF NOT EXISTS silver.customers (
    source_system VARCHAR NOT NULL, source_customer_id VARCHAR NOT NULL,
    crm_reference_id VARCHAR,
    first_name VARCHAR, last_name VARCHAR, customer_name VARCHAR,
    email VARCHAR, phone VARCHAR, city VARCHAR, country VARCHAR,
    customer_status VARCHAR,
    total_invoices INTEGER, total_paid DOUBLE, outstanding_amount DOUBLE,
    last_payment_date DATE,
    total_tickets INTEGER, resolved_tickets INTEGER, open_tickets INTEGER,
    last_ticket_date DATE, satisfaction_score DOUBLE,
    source_updated_at TIMESTAMP,
    data_quality_status VARCHAR NOT NULL DEFAULT 'PASS',
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    last_batch_id VARCHAR, last_event_id VARCHAR, applied_at TIMESTAMP,
    PRIMARY KEY (source_system, source_customer_id)
);

CREATE VIEW IF NOT EXISTS silver.current_customers AS
    SELECT * FROM silver.customers WHERE NOT is_deleted;

CREATE TABLE IF NOT EXISTS silver.identity_map (
    source_system VARCHAR NOT NULL, source_customer_id VARCHAR NOT NULL,
    master_customer_id VARCHAR NOT NULL, mapping_method VARCHAR NOT NULL,
    match_status VARCHAR NOT NULL, mapped_at TIMESTAMP NOT NULL, run_id VARCHAR,
    PRIMARY KEY (source_system, source_customer_id)
);

CREATE TABLE IF NOT EXISTS silver.identity_map_history (
    history_id VARCHAR PRIMARY KEY, source_system VARCHAR NOT NULL,
    source_customer_id VARCHAR NOT NULL, master_customer_id VARCHAR NOT NULL,
    match_status VARCHAR NOT NULL, run_id VARCHAR, recorded_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.identity_ambiguous (
    source_system VARCHAR NOT NULL, source_customer_id VARCHAR NOT NULL,
    candidate_master_ids VARCHAR, reason VARCHAR, recorded_at TIMESTAMP NOT NULL,
    PRIMARY KEY (source_system, source_customer_id)
);

CREATE TABLE IF NOT EXISTS silver.identity_unmatched (
    source_system VARCHAR NOT NULL, source_customer_id VARCHAR NOT NULL,
    reason VARCHAR, recorded_at TIMESTAMP NOT NULL,
    PRIMARY KEY (source_system, source_customer_id)
);

CREATE TABLE IF NOT EXISTS silver.cdc_events (
    event_id VARCHAR PRIMARY KEY, batch_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL, source_record_id VARCHAR NOT NULL,
    operation VARCHAR NOT NULL, previous_values JSON, current_values JSON,
    event_timestamp TIMESTAMP NOT NULL, status VARCHAR NOT NULL DEFAULT 'PENDING',
    reject_reason VARCHAR, processed_at TIMESTAMP, created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.cdc_audit (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL,
    insert_events INTEGER NOT NULL, update_events INTEGER NOT NULL,
    delete_events INTEGER NOT NULL, applied INTEGER NOT NULL,
    rejected INTEGER NOT NULL, pending INTEGER NOT NULL, failed INTEGER NOT NULL,
    processed_at TIMESTAMP,
    PRIMARY KEY (batch_id, source_system)
);

-- ============================================================================
-- GOLD: SCD Type 2 history and the unified Customer 360 table.
-- ============================================================================

CREATE TABLE IF NOT EXISTS gold.customer_scd2 (
    customer_sk VARCHAR PRIMARY KEY, master_customer_id VARCHAR NOT NULL,
    customer_name VARCHAR, email VARCHAR, phone VARCHAR, city VARCHAR, country VARCHAR,
    customer_status VARCHAR, is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP, is_current BOOLEAN NOT NULL,
    record_hash VARCHAR NOT NULL, created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.scd2_audit (
    audit_id VARCHAR PRIMARY KEY, run_id VARCHAR, batch_id VARCHAR,
    masters_processed INTEGER, new_versions INTEGER, expired_versions INTEGER,
    unchanged INTEGER, delete_tombstones INTEGER, executed_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.customer_360 (
    master_customer_id VARCHAR PRIMARY KEY,
    customer_name VARCHAR, primary_email VARCHAR, phone VARCHAR, city VARCHAR,
    country VARCHAR, customer_status VARCHAR,
    total_invoices INTEGER, total_paid DOUBLE, outstanding_amount DOUBLE,
    last_payment_date DATE,
    total_tickets INTEGER, resolved_tickets INTEGER, open_tickets INTEGER,
    satisfaction_score DOUBLE, last_ticket_date DATE,
    match_status VARCHAR, data_quality_status VARCHAR,
    source_count INTEGER, last_updated_at TIMESTAMP, built_at TIMESTAMP NOT NULL
);

-- ============================================================================
-- RECONCILIATION: source-vs-target summary and row level evidence.
-- ============================================================================

CREATE TABLE IF NOT EXISTS reconciliation.summary (
    rec_id VARCHAR PRIMARY KEY, run_id VARCHAR, batch_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL,
    source_count INTEGER NOT NULL, target_count INTEGER NOT NULL,
    matched_count INTEGER NOT NULL, missing_count INTEGER NOT NULL,
    unexpected_count INTEGER NOT NULL, mismatched_count INTEGER NOT NULL,
    duplicate_count INTEGER NOT NULL, explained_count INTEGER NOT NULL,
    aggregate_source DOUBLE, aggregate_target DOUBLE,
    status VARCHAR NOT NULL, executed_at TIMESTAMP NOT NULL,
    UNIQUE (batch_id, source_system)
);

CREATE TABLE IF NOT EXISTS reconciliation.row_results (
    batch_id VARCHAR NOT NULL, source_system VARCHAR NOT NULL,
    record_key VARCHAR NOT NULL, category VARCHAR NOT NULL,
    field_name VARCHAR, source_value VARCHAR, target_value VARCHAR, detail VARCHAR,
    PRIMARY KEY (batch_id, source_system, record_key, category, field_name)
);

-- ============================================================================
-- AUDIT: pipeline executions, stage history and failures.
-- ============================================================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id VARCHAR PRIMARY KEY, mode VARCHAR NOT NULL, status VARCHAR NOT NULL,
    started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP, duration_seconds DOUBLE,
    batches_processed INTEGER DEFAULT 0, error_summary VARCHAR, summary_json JSON
);

CREATE TABLE IF NOT EXISTS audit.pipeline_stage_runs (
    stage_id VARCHAR PRIMARY KEY, run_id VARCHAR NOT NULL, batch_id VARCHAR,
    stage VARCHAR NOT NULL, status VARCHAR NOT NULL,
    started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP, duration_seconds DOUBLE,
    records_in INTEGER DEFAULT 0, records_out INTEGER DEFAULT 0, details VARCHAR
);

CREATE TABLE IF NOT EXISTS audit.failed_executions (
    failure_id VARCHAR PRIMARY KEY, run_id VARCHAR, stage VARCHAR, batch_id VARCHAR,
    error_type VARCHAR, error_message VARCHAR, occurred_at TIMESTAMP NOT NULL
);

-- Unified audit views (one place to observe every subsystem).
CREATE VIEW IF NOT EXISTS audit.v_ingestion_audit AS
    SELECT batch_id, source_system, row_count, status, error_message, started_at, finished_at
    FROM bronze.ingestion_batches;
CREATE VIEW IF NOT EXISTS audit.v_quality_audit AS
    SELECT batch_id, source_system, total_records, valid_records, invalid_records,
           quarantined_records, quality_score, executed_at
    FROM quality.dq_summary;
CREATE VIEW IF NOT EXISTS audit.v_reconciliation_audit AS
    SELECT batch_id, source_system, source_count, target_count, matched_count,
           missing_count, unexpected_count, mismatched_count, status, executed_at
    FROM reconciliation.summary;
CREATE VIEW IF NOT EXISTS audit.v_cdc_audit AS
    SELECT batch_id, source_system, insert_events, update_events, delete_events,
           applied, rejected, pending, failed, processed_at
    FROM silver.cdc_audit;
CREATE VIEW IF NOT EXISTS audit.v_scd2_audit AS
    SELECT batch_id, masters_processed, new_versions, expired_versions, unchanged,
           delete_tombstones, executed_at
    FROM gold.scd2_audit;

-- ============================================================================
-- ANALYTICS VIEWS
-- ============================================================================

CREATE VIEW IF NOT EXISTS gold.v_customer_360_active AS
    SELECT * FROM gold.customer_360 ORDER BY master_customer_id;

CREATE VIEW IF NOT EXISTS gold.v_scd2_history AS
    SELECT master_customer_id, customer_sk, email, city, valid_from, valid_to,
           is_current, is_deleted
    FROM gold.customer_scd2 ORDER BY master_customer_id, valid_from;

CREATE VIEW IF NOT EXISTS gold.v_quality_trend AS
    SELECT batch_id, source_system, quality_score, valid_records, invalid_records
    FROM quality.dq_summary ORDER BY batch_id, source_system;

CREATE VIEW IF NOT EXISTS gold.v_cdc_summary AS
    SELECT source_system,
           SUM(insert_events) AS inserts, SUM(update_events) AS updates,
           SUM(delete_events) AS deletes, SUM(applied) AS applied,
           SUM(rejected) AS rejected
    FROM silver.cdc_audit GROUP BY source_system;

CREATE VIEW IF NOT EXISTS gold.v_source_health AS
    SELECT i.batch_id, i.source_system,
           COALESCE(i.row_count, 0) AS ingested_rows,
           COALESCE(i.status, 'UNKNOWN') AS ingestion_status,
           COALESCE(q.quality_score, 0) AS quality_score,
           COALESCE(q.invalid_records, 0) AS invalid_records,
           COALESCE(r.status, 'NOT_RUN') AS reconciliation_status
    FROM bronze.ingestion_batches i
    LEFT JOIN quality.dq_summary q
           ON q.batch_id = i.batch_id AND q.source_system = i.source_system
    LEFT JOIN reconciliation.summary r
           ON r.batch_id = i.batch_id AND r.source_system = i.source_system;
