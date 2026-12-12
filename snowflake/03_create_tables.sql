-- =============================================================================
-- 03_create_tables.sql
-- Raw landing tables, cleansed core tables, quality/quarantine and audit.
-- All statements are idempotent (IF NOT EXISTS) and non-destructive.
-- =============================================================================

USE DATABASE DQ_PLATFORM;

-- -----------------------------------------------------------------------------
-- RAW: landing tables. Unlike the local batch snapshots, these are append-only
-- feeds; Snowflake Streams (04) track the deltas.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS RAW.CRM (
    crm_customer_id  VARCHAR,
    first_name       VARCHAR,
    last_name        VARCHAR,
    email            VARCHAR,
    phone            VARCHAR,
    city             VARCHAR,
    country          VARCHAR,
    customer_status  VARCHAR,
    created_at       TIMESTAMP_NTZ,
    updated_at       TIMESTAMP_NTZ,
    source_file      VARCHAR,
    loaded_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.BILLING (
    billing_customer_id VARCHAR,
    crm_reference_id    VARCHAR,
    customer_name       VARCHAR,
    email               VARCHAR,
    phone               VARCHAR,
    total_invoices      NUMBER(10, 0),
    total_paid          NUMBER(18, 2),
    outstanding_amount  NUMBER(18, 2),
    last_payment_date   DATE,
    updated_at          TIMESTAMP_NTZ,
    source_file         VARCHAR,
    loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.SUPPORT (
    support_customer_id VARCHAR,
    email               VARCHAR,
    customer_name       VARCHAR,
    total_tickets       NUMBER(10, 0),
    resolved_tickets    NUMBER(10, 0),
    open_tickets        NUMBER(10, 0),
    last_ticket_date    DATE,
    satisfaction_score  NUMBER(3, 1),
    updated_at          TIMESTAMP_NTZ,
    source_file         VARCHAR,
    loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- STAGING: optional durable CDC event log. A genuine Snowflake Stream is
-- transient; copying METADATA$ACTION / METADATA$ISUPDATE here keeps an audit
-- trail if desired (see 06 for how a procedure can populate it).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS STAGING.CDC_EVENTS (
    event_id        VARCHAR PRIMARY KEY,
    source_system   VARCHAR,
    source_record_id VARCHAR,
    operation       VARCHAR,
    previous_values VARIANT,
    current_values  VARIANT,
    event_ts        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    status          VARCHAR DEFAULT 'PENDING'
);

-- -----------------------------------------------------------------------------
-- CORE: current customer state per source record (soft deletes) + SCD2.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS CORE.CUSTOMER (
    source_system       VARCHAR NOT NULL,
    source_customer_id  VARCHAR NOT NULL,
    crm_reference_id    VARCHAR,
    first_name          VARCHAR,
    last_name           VARCHAR,
    customer_name       VARCHAR,
    email               VARCHAR,
    phone               VARCHAR,
    city                VARCHAR,
    country             VARCHAR,
    customer_status     VARCHAR,
    total_invoices      NUMBER(10, 0),
    total_paid          NUMBER(18, 2),
    outstanding_amount  NUMBER(18, 2),
    last_payment_date   DATE,
    total_tickets       NUMBER(10, 0),
    resolved_tickets    NUMBER(10, 0),
    open_tickets        NUMBER(10, 0),
    last_ticket_date    DATE,
    satisfaction_score  NUMBER(3, 1),
    source_updated_at   TIMESTAMP_NTZ,
    dq_status           VARCHAR DEFAULT 'PASS',
    is_deleted          BOOLEAN DEFAULT FALSE,
    updated_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_CUSTOMER PRIMARY KEY (source_system, source_customer_id)
);

CREATE TABLE IF NOT EXISTS CORE.DIM_CUSTOMER_SCD2 (
    customer_sk        VARCHAR PRIMARY KEY,
    master_customer_id VARCHAR NOT NULL,
    customer_name      VARCHAR,
    email              VARCHAR,
    phone              VARCHAR,
    city               VARCHAR,
    country            VARCHAR,
    customer_status    VARCHAR,
    is_deleted         BOOLEAN DEFAULT FALSE,
    valid_from         TIMESTAMP_NTZ NOT NULL,
    valid_to           TIMESTAMP_NTZ,
    is_current         BOOLEAN NOT NULL,
    record_hash        VARCHAR NOT NULL,
    created_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- CORE helper views
-- Deterministic master id: email when available, else source:record-id.
-- Canonical attributes: the best record per master (CRM > BILLING > SUPPORT,
-- most recent first). These views are reused by the tasks (05) and procedures.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW CORE.V_IDENTITY_CURRENT AS
SELECT c.*,
       'MC-' || UPPER(LEFT(SHA2(
           COALESCE(NULLIF(LOWER(TRIM(c.email)), ''), c.source_system || ':' || c.source_customer_id),
           256), 12)) AS master_customer_id
FROM CORE.CUSTOMER c
WHERE NOT c.is_deleted;

CREATE OR REPLACE VIEW CORE.V_CANONICAL_CUSTOMER AS
WITH ranked AS (
    SELECT master_customer_id,
           COALESCE(NULLIF(TRIM(first_name) || ' ' || NULLIF(TRIM(last_name), ''), ''),
                    customer_name) AS customer_name,
           email, phone, city, country, customer_status,
           ROW_NUMBER() OVER (
               PARTITION BY master_customer_id
               ORDER BY CASE source_system WHEN 'CRM' THEN 1 WHEN 'BILLING' THEN 2 ELSE 3 END,
                        source_updated_at DESC NULLS LAST
           ) AS rn
    FROM CORE.V_IDENTITY_CURRENT
)
SELECT master_customer_id, customer_name, email, phone, city, country, customer_status,
       SHA2(CONCAT_WS('|', COALESCE(customer_name, ''), COALESCE(email, ''),
             COALESCE(phone, ''), COALESCE(city, ''), COALESCE(country, ''),
             COALESCE(customer_status, '')), 256) AS record_hash
FROM ranked
WHERE rn = 1;

-- -----------------------------------------------------------------------------
-- QUALITY / QUARANTINE
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS QUALITY.DQ_RULE_RESULTS (
    batch_id       VARCHAR,
    source_system  VARCHAR,
    rule_id        VARCHAR,
    severity       VARCHAR,
    evaluated      NUMBER(18, 0),
    failed         NUMBER(18, 0),
    executed_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (batch_id, source_system, rule_id)
);

CREATE TABLE IF NOT EXISTS QUALITY.DQ_SUMMARY (
    batch_id          VARCHAR,
    source_system     VARCHAR,
    total_records     NUMBER(18, 0),
    invalid_records   NUMBER(18, 0),
    quarantined       NUMBER(18, 0),
    quality_score     NUMBER(6, 2),
    critical_ratio    NUMBER(8, 4),
    gate_status       VARCHAR,
    executed_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (batch_id, source_system)
);

CREATE TABLE IF NOT EXISTS QUARANTINE.RECORDS (
    quarantine_id  VARCHAR PRIMARY KEY,
    batch_id       VARCHAR,
    source_system  VARCHAR,
    record_key     VARCHAR,
    rule_ids       VARCHAR,
    reasons        VARCHAR,
    raw_row        VARIANT,
    quarantined_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- AUDIT
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS AUDIT.PIPELINE_RUNS (
    run_id           VARCHAR PRIMARY KEY,
    mode             VARCHAR,
    status           VARCHAR,
    started_at       TIMESTAMP_NTZ,
    finished_at      TIMESTAMP_NTZ,
    duration_seconds NUMBER(10, 2),
    error_summary    VARCHAR
);

CREATE TABLE IF NOT EXISTS AUDIT.RECONCILIATION_SUMMARY (
    run_id              VARCHAR,
    source_system       VARCHAR,
    executed_at         TIMESTAMP_NTZ,
    source_count        NUMBER(18, 0),
    target_count        NUMBER(18, 0),
    matched_count       NUMBER(18, 0),
    missing_count       NUMBER(18, 0),
    unexpected_count    NUMBER(18, 0),
    mismatched_count    NUMBER(18, 0),
    reconciliation_status VARCHAR
);

-- -----------------------------------------------------------------------------
-- MART: unified Customer 360 (rebuilt by a procedure / view in 10).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS MART.CUSTOMER_360 (
    master_customer_id VARCHAR PRIMARY KEY,
    customer_name      VARCHAR,
    primary_email      VARCHAR,
    phone              VARCHAR,
    city               VARCHAR,
    country            VARCHAR,
    customer_status    VARCHAR,
    total_invoices     NUMBER(10, 0),
    total_paid         NUMBER(18, 2),
    outstanding_amount NUMBER(18, 2),
    total_tickets      NUMBER(10, 0),
    open_tickets       NUMBER(10, 0),
    satisfaction_score NUMBER(3, 1),
    match_status       VARCHAR,
    dq_status          VARCHAR,
    source_count       NUMBER(10, 0),
    built_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
