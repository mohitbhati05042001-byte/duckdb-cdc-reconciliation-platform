-- =============================================================================
-- 08_data_quality.sql
-- Data quality framework for Mode B (manual procedure version).
--
-- The task in 05 performs summary + quarantine automatically. This procedure
-- additionally records per-rule results. It processes only rows loaded since
-- the previous quality run so repeated executions do not duplicate results.
--
-- Quality score (same formula as the local implementation):
--     quality_score = 100 * (1 - weighted_penalty / total_records)
-- Here a simplified record-level version is used:
--     quality_score = 100 * (1 - invalid_records / total_records)
-- with critical_ratio = invalid_records / total_records and a gate that is
-- BLOCKED above 0.50.
--
-- Run manually: CALL QUALITY.SP_RUN_DQ();
-- =============================================================================

USE DATABASE DQ_PLATFORM;

CREATE OR REPLACE PROCEDURE QUALITY.SP_RUN_DQ()
RETURNS STRING
LANGUAGE SQL
AS
$$
BEGIN
    LET batch_id VARCHAR := 'BATCH_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS');
    LET since_ts TIMESTAMP_NTZ := COALESCE(
        (SELECT MAX(executed_at) FROM QUALITY.DQ_SUMMARY), '1900-01-01'::TIMESTAMP_NTZ);

    -- 1) rule level results (evaluated / failed counts)
    INSERT INTO QUALITY.DQ_RULE_RESULTS
        (batch_id, source_system, rule_id, severity, evaluated, failed)
    SELECT :batch_id, 'CRM', 'DQ001_MISSING_ID', 'CRITICAL', COUNT(*),
           COUNT_IF(TRIM(COALESCE(crm_customer_id, '')) = '') FROM RAW.CRM
    WHERE loaded_at > :since_ts
    UNION ALL
    SELECT :batch_id, 'CRM', 'DQ003_INVALID_EMAIL', 'WARNING', COUNT(*),
           COUNT_IF(NOT REGEXP_LIKE(COALESCE(email, ''),
                   '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$')) FROM RAW.CRM
    WHERE loaded_at > :since_ts
    UNION ALL
    SELECT :batch_id, 'BILLING', 'DQ008_NEGATIVE_AMOUNT', 'CRITICAL', COUNT(*),
           COUNT_IF(outstanding_amount < 0 OR total_paid < 0) FROM RAW.BILLING
    WHERE loaded_at > :since_ts
    UNION ALL
    SELECT :batch_id, 'BILLING', 'DQ003_INVALID_EMAIL', 'WARNING', COUNT(*),
           COUNT_IF(NOT REGEXP_LIKE(COALESCE(email, ''),
                   '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$')) FROM RAW.BILLING
    WHERE loaded_at > :since_ts
    UNION ALL
    SELECT :batch_id, 'SUPPORT', 'DQ009_INVALID_SCORE', 'CRITICAL', COUNT(*),
           COUNT_IF(satisfaction_score NOT BETWEEN 0 AND 5) FROM RAW.SUPPORT
    WHERE loaded_at > :since_ts
    UNION ALL
    SELECT :batch_id, 'SUPPORT', 'DQ003_INVALID_EMAIL', 'WARNING', COUNT(*),
           COUNT_IF(NOT REGEXP_LIKE(COALESCE(email, ''),
                   '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$')) FROM RAW.SUPPORT
    WHERE loaded_at > :since_ts;

    -- 2) per-source summary + gate
    INSERT INTO QUALITY.DQ_SUMMARY
        (batch_id, source_system, total_records, invalid_records, quarantined,
         quality_score, critical_ratio, gate_status, executed_at)
    SELECT :batch_id, source_system, total_records, invalid_records, invalid_records,
           ROUND(100 * (1 - invalid_records / GREATEST(total_records, 1)), 2),
           ROUND(invalid_records / GREATEST(total_records, 1), 4),
           IFF(invalid_records / GREATEST(total_records, 1) <= 0.50, 'PASSED', 'BLOCKED'),
           CURRENT_TIMESTAMP()
    FROM (
        SELECT 'CRM' AS source_system, COUNT(*) AS total_records,
               COUNT_IF(TRIM(COALESCE(crm_customer_id, '')) = ''
                        OR TRIM(COALESCE(email, '')) = ''
                        OR NOT REGEXP_LIKE(COALESCE(email, ''),
                               '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$')) AS invalid_records
        FROM RAW.CRM WHERE loaded_at > :since_ts
        UNION ALL
        SELECT 'BILLING', COUNT(*),
               COUNT_IF(TRIM(COALESCE(billing_customer_id, '')) = ''
                        OR outstanding_amount < 0 OR total_paid < 0)
        FROM RAW.BILLING WHERE loaded_at > :since_ts
        UNION ALL
        SELECT 'SUPPORT', COUNT(*),
               COUNT_IF(TRIM(COALESCE(support_customer_id, '')) = ''
                        OR satisfaction_score NOT BETWEEN 0 AND 5)
        FROM RAW.SUPPORT WHERE loaded_at > :since_ts
    );

    -- 3) quarantine critical records (raw payload retained)
    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'CRM', COALESCE(crm_customer_id, 'UNKNOWN_ROW'),
           'DQ001/DQ003', 'Missing id or invalid email', OBJECT_CONSTRUCT(*)
    FROM RAW.CRM
    WHERE loaded_at > :since_ts
      AND (TRIM(COALESCE(crm_customer_id, '')) = ''
           OR NOT REGEXP_LIKE(COALESCE(email, ''),
                  '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'));

    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'BILLING', COALESCE(billing_customer_id, 'UNKNOWN_ROW'),
           'DQ008', 'Negative billing amount', OBJECT_CONSTRUCT(*)
    FROM RAW.BILLING
    WHERE loaded_at > :since_ts AND (outstanding_amount < 0 OR total_paid < 0);

    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'SUPPORT', COALESCE(support_customer_id, 'UNKNOWN_ROW'),
           'DQ009', 'Satisfaction score out of range', OBJECT_CONSTRUCT(*)
    FROM RAW.SUPPORT
    WHERE loaded_at > :since_ts AND satisfaction_score NOT BETWEEN 0 AND 5;

    RETURN 'Data quality run ' || :batch_id || ' completed';
END;
$$;

-- Inspect:
-- SELECT * FROM QUALITY.DQ_SUMMARY ORDER BY executed_at DESC LIMIT 10;
-- SELECT * FROM QUALITY.DQ_RULE_RESULTS ORDER BY executed_at DESC LIMIT 20;
-- SELECT * FROM QUARANTINE.RECORDS ORDER BY quarantined_at DESC LIMIT 20;
