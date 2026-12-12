-- =============================================================================
-- 05_create_tasks.sql
-- Genuine Snowflake Tasks forming a task graph.
--
-- Tasks are created SUSPENDED (Snowflake behaviour) and are only resumed at the
-- bottom of this file once the warehouse exists and all procedures/objects are
-- deployed. The root task is scheduled every 5 minutes and runs only when at
-- least one Stream has data (SYSTEM$STREAM_HAS_DATA). Child tasks run AFTER
-- their predecessor succeeded.
--
-- Task bodies are real SQL executed by Snowflake:
--   CRM/BILLING/SUPPORT streams -> MERGE into CORE.CUSTOMER
--   quality checks              -> QUALITY.DQ_SUMMARY + QUARANTINE.RECORDS
--   SCD Type 2                  -> CORE.DIM_CUSTOMER_SCD2
--   reconciliation              -> AUDIT.RECONCILIATION_SUMMARY
--   Customer 360                -> MART.CUSTOMER_360
--
-- NOTE: this file is part of the OPTIONAL Mode B package and has NOT been
-- executed against a live Snowflake account. Syntax follows the official
-- Snowflake documentation for CREATE TASK / CREATE STREAM / MERGE.
-- =============================================================================

USE DATABASE DQ_PLATFORM;

-- -----------------------------------------------------------------------------
-- 1. Root task: CRM CDC (runs every 5 minutes when any stream has data)
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_CDC_CRM
    WAREHOUSE = DQ_PLATFORM_WH
    SCHEDULE = '5 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('RAW.CRM_STREAM')
      OR SYSTEM$STREAM_HAS_DATA('RAW.BILLING_STREAM')
      OR SYSTEM$STREAM_HAS_DATA('RAW.SUPPORT_STREAM')
    COMMENT = 'Root task: merge CRM stream changes into CORE.CUSTOMER'
AS
    MERGE INTO CORE.CUSTOMER t
    USING (
        -- One row per customer id: an UPDATE appears as DELETE+INSERT with
        -- ISUPDATE=TRUE, so prefer the INSERT half of the pair.
        SELECT *
        FROM RAW.CRM_STREAM
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY crm_customer_id
            ORDER BY IFF(METADATA$ACTION = 'INSERT', 1, 0) DESC, METADATA$ROW_ID DESC
        ) = 1
    ) s
    ON t.source_system = 'CRM' AND t.source_customer_id = s.crm_customer_id
    WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' AND NOT s.METADATA$ISUPDATE THEN
        UPDATE SET is_deleted = TRUE, updated_at = CURRENT_TIMESTAMP()
    WHEN MATCHED AND s.METADATA$ACTION = 'INSERT' THEN
        UPDATE SET first_name = s.first_name, last_name = s.last_name, email = s.email,
                   phone = s.phone, city = s.city, country = s.country,
                   customer_status = s.customer_status, source_updated_at = s.updated_at,
                   is_deleted = FALSE, updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT' AND NOT s.METADATA$ISUPDATE THEN
        INSERT (source_system, source_customer_id, first_name, last_name, email, phone,
                city, country, customer_status, source_updated_at)
        VALUES ('CRM', s.crm_customer_id, s.first_name, s.last_name, s.email, s.phone,
                s.city, s.country, s.customer_status, s.updated_at);

-- -----------------------------------------------------------------------------
-- 2. Billing CDC
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_CDC_BILLING
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_CDC_CRM
    COMMENT = 'Merge Billing stream changes into CORE.CUSTOMER'
AS
    MERGE INTO CORE.CUSTOMER t
    USING (
        SELECT *
        FROM RAW.BILLING_STREAM
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY billing_customer_id
            ORDER BY IFF(METADATA$ACTION = 'INSERT', 1, 0) DESC, METADATA$ROW_ID DESC
        ) = 1
    ) s
    ON t.source_system = 'BILLING' AND t.source_customer_id = s.billing_customer_id
    WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' AND NOT s.METADATA$ISUPDATE THEN
        UPDATE SET is_deleted = TRUE, updated_at = CURRENT_TIMESTAMP()
    WHEN MATCHED AND s.METADATA$ACTION = 'INSERT' THEN
        UPDATE SET crm_reference_id = s.crm_reference_id, customer_name = s.customer_name,
                   email = s.email, phone = s.phone, total_invoices = s.total_invoices,
                   total_paid = s.total_paid, outstanding_amount = s.outstanding_amount,
                   last_payment_date = s.last_payment_date, source_updated_at = s.updated_at,
                   is_deleted = FALSE, updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT' AND NOT s.METADATA$ISUPDATE THEN
        INSERT (source_system, source_customer_id, crm_reference_id, customer_name, email,
                phone, total_invoices, total_paid, outstanding_amount, last_payment_date,
                source_updated_at)
        VALUES ('BILLING', s.billing_customer_id, s.crm_reference_id, s.customer_name, s.email,
                s.phone, s.total_invoices, s.total_paid, s.outstanding_amount,
                s.last_payment_date, s.updated_at);

-- -----------------------------------------------------------------------------
-- 3. Support CDC
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_CDC_SUPPORT
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_CDC_BILLING
    COMMENT = 'Merge Support stream changes into CORE.CUSTOMER'
AS
    MERGE INTO CORE.CUSTOMER t
    USING (
        SELECT *
        FROM RAW.SUPPORT_STREAM
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY support_customer_id
            ORDER BY IFF(METADATA$ACTION = 'INSERT', 1, 0) DESC, METADATA$ROW_ID DESC
        ) = 1
    ) s
    ON t.source_system = 'SUPPORT' AND t.source_customer_id = s.support_customer_id
    WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' AND NOT s.METADATA$ISUPDATE THEN
        UPDATE SET is_deleted = TRUE, updated_at = CURRENT_TIMESTAMP()
    WHEN MATCHED AND s.METADATA$ACTION = 'INSERT' THEN
        UPDATE SET customer_name = s.customer_name, email = s.email,
                   total_tickets = s.total_tickets, resolved_tickets = s.resolved_tickets,
                   open_tickets = s.open_tickets, last_ticket_date = s.last_ticket_date,
                   satisfaction_score = s.satisfaction_score,
                   source_updated_at = s.updated_at, is_deleted = FALSE,
                   updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT' AND NOT s.METADATA$ISUPDATE THEN
        INSERT (source_system, source_customer_id, customer_name, email, total_tickets,
                resolved_tickets, open_tickets, last_ticket_date, satisfaction_score,
                source_updated_at)
        VALUES ('SUPPORT', s.support_customer_id, s.customer_name, s.email, s.total_tickets,
                s.resolved_tickets, s.open_tickets, s.last_ticket_date, s.satisfaction_score,
                s.updated_at);

-- -----------------------------------------------------------------------------
-- 4. Data quality: summary + quarantine (multi-statement scripting block)
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_DQ
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_CDC_SUPPORT
    COMMENT = 'Evaluate data quality on the raw feeds and quarantine critical records'
AS
BEGIN
    LET batch_id VARCHAR := 'BATCH_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS');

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
        FROM RAW.CRM
        UNION ALL
        SELECT 'BILLING', COUNT(*),
               COUNT_IF(TRIM(COALESCE(billing_customer_id, '')) = ''
                        OR TRIM(COALESCE(email, '')) = ''
                        OR outstanding_amount < 0 OR total_paid < 0
                        OR NOT REGEXP_LIKE(COALESCE(email, ''),
                               '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'))
        FROM RAW.BILLING
        UNION ALL
        SELECT 'SUPPORT', COUNT(*),
               COUNT_IF(TRIM(COALESCE(support_customer_id, '')) = ''
                        OR TRIM(COALESCE(email, '')) = ''
                        OR satisfaction_score NOT BETWEEN 0 AND 5
                        OR NOT REGEXP_LIKE(COALESCE(email, ''),
                               '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'))
        FROM RAW.SUPPORT
    );

    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'CRM', COALESCE(crm_customer_id, 'UNKNOWN_ROW'),
           'DQ_ID_EMAIL', 'Missing/invalid customer id or email', OBJECT_CONSTRUCT(*)
    FROM RAW.CRM
    WHERE TRIM(COALESCE(crm_customer_id, '')) = ''
       OR TRIM(COALESCE(email, '')) = ''
       OR NOT REGEXP_LIKE(COALESCE(email, ''), '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$');

    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'BILLING', COALESCE(billing_customer_id, 'UNKNOWN_ROW'),
           'DQ_ID_EMAIL_AMOUNT', 'Missing/invalid id, email or negative amount', OBJECT_CONSTRUCT(*)
    FROM RAW.BILLING
    WHERE TRIM(COALESCE(billing_customer_id, '')) = ''
       OR TRIM(COALESCE(email, '')) = ''
       OR outstanding_amount < 0 OR total_paid < 0
       OR NOT REGEXP_LIKE(COALESCE(email, ''), '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$');

    INSERT INTO QUARANTINE.RECORDS
        (quarantine_id, batch_id, source_system, record_key, rule_ids, reasons, raw_row)
    SELECT UUID_STRING(), :batch_id, 'SUPPORT', COALESCE(support_customer_id, 'UNKNOWN_ROW'),
           'DQ_ID_EMAIL_SCORE', 'Missing/invalid id, email or satisfaction score', OBJECT_CONSTRUCT(*)
    FROM RAW.SUPPORT
    WHERE TRIM(COALESCE(support_customer_id, '')) = ''
       OR TRIM(COALESCE(email, '')) = ''
       OR satisfaction_score NOT BETWEEN 0 AND 5
       OR NOT REGEXP_LIKE(COALESCE(email, ''), '^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$');
END;

-- -----------------------------------------------------------------------------
-- 5. SCD Type 2 (expire changed rows, insert new versions, close vanished)
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_SCD2
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_DQ
    COMMENT = 'Maintain CORE.DIM_CUSTOMER_SCD2'
AS
BEGIN
    MERGE INTO CORE.DIM_CUSTOMER_SCD2 t
    USING (SELECT * FROM CORE.V_CANONICAL_CUSTOMER) s
    ON t.master_customer_id = s.master_customer_id AND t.is_current = TRUE
    WHEN MATCHED AND t.record_hash <> s.record_hash THEN
        UPDATE SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE;

    INSERT INTO CORE.DIM_CUSTOMER_SCD2
        (customer_sk, master_customer_id, customer_name, email, phone, city, country,
         customer_status, is_deleted, valid_from, valid_to, is_current, record_hash, created_at)
    SELECT 'SK-' || UPPER(LEFT(SHA2(CONCAT_WS('|', s.master_customer_id, s.record_hash,
                  TO_VARCHAR(CURRENT_TIMESTAMP())), 256), 20)),
           s.master_customer_id, s.customer_name, s.email, s.phone, s.city, s.country,
           s.customer_status, FALSE, CURRENT_TIMESTAMP(), NULL, TRUE, s.record_hash,
           CURRENT_TIMESTAMP()
    FROM CORE.V_CANONICAL_CUSTOMER s
    WHERE NOT EXISTS (
        SELECT 1 FROM CORE.DIM_CUSTOMER_SCD2 t
        WHERE t.master_customer_id = s.master_customer_id AND t.is_current = TRUE
          AND t.record_hash = s.record_hash
    );

    -- every source record of the customer disappeared: close the current version
    UPDATE CORE.DIM_CUSTOMER_SCD2
    SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE
    WHERE is_current AND NOT is_deleted
      AND master_customer_id NOT IN (SELECT master_customer_id FROM CORE.V_IDENTITY_CURRENT);
END;

-- -----------------------------------------------------------------------------
-- 6. Reconciliation (source vs target counts per source system)
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_RECONCILE
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_SCD2
    COMMENT = 'Compare RAW source sets with CORE.CUSTOMER'
AS
BEGIN
    INSERT INTO AUDIT.RECONCILIATION_SUMMARY
    SELECT 'TASK_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS'), 'CRM',
           CURRENT_TIMESTAMP(), sc, tc, mc, sc - mc, tc - mc, 0,
           IFF(sc = mc AND tc = mc, 'PASSED', 'FAILED')
    FROM (
        SELECT (SELECT COUNT(DISTINCT crm_customer_id) FROM RAW.CRM
                WHERE crm_customer_id IS NOT NULL) AS sc,
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'CRM' AND NOT is_deleted) AS tc,
               (SELECT COUNT(*) FROM RAW.CRM r JOIN CORE.CUSTOMER c
                ON c.source_system = 'CRM' AND c.source_customer_id = r.crm_customer_id
                AND NOT c.is_deleted) AS mc
    );

    INSERT INTO AUDIT.RECONCILIATION_SUMMARY
    SELECT 'TASK_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS'), 'BILLING',
           CURRENT_TIMESTAMP(), sc, tc, mc, sc - mc, tc - mc, 0,
           IFF(sc = mc AND tc = mc, 'PASSED', 'FAILED')
    FROM (
        SELECT (SELECT COUNT(DISTINCT billing_customer_id) FROM RAW.BILLING
                WHERE billing_customer_id IS NOT NULL) AS sc,
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'BILLING' AND NOT is_deleted) AS tc,
               (SELECT COUNT(*) FROM RAW.BILLING r JOIN CORE.CUSTOMER c
                ON c.source_system = 'BILLING' AND c.source_customer_id = r.billing_customer_id
                AND NOT c.is_deleted) AS mc
    );

    INSERT INTO AUDIT.RECONCILIATION_SUMMARY
    SELECT 'TASK_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS'), 'SUPPORT',
           CURRENT_TIMESTAMP(), sc, tc, mc, sc - mc, tc - mc, 0,
           IFF(sc = mc AND tc = mc, 'PASSED', 'FAILED')
    FROM (
        SELECT (SELECT COUNT(DISTINCT support_customer_id) FROM RAW.SUPPORT
                WHERE support_customer_id IS NOT NULL) AS sc,
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'SUPPORT' AND NOT is_deleted) AS tc,
               (SELECT COUNT(*) FROM RAW.SUPPORT r JOIN CORE.CUSTOMER c
                ON c.source_system = 'SUPPORT' AND c.source_customer_id = r.support_customer_id
                AND NOT c.is_deleted) AS mc
    );
END;

-- -----------------------------------------------------------------------------
-- 7. Customer 360 mart
-- -----------------------------------------------------------------------------
CREATE TASK IF NOT EXISTS STAGING.TASK_CUSTOMER_360
    WAREHOUSE = DQ_PLATFORM_WH
    AFTER STAGING.TASK_RECONCILE
    COMMENT = 'Rebuild MART.CUSTOMER_360 from the current SCD2 dimension'
AS
BEGIN
    DELETE FROM MART.CUSTOMER_360;

    INSERT INTO MART.CUSTOMER_360
        (master_customer_id, customer_name, primary_email, phone, city, country,
         customer_status, total_invoices, total_paid, outstanding_amount, total_tickets,
         open_tickets, satisfaction_score, match_status, dq_status, source_count, built_at)
    SELECT d.master_customer_id, d.customer_name, d.email, d.phone, d.city, d.country,
           d.customer_status, b.total_invoices, b.total_paid, b.outstanding_amount,
           s.total_tickets, s.open_tickets, s.satisfaction_score,
           'MATCHED', 'PASS',
           (SELECT COUNT(*) FROM CORE.V_IDENTITY_CURRENT i
            WHERE i.master_customer_id = d.master_customer_id),
           CURRENT_TIMESTAMP()
    FROM CORE.DIM_CUSTOMER_SCD2 d
    LEFT JOIN (
        SELECT master_customer_id, MAX(total_invoices) AS total_invoices,
               MAX(total_paid) AS total_paid, MAX(outstanding_amount) AS outstanding_amount
        FROM CORE.V_IDENTITY_CURRENT WHERE source_system = 'BILLING'
        GROUP BY master_customer_id
    ) b ON b.master_customer_id = d.master_customer_id
    LEFT JOIN (
        SELECT master_customer_id, MAX(total_tickets) AS total_tickets,
               MAX(open_tickets) AS open_tickets, MAX(satisfaction_score) AS satisfaction_score
        FROM CORE.V_IDENTITY_CURRENT WHERE source_system = 'SUPPORT'
        GROUP BY master_customer_id
    ) s ON s.master_customer_id = d.master_customer_id
    WHERE d.is_current AND NOT d.is_deleted;
END;

-- -----------------------------------------------------------------------------
-- Start the task graph
-- Tasks are SUSPENDED by default. Resume children first, then the root, after
-- the warehouse exists and you have reviewed the scripts:
--
-- ALTER TASK STAGING.TASK_CUSTOMER_360 RESUME;
-- ALTER TASK STAGING.TASK_RECONCILE RESUME;
-- ALTER TASK STAGING.TASK_SCD2 RESUME;
-- ALTER TASK STAGING.TASK_DQ RESUME;
-- ALTER TASK STAGING.TASK_CDC_SUPPORT RESUME;
-- ALTER TASK STAGING.TASK_CDC_BILLING RESUME;
-- ALTER TASK STAGING.TASK_CDC_CRM RESUME;
--
-- Pause everything with:
-- ALTER TASK STAGING.TASK_CDC_CRM SUSPEND;
-- -----------------------------------------------------------------------------
