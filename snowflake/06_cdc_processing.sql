-- =============================================================================
-- 06_cdc_processing.sql
-- Manual / replayable CDC processing logic for Mode B.
--
-- The automated task graph in 05 already applies these MERGE statements. This
-- file is the documented, runnable version you can execute by hand in a
-- worksheet (inside an explicit transaction) to understand or replay CDC.
--
-- HOW SNOWFLAKE STREAMS REPRESENT CHANGES
--   INSERT : METADATA$ACTION='INSERT', METADATA$ISUPDATE=FALSE
--   UPDATE : two rows for the same METADATA$ROW_ID
--            METADATA$ACTION='DELETE', METADATA$ISUPDATE=TRUE  (old values)
--            METADATA$ACTION='INSERT', METADATA$ISUPDATE=TRUE  (new values)
--   DELETE : METADATA$ACTION='DELETE', METADATA$ISUPDATE=FALSE
--
-- A stream's offset advances when it is consumed by a DML statement. Querying
-- it more than once inside the SAME transaction returns the same rows, which
-- is why the MERGE and the optional audit insert below are wrapped in
-- BEGIN .. COMMIT.
--
-- This is fundamentally different from the local implementation, where Python
-- diffs two full CSV snapshots and stores explicit events in
-- silver.cdc_events. A Snowflake Stream is backed by table versioning.
-- =============================================================================

USE DATABASE DQ_PLATFORM;

-- -----------------------------------------------------------------------------
-- CRM
-- -----------------------------------------------------------------------------
BEGIN;

-- Optional audit of the raw change set (readable multiple times in this txn):
INSERT INTO STAGING.CDC_EVENTS
    (event_id, source_system, source_record_id, operation, previous_values,
     current_values, status)
SELECT UUID_STRING(), 'CRM', crm_customer_id,
       METADATA$ACTION || IFF(METADATA$ISUPDATE, '_UPDATE', ''),
       NULL, OBJECT_CONSTRUCT('email', email, 'city', city, 'updated_at', updated_at),
       'LOGGED'
FROM RAW.CRM_STREAM;

MERGE INTO CORE.CUSTOMER t
USING (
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

COMMIT;

-- -----------------------------------------------------------------------------
-- BILLING (same pattern, different columns)
-- -----------------------------------------------------------------------------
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
-- SUPPORT
-- -----------------------------------------------------------------------------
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
               satisfaction_score = s.satisfaction_score, source_updated_at = s.updated_at,
               is_deleted = FALSE, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT' AND NOT s.METADATA$ISUPDATE THEN
    INSERT (source_system, source_customer_id, customer_name, email, total_tickets,
            resolved_tickets, open_tickets, last_ticket_date, satisfaction_score,
            source_updated_at)
    VALUES ('SUPPORT', s.support_customer_id, s.customer_name, s.email, s.total_tickets,
            s.resolved_tickets, s.open_tickets, s.last_ticket_date, s.satisfaction_score,
            s.updated_at);

-- Verify:
-- SELECT source_system, COUNT(*) FROM CORE.CUSTOMER GROUP BY 1 ORDER BY 1;
