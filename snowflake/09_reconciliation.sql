-- =============================================================================
-- 09_reconciliation.sql
-- Source-to-target reconciliation for Mode B.
--
-- Compares the distinct RAW source keys with the current CORE.CUSTOMER state:
--   source_count, target_count, matched, missing, unexpected, status.
-- The task in 05 performs the same measurement automatically.
--
-- Run manually: CALL AUDIT.SP_RECONCILE();
-- =============================================================================

USE DATABASE DQ_PLATFORM;

CREATE OR REPLACE PROCEDURE AUDIT.SP_RECONCILE()
RETURNS STRING
LANGUAGE SQL
AS
$$
BEGIN
    INSERT INTO AUDIT.RECONCILIATION_SUMMARY
        (run_id, source_system, executed_at, source_count, target_count, matched_count,
         missing_count, unexpected_count, mismatched_count, reconciliation_status)
    SELECT 'MANUAL_' || TO_VARCHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS'),
           source_system, CURRENT_TIMESTAMP(), sc, tc, mc, sc - mc, tc - mc, 0,
           IFF(sc = mc AND tc = mc, 'PASSED', 'FAILED')
    FROM (
        SELECT 'CRM' AS source_system,
               (SELECT COUNT(DISTINCT crm_customer_id) FROM RAW.CRM
                WHERE crm_customer_id IS NOT NULL) AS sc,
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'CRM' AND NOT is_deleted) AS tc,
               (SELECT COUNT(*) FROM RAW.CRM r JOIN CORE.CUSTOMER c
                ON c.source_system = 'CRM' AND c.source_customer_id = r.crm_customer_id
                AND NOT c.is_deleted) AS mc
        UNION ALL
        SELECT 'BILLING',
               (SELECT COUNT(DISTINCT billing_customer_id) FROM RAW.BILLING
                WHERE billing_customer_id IS NOT NULL),
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'BILLING' AND NOT is_deleted),
               (SELECT COUNT(*) FROM RAW.BILLING r JOIN CORE.CUSTOMER c
                ON c.source_system = 'BILLING' AND c.source_customer_id = r.billing_customer_id
                AND NOT c.is_deleted)
        UNION ALL
        SELECT 'SUPPORT',
               (SELECT COUNT(DISTINCT support_customer_id) FROM RAW.SUPPORT
                WHERE support_customer_id IS NOT NULL),
               (SELECT COUNT(*) FROM CORE.CUSTOMER
                WHERE source_system = 'SUPPORT' AND NOT is_deleted),
               (SELECT COUNT(*) FROM RAW.SUPPORT r JOIN CORE.CUSTOMER c
                ON c.source_system = 'SUPPORT' AND c.source_customer_id = r.support_customer_id
                AND NOT c.is_deleted)
    );

    RETURN 'Reconciliation completed';
END;
$$;

-- Inspect:
-- SELECT * FROM AUDIT.RECONCILIATION_SUMMARY ORDER BY executed_at DESC LIMIT 12;
