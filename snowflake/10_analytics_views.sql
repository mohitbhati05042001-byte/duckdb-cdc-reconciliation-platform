-- =============================================================================
-- 10_analytics_views.sql
-- Business-facing MART views (Mode B).
-- All views are read-only and depend only on tables/procedures from 01-09.
-- =============================================================================

USE DATABASE DQ_PLATFORM;

-- Unified customer view ------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_CUSTOMER_360 AS
SELECT master_customer_id, customer_name, primary_email, phone, city, country,
       customer_status, total_invoices, total_paid, outstanding_amount,
       total_tickets, open_tickets, satisfaction_score, match_status,
       dq_status, source_count, built_at
FROM MART.CUSTOMER_360;

-- Portfolio overview ---------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_CUSTOMER_360_SUMMARY AS
SELECT customer_status,
       COUNT(*)                     AS customers,
       SUM(total_invoices)          AS invoices,
       SUM(total_paid)              AS paid,
       SUM(outstanding_amount)      AS outstanding,
       ROUND(AVG(satisfaction_score), 2) AS avg_satisfaction
FROM MART.CUSTOMER_360
GROUP BY customer_status;

-- Data quality trend ---------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_QUALITY_TREND AS
SELECT batch_id, source_system, total_records, invalid_records, quarantined,
       quality_score, critical_ratio, gate_status, executed_at
FROM QUALITY.DQ_SUMMARY
ORDER BY executed_at DESC;

-- Quarantine detail ----------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_QUARANTINE_DETAIL AS
SELECT quarantine_id, batch_id, source_system, record_key, rule_ids, reasons,
       quarantined_at
FROM QUARANTINE.RECORDS
ORDER BY quarantined_at DESC;

-- Reconciliation status ------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_RECONCILIATION_STATUS AS
SELECT source_system,
       reconciliation_status,
       COUNT(*)          AS runs,
       MAX(executed_at)  AS last_executed,
       SUM(missing_count) AS total_missing,
       SUM(unexpected_count) AS total_unexpected
FROM AUDIT.RECONCILIATION_SUMMARY
GROUP BY source_system, reconciliation_status
ORDER BY source_system, reconciliation_status;

-- SCD2 history ---------------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_SCD2_HISTORY AS
SELECT master_customer_id, customer_sk, customer_name, email, city,
       valid_from, valid_to, is_current, is_deleted
FROM CORE.DIM_CUSTOMER_SCD2
ORDER BY master_customer_id, valid_from;

-- One row per customer with version counts -----------------------------------
CREATE OR REPLACE VIEW MART.V_SCD2_CUSTOMER_SUMMARY AS
SELECT master_customer_id,
       COUNT(*)                                   AS versions,
       COUNT_IF(is_current)                        AS current_versions,
       COUNT_IF(is_deleted AND is_current)         AS deleted_customers,
       MIN(valid_from)                            AS first_seen,
       MAX(valid_from)                            AS last_changed
FROM CORE.DIM_CUSTOMER_SCD2
GROUP BY master_customer_id;

-- Source system health --------------------------------------------------------
CREATE OR REPLACE VIEW MART.V_SOURCE_HEALTH AS
SELECT c.source_system,
       COUNT(*)                                         AS records,
       COUNT_IF(c.is_deleted)                            AS deleted_records,
       (SELECT ROUND(AVG(quality_score), 2) FROM QUALITY.DQ_SUMMARY q
        WHERE q.source_system = c.source_system)         AS avg_quality_score,
       (SELECT MAX(reconciliation_status) FROM AUDIT.RECONCILIATION_SUMMARY r
        WHERE r.source_system = c.source_system)         AS reconciliation_status
FROM CORE.CUSTOMER c
GROUP BY c.source_system
ORDER BY c.source_system;
