-- =============================================================================
-- 02_create_schemas.sql
-- Layered schemas mirroring the local DuckDB implementation:
--   RAW         landing tables loaded from the three source systems
--   STAGING     CDC event log / intermediate processing
--   CORE        cleansed customer state, identity map, SCD2 dimension
--   MART        analytics / Customer 360 views
--   QUALITY     quality summary and gate results
--   QUARANTINE  rejected records (never silently deleted)
--   AUDIT       pipeline runs, reconciliation results
-- =============================================================================

USE DATABASE DQ_PLATFORM;

CREATE SCHEMA IF NOT EXISTS RAW COMMENT = 'Landing tables for CRM, Billing and Support extracts';
CREATE SCHEMA IF NOT EXISTS STAGING COMMENT = 'CDC events and processing helpers';
CREATE SCHEMA IF NOT EXISTS CORE COMMENT = 'Cleansed customer state, identity map and SCD Type 2 dimension';
CREATE SCHEMA IF NOT EXISTS MART COMMENT = 'Analytics and Customer 360 views';
CREATE SCHEMA IF NOT EXISTS QUALITY COMMENT = 'Data quality rule results, summaries and gates';
CREATE SCHEMA IF NOT EXISTS QUARANTINE COMMENT = 'Records rejected by critical quality checks';
CREATE SCHEMA IF NOT EXISTS AUDIT COMMENT = 'Pipeline execution and reconciliation audit';

SHOW SCHEMAS IN DATABASE DQ_PLATFORM;
