-- =============================================================================
-- 01_create_database.sql
-- OPTIONAL MODE B - Snowflake deployment package.
--
-- This script is NOT executed by the local project. It requires an
-- authenticated Snowflake account with CREATE DATABASE privileges.
-- Run the files 01..10 in order in a Snowflake worksheet / SnowSQL.
--
-- Create a database. IF NOT EXISTS makes the script idempotent and safe.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS DQ_PLATFORM
    DATA_RETENTION_TIME_IN_DAYS = 1
    COMMENT = 'Multi-source data quality, CDC and reconciliation platform (portfolio project)';

USE DATABASE DQ_PLATFORM;

-- -----------------------------------------------------------------------------
-- Low-cost warehouse recommendation (NOT created automatically)
--
-- X-SMALL, auto-suspend after 60 seconds, auto-resume on use and initially
-- suspended. For a demo workload this keeps credit consumption minimal.
-- Uncomment only when you are ready to deploy:
--
-- CREATE WAREHOUSE IF NOT EXISTS DQ_PLATFORM_WH
--     WITH WAREHOUSE_SIZE = 'XSMALL'
--          AUTO_SUSPEND = 60
--          AUTO_RESUME = TRUE
--          INITIALLY_SUSPENDED = TRUE
--          COMMENT = 'Small warehouse for the DQ platform demo tasks';
-- -----------------------------------------------------------------------------

-- Optional dedicated role (recommended in real deployments):
-- CREATE ROLE IF NOT EXISTS DQ_PLATFORM_ROLE;
-- GRANT USAGE ON WAREHOUSE DQ_PLATFORM_WH TO ROLE DQ_PLATFORM_ROLE;
-- GRANT USAGE ON DATABASE DQ_PLATFORM TO ROLE DQ_PLATFORM_ROLE;
-- GRANT ALL ON ALL SCHEMAS IN DATABASE DQ_PLATFORM TO ROLE DQ_PLATFORM_ROLE;
