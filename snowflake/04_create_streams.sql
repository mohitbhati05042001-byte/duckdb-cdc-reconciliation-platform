-- =============================================================================
-- 04_create_streams.sql
-- Genuine Snowflake Streams (Mode B).
--
-- A Stream is a native change-tracking object backed by table versioning. It
-- exposes METADATA$ACTION (INSERT/DELETE), METADATA$ISUPDATE and
-- METADATA$ROW_ID. It is NOT a simulated change log:
--   * an UPDATE appears as a DELETE row + an INSERT row, both with
--     METADATA$ISUPDATE = TRUE and the same METADATA$ROW_ID;
--   * a physical DELETE appears as a DELETE row with ISUPDATE = FALSE;
--   * consuming the stream in a DML statement advances its offset.
--
-- The local DuckDB implementation instead diffs full batch snapshots in
-- Python/SQL (snapshot-based CDC). Both are valid CDC techniques; only the
-- Snowflake one uses a database transaction log.
--
-- Streams are standard (delta) streams: APPEND_ONLY = FALSE.
-- Creating the first stream on a table automatically enables change tracking.
-- =============================================================================

USE DATABASE DQ_PLATFORM;

CREATE STREAM IF NOT EXISTS RAW.CRM_STREAM
    ON TABLE RAW.CRM
    APPEND_ONLY = FALSE
    COMMENT = 'CDC stream over the CRM landing table';

CREATE STREAM IF NOT EXISTS RAW.BILLING_STREAM
    ON TABLE RAW.BILLING
    APPEND_ONLY = FALSE
    COMMENT = 'CDC stream over the Billing landing table';

CREATE STREAM IF NOT EXISTS RAW.SUPPORT_STREAM
    ON TABLE RAW.SUPPORT
    APPEND_ONLY = FALSE
    COMMENT = 'CDC stream over the Support landing table';

-- Inspect the streams (TYPE = DELTA, STALE = false, MODE = DEFAULT):
SHOW STREAMS IN SCHEMA RAW;

-- Inspect stream contents (includes METADATA$ACTION / $ISUPDATE / $ROW_ID):
-- SELECT * FROM RAW.CRM_STREAM;
