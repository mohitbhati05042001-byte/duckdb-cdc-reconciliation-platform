-- =============================================================================
-- 07_scd_type2.sql
-- SCD Type 2 for CORE.DIM_CUSTOMER_SCD2 (Mode B).
--
-- The task in 05 performs the core MERGE + INSERT. This procedure is the
-- complete, manually runnable version including delete tombstones:
--
--   * changed attributes -> expire current row (valid_to, is_current=FALSE)
--                           and insert a new current version
--   * unchanged          -> no action (record_hash equality => idempotent)
--   * customer deleted    -> expire current row and insert a tombstone
--                           (is_deleted=TRUE, customer_status='DELETED')
--   * customer returns    -> tombstone is expired, new active row inserted
--
-- Run manually:  CALL CORE.SP_SCD2();
-- =============================================================================

USE DATABASE DQ_PLATFORM;

CREATE OR REPLACE PROCEDURE CORE.SP_SCD2()
RETURNS STRING
LANGUAGE SQL
AS
$$
BEGIN
    -- 1) expire versions whose canonical attributes changed
    MERGE INTO CORE.DIM_CUSTOMER_SCD2 t
    USING (SELECT * FROM CORE.V_CANONICAL_CUSTOMER) s
    ON t.master_customer_id = s.master_customer_id AND t.is_current = TRUE
    WHEN MATCHED AND t.record_hash <> s.record_hash THEN
        UPDATE SET valid_to = CURRENT_TIMESTAMP(), is_current = FALSE;

    -- 2) insert new current versions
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

    -- 3) tombstone for customers whose every source record disappeared
    INSERT INTO CORE.DIM_CUSTOMER_SCD2
        (customer_sk, master_customer_id, customer_name, email, phone, city, country,
         customer_status, is_deleted, valid_from, valid_to, is_current, record_hash, created_at)
    SELECT 'SK-' || UPPER(LEFT(SHA2(CONCAT_WS('|', h.master_customer_id, 'DELETED',
                  TO_VARCHAR(CURRENT_TIMESTAMP())), 256), 20)),
           h.master_customer_id, h.customer_name, h.email, h.phone, h.city, h.country,
           'DELETED', TRUE, CURRENT_TIMESTAMP(), NULL, TRUE,
           SHA2(CONCAT_WS('|', h.master_customer_id, COALESCE(h.customer_name, ''),
                 COALESCE(h.email, ''), COALESCE(h.phone, ''), COALESCE(h.city, ''),
                 COALESCE(h.country, ''), 'DELETED'), 256),
           CURRENT_TIMESTAMP()
    FROM CORE.DIM_CUSTOMER_SCD2 h
    WHERE NOT h.is_current AND NOT h.is_deleted
      AND NOT EXISTS (
          SELECT 1 FROM CORE.DIM_CUSTOMER_SCD2 c
          WHERE c.master_customer_id = h.master_customer_id AND c.is_current
      )
      AND h.valid_to = (
          SELECT MAX(x.valid_to) FROM CORE.DIM_CUSTOMER_SCD2 x
          WHERE x.master_customer_id = h.master_customer_id
      );

    RETURN 'SCD2 completed';
END;
$$;

-- Example of the demonstration customer (same scenario as the local pipeline):
-- SELECT master_customer_id, email, city, valid_from, valid_to, is_current
-- FROM CORE.DIM_CUSTOMER_SCD2
-- WHERE master_customer_id = (
--     SELECT master_customer_id FROM CORE.V_IDENTITY_CURRENT
--     WHERE source_customer_id = 'CRM-000008' LIMIT 1)
-- ORDER BY valid_from;

-- Invariant check: exactly one current version per master.
-- SELECT master_customer_id, COUNT(*) FROM CORE.DIM_CUSTOMER_SCD2
-- WHERE is_current GROUP BY 1 HAVING COUNT(*) > 1;
