"""Unified Customer 360 gold mart and source health aggregations.

Source precedence (documented): CRM is authoritative for contact and status
fields, Billing supplies financial attributes, Support supplies service
attributes. Values from records that failed CRITICAL quality checks never reach
this table because they are quarantined before SILVER.
"""

from __future__ import annotations

import logging
from datetime import datetime

import duckdb

from .db import transaction

log = logging.getLogger(__name__)

MATCH_PRIORITY = {
    "MATCHED_EMAIL": 5, "MATCHED_CRM_REFERENCE": 4, "MATCHED_PHONE": 3,
    "AMBIGUOUS": 2, "UNMATCHED": 1,
}


def build_customer_360(con: duckdb.DuckDBPyConnection) -> int:
    now = datetime.now()
    rows = con.execute(
        """
        WITH scd AS (
            SELECT * FROM gold.customer_scd2 WHERE is_current
        ),
        active AS (
            SELECT c.*, m.master_customer_id, m.match_status
            FROM silver.current_customers c
            JOIN silver.identity_map m USING (source_system, source_customer_id)
        ),
        match AS (
            SELECT master_customer_id,
                   arg_max(match_status, CASE match_status
                       WHEN 'MATCHED_EMAIL' THEN 5 WHEN 'MATCHED_CRM_REFERENCE' THEN 4
                       WHEN 'MATCHED_PHONE' THEN 3 WHEN 'AMBIGUOUS' THEN 2 ELSE 1 END) AS match_status,
                   count(*) AS source_count,
                   max(source_updated_at) AS last_updated_at,
                   CASE WHEN bool_or(data_quality_status = 'WARNING') THEN 'WARNING' ELSE 'PASS' END
                       AS data_quality_status
            FROM active GROUP BY master_customer_id
        ),
        billing AS (
            SELECT master_customer_id,
                   arg_max(total_invoices, source_updated_at) AS total_invoices,
                   arg_max(total_paid, source_updated_at) AS total_paid,
                   arg_max(outstanding_amount, source_updated_at) AS outstanding_amount,
                   arg_max(last_payment_date, source_updated_at) AS last_payment_date
            FROM active WHERE source_system = 'BILLING' GROUP BY master_customer_id
        ),
        support AS (
            SELECT master_customer_id,
                   arg_max(total_tickets, source_updated_at) AS total_tickets,
                   arg_max(resolved_tickets, source_updated_at) AS resolved_tickets,
                   arg_max(open_tickets, source_updated_at) AS open_tickets,
                   arg_max(satisfaction_score, source_updated_at) AS satisfaction_score,
                   arg_max(last_ticket_date, source_updated_at) AS last_ticket_date
            FROM active WHERE source_system = 'SUPPORT' GROUP BY master_customer_id
        )
        SELECT s.master_customer_id, s.customer_name, s.email, s.phone, s.city, s.country,
               s.customer_status,
               b.total_invoices, b.total_paid, b.outstanding_amount, b.last_payment_date,
               sup.total_tickets, sup.resolved_tickets, sup.open_tickets,
               sup.satisfaction_score, sup.last_ticket_date,
               COALESCE(m.match_status, 'UNMATCHED') AS match_status,
               COALESCE(m.data_quality_status, 'PASS') AS data_quality_status,
               COALESCE(m.source_count, 0) AS source_count,
               m.last_updated_at
        FROM scd s
        LEFT JOIN match m USING (master_customer_id)
        LEFT JOIN billing b USING (master_customer_id)
        LEFT JOIN support sup USING (master_customer_id)
        ORDER BY s.master_customer_id
        """
    ).fetchall()
    with transaction(con):
        con.execute("DELETE FROM gold.customer_360")
        if rows:
            con.executemany(
                "INSERT INTO gold.customer_360 (master_customer_id, customer_name, primary_email, phone, "
                "city, country, customer_status, total_invoices, total_paid, outstanding_amount, "
                "last_payment_date, total_tickets, resolved_tickets, open_tickets, satisfaction_score, "
                "last_ticket_date, match_status, data_quality_status, source_count, last_updated_at, built_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(*row, now) for row in rows],
            )
    log.info("customer 360 rebuilt", extra={"rows": len(rows)})
    return len(rows)
