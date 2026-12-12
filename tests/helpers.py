"""Shared builders for database-backed tests."""

from __future__ import annotations

import json
from datetime import datetime

import duckdb

from dq_platform.config import SOURCE_COLUMNS

BRONZE_TABLE = {"CRM": "bronze.crm", "BILLING": "bronze.billing", "SUPPORT": "bronze.support"}

SILVER_COLUMNS = [
    "source_system", "source_customer_id", "crm_reference_id", "first_name", "last_name",
    "customer_name", "email", "phone", "city", "country", "customer_status",
    "total_invoices", "total_paid", "outstanding_amount", "last_payment_date",
    "total_tickets", "resolved_tickets", "open_tickets", "last_ticket_date",
    "satisfaction_score", "source_updated_at", "data_quality_status", "is_deleted",
    "last_batch_id", "last_event_id", "applied_at",
]


def crm_record(customer_id: str, **overrides) -> dict:
    record = {
        "crm_customer_id": customer_id, "first_name": "Test", "last_name": "User",
        "email": f"{customer_id.lower()}@example.com", "phone": "+919876543210",
        "city": "Mumbai", "country": "India", "customer_status": "ACTIVE",
        "created_at": "2025-01-01 10:00:00", "updated_at": "2025-01-02 10:00:00",
    }
    record.update(overrides)
    return record


def billing_record(customer_id: str, **overrides) -> dict:
    record = {
        "billing_customer_id": customer_id, "crm_reference_id": "CRM-000001",
        "customer_name": "Test User", "email": "test@example.com", "phone": "+919876543211",
        "total_invoices": "3", "total_paid": "300.00", "outstanding_amount": "25.50",
        "last_payment_date": "2025-01-01", "updated_at": "2025-01-02 10:00:00",
    }
    record.update(overrides)
    return record


def support_record(customer_id: str, **overrides) -> dict:
    record = {
        "support_customer_id": customer_id, "customer_name": "Test User",
        "email": "test@example.com", "total_tickets": "4", "resolved_tickets": "3",
        "open_tickets": "1", "last_ticket_date": "2025-01-01", "satisfaction_score": "4.0",
        "updated_at": "2025-01-02 10:00:00",
    }
    record.update(overrides)
    return record


def register_batch(con: duckdb.DuckDBPyConnection, batch_id: str, source: str,
                   status: str = "SUCCESS", rows: int = 0) -> None:
    con.execute(
        "INSERT INTO bronze.ingestion_batches (batch_id, source_system, file_path, file_hash, row_count, "
        "status, run_id, started_at, finished_at) VALUES (?, ?, 'test.csv', 'hash', ?, ?, 'test', ?, ?) "
        "ON CONFLICT (batch_id, source_system) DO UPDATE SET status = excluded.status, "
        "row_count = excluded.row_count",
        [batch_id, source, rows, status, datetime.now(), datetime.now()],
    )


def load_batch(con: duckdb.DuckDBPyConnection, batch_id: str, source: str, rows: list[dict]) -> None:
    """Insert a raw snapshot directly into BRONZE (+ ingestion audit)."""
    columns = SOURCE_COLUMNS[source]
    now = datetime.now()
    if rows:
        params = []
        for row_number, row in enumerate(rows, start=1):
            values = [row.get(col) for col in columns]
            params.append(values + [batch_id, "test.csv", row_number, now, json.dumps(row, default=str)])
        con.executemany(
            f"INSERT INTO {BRONZE_TABLE[source]} ({', '.join(columns)}, _batch_id, _source_file, "
            f"_row_number, _ingested_at, _raw_row) VALUES ({', '.join('?' for _ in range(len(columns) + 5))})",
            params,
        )
    register_batch(con, batch_id, source, rows=len(rows))


def silver_row(con: duckdb.DuckDBPyConnection, source: str, source_id: str, **fields) -> None:
    values = {col: None for col in SILVER_COLUMNS}
    values.update({"source_system": source, "source_customer_id": source_id,
                   "data_quality_status": "PASS", "is_deleted": False})
    values.update(fields)
    con.execute(
        f"INSERT INTO silver.customers ({', '.join(SILVER_COLUMNS)}) "
        f"VALUES ({', '.join('?' for _ in SILVER_COLUMNS)}) "
        "ON CONFLICT (source_system, source_customer_id) DO UPDATE SET "
        + ", ".join(f"{col} = excluded.{col}" for col in SILVER_COLUMNS[2:]),
        [values[col] for col in SILVER_COLUMNS],
    )


def quarantined(con: duckdb.DuckDBPyConnection, batch_id: str, source: str, record_key: str) -> None:
    con.execute(
        "INSERT INTO quarantine.records (quarantine_id, batch_id, source_system, record_key, severity, "
        "rule_ids, reasons, raw_row, quarantined_at) VALUES (?, ?, ?, ?, 'CRITICAL', 'DQ003', 'invalid', "
        "'{}', ?) ON CONFLICT DO NOTHING",
        [f"{batch_id}:{source}:{record_key}", batch_id, source, record_key, datetime.now()],
    )
