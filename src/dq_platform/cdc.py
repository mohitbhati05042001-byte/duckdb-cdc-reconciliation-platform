"""Local CDC engine.

Two clearly separated implementations exist in this project:

* LOCAL (this module): deterministic change batches are FULL snapshots; the
  engine derives INSERT / UPDATE / DELETE events by diffing consecutive
  snapshots, stores them in an event log with previous/current values and
  applies them to SILVER inside a transaction. This is *simulated* CDC driven
  by snapshot comparison, not a database transaction log.
* SNOWFLAKE (snowflake/ directory): genuine Snowflake Streams + Tasks with
  METADATA$ACTION / METADATA$ISUPDATE and MERGE processing.

Event ids are deterministic, so replaying a batch never duplicates events.
Applying an event and marking it processed happen in the same transaction: an
interruption leaves the event PENDING and the target unchanged.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import date, datetime

import duckdb

from .config import SOURCE_COLUMNS, SOURCE_PK, SOURCE_SYSTEMS
from .db import transaction
from .normalization import parse_number
from .quality import record_quality_status

log = logging.getLogger(__name__)

BRONZE_TABLE = {"CRM": "bronze.crm", "BILLING": "bronze.billing", "SUPPORT": "bronze.support"}


@dataclass
class CdcBatchResult:
    batch_id: str
    insert_events: int = 0
    update_events: int = 0
    delete_events: int = 0
    applied: int = 0
    rejected: int = 0
    pending: int = 0
    failed: int = 0


def _to_timestamp(value: object) -> datetime | None:
    if value is None or str(value).strip() == "":
        return None
    try:
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        return parsed.replace(tzinfo=None)
    except ValueError:
        return None


def _to_date(value: object) -> date | None:
    if value is None or str(value).strip() == "":
        return None
    try:
        return date.fromisoformat(str(value).strip()[:10])
    except ValueError:
        return None


def _to_int(value: object) -> int | None:
    number = parse_number(value)
    return int(number) if number is not None else None


def _to_float(value: object) -> float | None:
    return parse_number(value)


def _snapshot(con: duckdb.DuckDBPyConnection, batch_id: str, source: str) -> dict[str, dict]:
    """Deduplicated snapshot (last row wins) keyed by trimmed primary key.

    Rows without a primary key cannot produce CDC events; they are quarantined
    by the quality engine and reported there.
    """
    columns = SOURCE_COLUMNS[source]
    rows = con.execute(
        f"SELECT _row_number, {', '.join(columns)} FROM {BRONZE_TABLE[source]} "
        "WHERE _batch_id = ? ORDER BY _row_number",
        [batch_id],
    ).fetchall()
    pk = SOURCE_PK[source]
    snapshot: dict[str, dict] = {}
    for row in rows:
        record = dict(zip(columns, row[1:]))
        key = (record.get(pk) or "").strip()
        if key:
            snapshot[key] = record
    return snapshot


def _row_hash(record: dict) -> str:
    payload = json.dumps(record, sort_keys=True, default=str)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def _previous_batch(con: duckdb.DuckDBPyConnection, batch_id: str, source: str) -> str | None:
    row = con.execute(
        "SELECT batch_id FROM bronze.ingestion_batches WHERE source_system = ? AND status = 'SUCCESS' "
        "AND batch_id < ? ORDER BY batch_id DESC LIMIT 1",
        [source, batch_id],
    ).fetchone()
    return row[0] if row else None


def derive_events(con: duckdb.DuckDBPyConnection, batch_id: str) -> CdcBatchResult:
    """Diff the batch snapshot against the previous snapshot and log events."""
    result = CdcBatchResult(batch_id)
    now = datetime.now()
    with transaction(con):
        for source in SOURCE_SYSTEMS:
            previous_batch = _previous_batch(con, batch_id, source)
            current = _snapshot(con, batch_id, source)
            previous = _snapshot(con, previous_batch, source) if previous_batch else {}
            events: list[tuple] = []
            for record_id in sorted(current):
                record = current[record_id]
                if record_id not in previous:
                    operation, prev_values = "INSERT", None
                elif _row_hash(record) != _row_hash(previous[record_id]):
                    operation, prev_values = "UPDATE", previous[record_id]
                else:
                    continue
                event_id = hashlib.sha1(
                    f"{source}|{record_id}|{operation}|{batch_id}|"
                    f"{_row_hash(prev_values) if prev_values else ''}|{_row_hash(record)}".encode()
                ).hexdigest()[:32]
                events.append((event_id, batch_id, source, record_id, operation,
                               json.dumps(prev_values) if prev_values else None,
                               json.dumps(record), now, "PENDING", now))
            for record_id in sorted(set(previous) - set(current)):
                record = previous[record_id]
                event_id = hashlib.sha1(
                    f"{source}|{record_id}|DELETE|{batch_id}|{_row_hash(record)}|".encode()
                ).hexdigest()[:32]
                events.append((event_id, batch_id, source, record_id, "DELETE",
                               json.dumps(record), None, now, "PENDING", now))
            if events:
                con.executemany(
                    "INSERT INTO silver.cdc_events (event_id, batch_id, source_system, source_record_id, "
                    "operation, previous_values, current_values, event_timestamp, status, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
                    events,
                )
            counts = con.execute(
                "SELECT operation, count(*) FROM silver.cdc_events WHERE batch_id = ? AND source_system = ? "
                "GROUP BY operation", [batch_id, source]
            ).fetchall()
            count_map = dict(counts)
            result.insert_events += count_map.get("INSERT", 0)
            result.update_events += count_map.get("UPDATE", 0)
            result.delete_events += count_map.get("DELETE", 0)
    return result


def _silver_values(source: str, record_id: str, values: dict) -> dict:
    fields: dict[str, object] = {
        "source_system": source,
        "source_customer_id": record_id,
        "crm_reference_id": None,
        "first_name": None, "last_name": None, "customer_name": None,
        "email": values.get("email"), "phone": values.get("phone"),
        "city": None, "country": None, "customer_status": None,
        "total_invoices": None, "total_paid": None, "outstanding_amount": None,
        "last_payment_date": None,
        "total_tickets": None, "resolved_tickets": None, "open_tickets": None,
        "last_ticket_date": None, "satisfaction_score": None,
        "source_updated_at": _to_timestamp(values.get("updated_at")),
    }
    if source == "CRM":
        fields.update({
            "first_name": values.get("first_name"), "last_name": values.get("last_name"),
            "city": values.get("city"), "country": values.get("country"),
            "customer_status": values.get("customer_status"),
        })
    elif source == "BILLING":
        fields.update({
            "crm_reference_id": values.get("crm_reference_id"),
            "customer_name": values.get("customer_name"),
            "total_invoices": _to_int(values.get("total_invoices")),
            "total_paid": _to_float(values.get("total_paid")),
            "outstanding_amount": _to_float(values.get("outstanding_amount")),
            "last_payment_date": _to_date(values.get("last_payment_date")),
        })
    else:
        fields.update({
            "customer_name": values.get("customer_name"),
            "total_tickets": _to_int(values.get("total_tickets")),
            "resolved_tickets": _to_int(values.get("resolved_tickets")),
            "open_tickets": _to_int(values.get("open_tickets")),
            "last_ticket_date": _to_date(values.get("last_ticket_date")),
            "satisfaction_score": _to_float(values.get("satisfaction_score")),
        })
    return fields


SILVER_COLUMNS = [
    "source_system", "source_customer_id", "crm_reference_id", "first_name", "last_name",
    "customer_name", "email", "phone", "city", "country", "customer_status",
    "total_invoices", "total_paid", "outstanding_amount", "last_payment_date",
    "total_tickets", "resolved_tickets", "open_tickets", "last_ticket_date",
    "satisfaction_score", "source_updated_at", "data_quality_status", "is_deleted",
    "last_batch_id", "last_event_id", "applied_at",
]
_UPSERT_SQL = (
    f"INSERT INTO silver.customers ({', '.join(SILVER_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in SILVER_COLUMNS)}) "
    "ON CONFLICT (source_system, source_customer_id) DO UPDATE SET "
    + ", ".join(f"{col} = excluded.{col}" for col in SILVER_COLUMNS[2:])
)


def apply_events(con: duckdb.DuckDBPyConnection, batch_id: str) -> CdcBatchResult:
    """Apply PENDING events of a batch to SILVER in a single transaction."""
    result = CdcBatchResult(batch_id)
    events = con.execute(
        "SELECT event_id, source_system, source_record_id, operation, current_values "
        "FROM silver.cdc_events WHERE batch_id = ? AND status = 'PENDING' "
        "ORDER BY source_system, source_record_id, operation", [batch_id]
    ).fetchall()
    now = datetime.now()
    with transaction(con):
        for event_id, source, record_id, operation, current_values in events:
            if operation == "DELETE":
                con.execute(
                    "UPDATE silver.customers SET is_deleted = TRUE, last_batch_id = ?, last_event_id = ?, "
                    "applied_at = ? WHERE source_system = ? AND source_customer_id = ?",
                    [batch_id, event_id, now, source, record_id],
                )
                status, reason = "APPLIED", None
            else:
                quality_status, reason = record_quality_status(con, batch_id, source, record_id)
                if quality_status == "QUARANTINED":
                    status = "REJECTED"
                else:
                    values = _silver_values(source, record_id, json.loads(current_values))
                    values["data_quality_status"] = "WARNING" if quality_status == "WARNING" else "PASS"
                    values["is_deleted"] = False
                    values["last_batch_id"] = batch_id
                    values["last_event_id"] = event_id
                    values["applied_at"] = now
                    con.execute(_UPSERT_SQL, [values[col] for col in SILVER_COLUMNS])
                    status = "APPLIED"
            con.execute(
                "UPDATE silver.cdc_events SET status = ?, reject_reason = ?, processed_at = ? "
                "WHERE event_id = ?",
                [status, reason, now, event_id],
            )
            if status == "APPLIED":
                result.applied += 1
            else:
                result.rejected += 1
    return result


def process_batch(con: duckdb.DuckDBPyConnection, batch_id: str) -> CdcBatchResult:
    """Derive + apply + audit a batch. Safe to call repeatedly."""
    derived = derive_events(con, batch_id)
    applied = apply_events(con, batch_id)
    now = datetime.now()
    for source in SOURCE_SYSTEMS:
        counts = con.execute(
            "SELECT operation, count(*) FROM silver.cdc_events WHERE batch_id = ? AND source_system = ? "
            "GROUP BY operation", [batch_id, source]
        ).fetchall()
        count_map = dict(counts)
        status_counts = dict(con.execute(
            "SELECT status, count(*) FROM silver.cdc_events WHERE batch_id = ? AND source_system = ? "
            "GROUP BY status", [batch_id, source]
        ).fetchall())
        con.execute(
            "INSERT INTO silver.cdc_audit (batch_id, source_system, insert_events, update_events, "
            "delete_events, applied, rejected, pending, failed, processed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (batch_id, source_system) DO UPDATE SET "
            "insert_events = excluded.insert_events, update_events = excluded.update_events, "
            "delete_events = excluded.delete_events, applied = excluded.applied, "
            "rejected = excluded.rejected, pending = excluded.pending, failed = excluded.failed, "
            "processed_at = excluded.processed_at",
            [batch_id, source, count_map.get("INSERT", 0), count_map.get("UPDATE", 0),
             count_map.get("DELETE", 0), status_counts.get("APPLIED", 0),
             status_counts.get("REJECTED", 0), status_counts.get("PENDING", 0),
             status_counts.get("FAILED", 0), now],
        )
    result = CdcBatchResult(
        batch_id,
        insert_events=derived.insert_events,
        update_events=derived.update_events,
        delete_events=derived.delete_events,
        applied=applied.applied,
        rejected=applied.rejected,
    )
    totals = con.execute(
        "SELECT count(*) FILTER (WHERE status = 'PENDING'), count(*) FILTER (WHERE status = 'FAILED') "
        "FROM silver.cdc_events WHERE batch_id = ?", [batch_id]
    ).fetchone()
    result.pending, result.failed = totals
    log.info("CDC batch processed", extra={
        "batch": batch_id, "inserts": result.insert_events, "updates": result.update_events,
        "deletes": result.delete_events, "applied": result.applied, "rejected": result.rejected,
    })
    return result
