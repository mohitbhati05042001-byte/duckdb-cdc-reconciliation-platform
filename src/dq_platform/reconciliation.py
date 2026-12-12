"""Source-to-target reconciliation between BRONZE source snapshots and SILVER.

For every source system and batch the framework performs:
  A. record-count reconciliation          E. field-level comparison
  B. primary-key reconciliation           F. duplicate detection
  C. missing-record detection             G. aggregate-value reconciliation
  D. unexpected-record detection          H. schema reconciliation

Target = current (non-deleted) SILVER rows. Source = clean (non-quarantined)
deduplicated rows of the batch snapshot. Records that are quarantined are
reported as *explained* differences, never hidden.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime

import duckdb

from .config import SOURCE_COLUMNS, SOURCE_PK, Settings
from .db import transaction
from .normalization import (
    is_valid_date,
    normalize_email,
    normalize_phone,
    normalize_text,
    parse_number,
)

log = logging.getLogger(__name__)

BRONZE_TABLE = {"CRM": "bronze.crm", "BILLING": "bronze.billing", "SUPPORT": "bronze.support"}

COMPARE_FIELDS: dict[str, list[tuple[str, str, str]]] = {
    "CRM": [
        ("email", "email", "email"), ("phone", "phone", "phone"),
        ("city", "city", "text"), ("country", "country", "text"),
        ("customer_status", "customer_status", "upper"),
        ("first_name", "first_name", "text"), ("last_name", "last_name", "text"),
    ],
    "BILLING": [
        ("email", "email", "email"), ("phone", "phone", "phone"),
        ("customer_name", "customer_name", "text"),
        ("total_invoices", "total_invoices", "int"),
        ("total_paid", "total_paid", "number"),
        ("outstanding_amount", "outstanding_amount", "number"),
        ("last_payment_date", "last_payment_date", "date"),
    ],
    "SUPPORT": [
        ("email", "email", "email"), ("customer_name", "customer_name", "text"),
        ("total_tickets", "total_tickets", "int"),
        ("resolved_tickets", "resolved_tickets", "int"),
        ("open_tickets", "open_tickets", "int"),
        ("satisfaction_score", "satisfaction_score", "number"),
    ],
}


@dataclass
class ReconciliationResult:
    batch_id: str
    source: str
    source_count: int
    target_count: int
    matched: int
    missing: int
    unexpected: int
    mismatched: int
    duplicates: int
    explained: int
    aggregate_source: float
    aggregate_target: float
    status: str


def _canon(value: object, kind: str) -> object:
    if value is None or str(value).strip() == "":
        return None
    if kind == "email":
        return normalize_email(value)
    if kind == "phone":
        return normalize_phone(value)
    if kind == "text":
        text = normalize_text(value)
        return text.lower() if text else None
    if kind == "upper":
        text = normalize_text(value)
        return text.upper() if text else None
    if kind == "int":
        number = parse_number(value)
        return int(number) if number is not None else None
    if kind == "number":
        number = parse_number(value)
        return round(number, 2) if number is not None else None
    if kind == "date":
        return str(value)[:10] if is_valid_date(value) else None
    return value


def _values_equal(left: object, right: object, kind: str, tolerance: float) -> bool:
    if kind == "number" and isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return abs(float(left) - float(right)) <= tolerance
    return left == right


def _raw_snapshot(con: duckdb.DuckDBPyConnection, batch_id: str, source: str) -> list[dict]:
    columns = SOURCE_COLUMNS[source]
    rows = con.execute(
        f"SELECT _row_number, {', '.join(columns)} FROM {BRONZE_TABLE[source]} "
        "WHERE _batch_id = ? ORDER BY _row_number",
        [batch_id],
    ).fetchall()
    return [dict(zip(["row_number", *columns], row)) for row in rows]


def _clean_snapshot(con: duckdb.DuckDBPyConnection, batch_id: str, source: str) -> dict[str, dict]:
    """Deduplicated rows of the batch that are not quarantined (last row wins)."""
    raw = _raw_snapshot(con, batch_id, source)
    quarantined = {
        row[0]
        for row in con.execute(
            "SELECT record_key FROM quarantine.records WHERE batch_id = ? AND source_system = ?",
            [batch_id, source],
        ).fetchall()
    }
    pk = SOURCE_PK[source]
    clean: dict[str, dict] = {}
    for record in raw:
        key = (record.get(pk) or "").strip()
        if not key or key in quarantined:
            continue
        clean[key] = record
    return clean


def reconcile_source(
    con: duckdb.DuckDBPyConnection,
    settings: Settings,
    batch_id: str,
    source: str,
    run_id: str | None = None,
    force: bool = False,
) -> ReconciliationResult:
    if not force:
        existing = con.execute(
            "SELECT source_count, target_count, matched_count, missing_count, unexpected_count, "
            "mismatched_count, duplicate_count, explained_count, aggregate_source, aggregate_target, status "
            "FROM reconciliation.summary WHERE batch_id = ? AND source_system = ?",
            [batch_id, source],
        ).fetchone()
        if existing:
            # Reconciliation is a measurement of a batch at its point in time.
            # Reusing the stored result keeps reruns idempotent (the target has
            # moved on since, so re-measuring would produce different numbers).
            return ReconciliationResult(batch_id, source, *existing)

    raw = _raw_snapshot(con, batch_id, source)
    clean = _clean_snapshot(con, batch_id, source)
    pk = SOURCE_PK[source]

    raw_counts: dict[str, int] = {}
    for record in raw:
        key = (record.get(pk) or "").strip()
        if key:
            raw_counts[key] = raw_counts.get(key, 0) + 1
    quarantined_keys = {
        row[0]
        for row in con.execute(
            "SELECT record_key FROM quarantine.records WHERE batch_id = ? AND source_system = ?",
            [batch_id, source],
        ).fetchall()
    }
    duplicates = sum(count - 1 for count in raw_counts.values() if count > 1)
    # duplicate rows whose key was quarantined are explained, not silent failures
    duplicates_explained = sum(
        count - 1 for key, count in raw_counts.items() if count > 1 and key in quarantined_keys
    )

    target_rows = con.execute(
        "SELECT * FROM silver.customers WHERE source_system = ? AND NOT is_deleted", [source]
    ).fetchall()
    target_columns = [d[0] for d in con.description]
    target: dict[str, dict] = {}
    for row in target_rows:
        record = dict(zip(target_columns, row))
        target[record["source_customer_id"]] = record

    source_ids, target_ids = set(clean), set(target)
    missing = source_ids - target_ids
    unexpected_ids = target_ids - source_ids
    matched = source_ids & target_ids

    explained = duplicates_explained
    unexpected: list[str] = []
    for source_id in sorted(unexpected_ids):
        if source_id in raw_counts:  # exists in raw source but was quarantined
            explained += 1
        else:
            unexpected.append(source_id)

    mismatched = 0
    row_results: list[tuple] = []
    for source_id in sorted(missing):
        row_results.append((batch_id, source, source_id, "MISSING", "", None, None,
                            "Source record missing from target"))
    for source_id in unexpected:
        row_results.append((batch_id, source, source_id, "UNEXPECTED", "", None, None,
                            "Target record has no clean source record"))
    for source_id in sorted(matched):
        src, tgt = clean[source_id], target[source_id]
        record_mismatch = False
        for source_field, target_field, kind in COMPARE_FIELDS[source]:
            left = _canon(src.get(source_field), kind)
            right = _canon(tgt.get(target_field), kind)
            if not _values_equal(left, right, kind, settings.amount_tolerance):
                record_mismatch = True
                row_results.append((batch_id, source, source_id, "MISMATCH", source_field,
                                    str(left)[:200], str(right)[:200], f"Normalized comparison ({kind})"))
        if record_mismatch:
            mismatched += 1

    aggregate_source = aggregate_target = 0.0
    if source == "BILLING":
        aggregate_source = round(sum(parse_number(r.get("outstanding_amount")) or 0.0
                                     for r in clean.values()), 2)
        # compare the same record set on both sides (quarantined rows excluded)
        aggregate_target = round(sum(float(target[i].get("outstanding_amount") or 0.0)
                                     for i in matched), 2)
    aggregate_ok = abs(aggregate_source - aggregate_target) <= settings.amount_tolerance

    missing_columns = con.execute(
        "SELECT COUNT(*) FROM bronze.schema_drift WHERE batch_id = ? AND source_system = ? "
        "AND drift_type = 'MISSING_COLUMN'", [batch_id, source]
    ).fetchone()[0]

    unexplained_duplicates = duplicates - duplicates_explained
    if missing_columns:
        status = "FAILED"
    elif missing or mismatched or unexplained_duplicates or unexpected or not aggregate_ok:
        status = "FAILED"
    elif explained:
        status = "WARNING"
    else:
        status = "PASSED"

    result = ReconciliationResult(
        batch_id, source, len(clean), len(target), len(matched), len(missing),
        len(unexpected), mismatched, duplicates, explained,
        aggregate_source, aggregate_target, status,
    )
    rec_id = hashlib.sha1(f"{batch_id}:{source}".encode()).hexdigest()[:24]
    with transaction(con):
        con.execute(
            "DELETE FROM reconciliation.summary WHERE batch_id = ? AND source_system = ?",
            [batch_id, source],
        )
        con.execute(
            "DELETE FROM reconciliation.row_results WHERE batch_id = ? AND source_system = ?",
            [batch_id, source],
        )
        con.execute(
            "INSERT INTO reconciliation.summary (rec_id, run_id, batch_id, source_system, source_count, "
            "target_count, matched_count, missing_count, unexpected_count, mismatched_count, duplicate_count, "
            "explained_count, aggregate_source, aggregate_target, status, executed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [rec_id, run_id, batch_id, source, result.source_count, result.target_count, result.matched,
             result.missing, result.unexpected, result.mismatched, result.duplicates, result.explained,
             result.aggregate_source, result.aggregate_target, result.status, datetime.now()],
        )
        if row_results:
            con.executemany(
                "INSERT INTO reconciliation.row_results (batch_id, source_system, record_key, category, "
                "field_name, source_value, target_value, detail) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT DO NOTHING",
                row_results,
            )
    log.info("reconciliation complete", extra={
        "batch": batch_id, "source": source, "status": status,
        "missing": result.missing, "unexpected": result.unexpected,
        "mismatched": result.mismatched, "explained": result.explained,
    })
    return result
