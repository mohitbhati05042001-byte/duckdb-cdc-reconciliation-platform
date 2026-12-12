"""Idempotent CSV ingestion into the BRONZE layer with full audit trail.

Every ingestion is atomic: raw rows, schema-drift findings and the ingestion
audit row are committed in one transaction. Re-running an already-ingested
batch is a no-op (ALREADY_INGESTED) and never duplicates data.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb

from .config import SOURCE_COLUMNS, Settings
from .db import transaction

log = logging.getLogger(__name__)

BRONZE_TABLE = {"CRM": "bronze.crm", "BILLING": "bronze.billing", "SUPPORT": "bronze.support"}


@dataclass
class IngestResult:
    batch_id: str
    source: str
    status: str  # SUCCESS | ALREADY_INGESTED | FAILED
    rows_loaded: int = 0
    file_hash: str | None = None
    error: str | None = None


def _audit_failure(
    con: duckdb.DuckDBPyConnection,
    batch_id: str,
    source: str,
    path: Path | None,
    message: str,
    run_id: str | None,
) -> None:
    con.execute(
        """
        INSERT INTO bronze.ingestion_batches
            (batch_id, source_system, file_path, file_hash, row_count, status,
             error_message, run_id, started_at, finished_at)
        VALUES (?, ?, ?, NULL, 0, 'FAILED', ?, ?, ?, ?)
        ON CONFLICT (batch_id, source_system) DO UPDATE SET
            status = excluded.status, error_message = excluded.error_message,
            run_id = excluded.run_id, finished_at = excluded.finished_at
        """,
        [batch_id, source, str(path) if path else None, message, run_id,
         datetime.now(), datetime.now()],
    )


def ingest_source(
    con: duckdb.DuckDBPyConnection,
    settings: Settings,
    batch_id: str,
    source: str,
    csv_path: Path,
    run_id: str | None = None,
) -> IngestResult:
    """Ingest one CSV snapshot for one source system, idempotently."""
    csv_path = Path(csv_path)
    if not csv_path.exists():
        message = f"Source file not found: {csv_path}"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        log.error("ingestion failed", extra={"batch": batch_id, "source": source, "error": message})
        return IngestResult(batch_id, source, "FAILED", error=message)

    raw_bytes = csv_path.read_bytes()
    file_hash = hashlib.sha256(raw_bytes).hexdigest()
    existing = con.execute(
        "SELECT status, file_hash FROM bronze.ingestion_batches WHERE batch_id = ? AND source_system = ?",
        [batch_id, source],
    ).fetchone()
    if existing and existing[0] == "SUCCESS":
        if existing[1] == file_hash:
            log.info("batch already ingested - skipping", extra={"batch": batch_id, "source": source})
            return IngestResult(batch_id, source, "ALREADY_INGESTED", file_hash=file_hash)
        message = (
            "Batch was already ingested with different content (file hash mismatch). "
            "Refusing to double-load a changed file - use an explicit reset or a new batch id."
        )
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        message = f"File is not valid UTF-8: {exc}"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    if not text.strip():
        message = "Empty source file (0 bytes)"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    try:
        reader = csv.DictReader(text.splitlines())
        fieldnames = reader.fieldnames or []
        rows = list(reader)
    except csv.Error as exc:
        message = f"Malformed CSV: {exc}"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    if len(fieldnames) != len(set(fieldnames)):
        message = f"Duplicate column names in header: {fieldnames}"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)
    if not rows:
        message = "Source file contains a header but no data rows"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    expected = SOURCE_COLUMNS[source]
    missing = [col for col in expected if col not in fieldnames]
    extra = [col for col in fieldnames if col not in expected]

    started_at = datetime.now()
    table = BRONZE_TABLE[source]
    columns = expected + ["_batch_id", "_source_file", "_row_number", "_ingested_at", "_raw_row"]
    placeholders = ", ".join("?" for _ in columns)
    insert_sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"

    try:
        with transaction(con):
            con.executemany(
                insert_sql,
                [
                    [row.get(col) for col in expected]
                    + [batch_id, str(csv_path), row_number, started_at,
                       json.dumps({k: v for k, v in row.items() if k is not None})]
                    for row_number, row in enumerate(rows, start=1)
                ],
            )
            for col in missing:
                con.execute(
                    """
                    INSERT INTO bronze.schema_drift
                        (drift_id, batch_id, source_system, drift_type, column_name, details, detected_at)
                    VALUES (?, ?, ?, 'MISSING_COLUMN', ?, ?, ?)
                    ON CONFLICT DO NOTHING
                    """,
                    [f"{batch_id}:{source}:MISSING:{col}", batch_id, source, col,
                     "Expected column absent from source file", started_at],
                )
            for col in extra:
                con.execute(
                    """
                    INSERT INTO bronze.schema_drift
                        (drift_id, batch_id, source_system, drift_type, column_name, details, detected_at)
                    VALUES (?, ?, ?, 'EXTRA_COLUMN', ?, ?, ?)
                    ON CONFLICT DO NOTHING
                    """,
                    [f"{batch_id}:{source}:EXTRA:{col}", batch_id, source, col,
                     "Unexpected column present in source file (kept in _raw_row JSON)", started_at],
                )
            con.execute(
                """
                INSERT INTO bronze.ingestion_batches
                    (batch_id, source_system, file_path, file_hash, row_count, status,
                     error_message, run_id, started_at, finished_at)
                VALUES (?, ?, ?, ?, ?, 'SUCCESS', NULL, ?, ?, ?)
                ON CONFLICT (batch_id, source_system) DO UPDATE SET
                    file_path = excluded.file_path, file_hash = excluded.file_hash,
                    row_count = excluded.row_count, status = 'SUCCESS',
                    error_message = NULL, run_id = excluded.run_id,
                    started_at = excluded.started_at, finished_at = excluded.finished_at
                """,
                [batch_id, source, str(csv_path), file_hash, len(rows), run_id, started_at, datetime.now()],
            )
    except duckdb.Error as exc:
        message = f"Database error while ingesting: {exc}"
        _audit_failure(con, batch_id, source, csv_path, message, run_id)
        log.exception("ingestion database error")
        return IngestResult(batch_id, source, "FAILED", file_hash=file_hash, error=message)

    log.info(
        "ingested source file",
        extra={"batch": batch_id, "source": source, "rows": len(rows),
               "missing_columns": missing, "extra_columns": extra},
    )
    return IngestResult(batch_id, source, "SUCCESS", rows_loaded=len(rows), file_hash=file_hash)
