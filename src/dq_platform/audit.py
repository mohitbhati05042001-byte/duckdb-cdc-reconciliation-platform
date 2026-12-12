"""Pipeline audit and observability helpers.

Every value written here comes from an actual execution. Structured Python
logging is configured in logging_utils; secrets are never logged because local
mode has none.
"""

from __future__ import annotations

import contextlib
import json
import logging
import uuid
from collections.abc import Iterator
from datetime import datetime

import duckdb

log = logging.getLogger(__name__)


def start_run(con: duckdb.DuckDBPyConnection, run_id: str, mode: str) -> None:
    con.execute(
        "INSERT INTO audit.pipeline_runs (run_id, mode, status, started_at) VALUES (?, ?, 'RUNNING', ?)",
        [run_id, mode, datetime.now()],
    )


def finish_run(
    con: duckdb.DuckDBPyConnection,
    run_id: str,
    status: str,
    batches_processed: int,
    error_summary: str | None,
    summary: dict | None,
) -> None:
    started = con.execute("SELECT started_at FROM audit.pipeline_runs WHERE run_id = ?", [run_id]).fetchone()[0]
    finished = datetime.now()
    con.execute(
        "UPDATE audit.pipeline_runs SET status = ?, finished_at = ?, duration_seconds = ?, "
        "batches_processed = ?, error_summary = ?, summary_json = ? WHERE run_id = ?",
        [status, finished, (finished - started).total_seconds(), batches_processed,
         error_summary, json.dumps(summary, default=str) if summary else None, run_id],
    )


def record_stage(
    con: duckdb.DuckDBPyConnection,
    run_id: str,
    stage: str,
    status: str,
    started_at: datetime,
    batch_id: str | None = None,
    records_in: int = 0,
    records_out: int = 0,
    details: str | None = None,
) -> None:
    finished = datetime.now()
    con.execute(
        "INSERT INTO audit.pipeline_stage_runs (stage_id, run_id, batch_id, stage, status, started_at, "
        "finished_at, duration_seconds, records_in, records_out, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [uuid.uuid4().hex, run_id, batch_id, stage, status, started_at, finished,
         (finished - started_at).total_seconds(), records_in, records_out, details],
    )


def record_failure(
    con: duckdb.DuckDBPyConnection,
    run_id: str,
    stage: str,
    error: BaseException | str,
    batch_id: str | None = None,
) -> None:
    error_type = type(error).__name__ if isinstance(error, BaseException) else "PipelineError"
    message = str(error)[:2000]
    con.execute(
        "INSERT INTO audit.failed_executions (failure_id, run_id, stage, batch_id, error_type, "
        "error_message, occurred_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [uuid.uuid4().hex, run_id, stage, batch_id, error_type, message, datetime.now()],
    )
    log.error("stage failure", extra={"stage": stage, "batch": batch_id, "error": message})


@contextlib.contextmanager
def tracked_stage(
    con: duckdb.DuckDBPyConnection, run_id: str, stage: str, batch_id: str | None = None
) -> Iterator[dict]:
    """Record a stage execution; failures are audited and re-raised."""
    started = datetime.now()
    info: dict = {"records_in": 0, "records_out": 0, "details": None, "status": None}
    try:
        yield info
    except Exception as exc:
        record_stage(con, run_id, stage, "FAILED", started, batch_id,
                     info.get("records_in", 0), info.get("records_out", 0), str(exc)[:1000])
        record_failure(con, run_id, stage, exc, batch_id)
        raise
    else:
        record_stage(con, run_id, stage, info.get("status") or "SUCCESS", started, batch_id,
                     info.get("records_in", 0), info.get("records_out", 0), info.get("details"))
