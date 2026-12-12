"""Unit tests: audit trail and observability."""

import pytest

from dq_platform import audit


def test_successful_stage_and_run_are_audited(con):
    audit.start_run(con, "run-1", "test")
    with audit.tracked_stage(con, "run-1", "ingest:CRM", "b001_initial") as info:
        info["records_in"] = 5
        info["records_out"] = 4
        info["details"] = "ok"
    audit.finish_run(con, "run-1", "SUCCESS", 1, None, {"example": True})

    run = con.execute("SELECT status, batches_processed, duration_seconds FROM audit.pipeline_runs").fetchone()
    assert run[0] == "SUCCESS" and run[1] == 1 and run[2] is not None
    stage = con.execute(
        "SELECT stage, status, records_in, records_out FROM audit.pipeline_stage_runs"
    ).fetchone()
    assert stage == ("ingest:CRM", "SUCCESS", 5, 4)


def test_failed_stage_is_audited_and_reraised(con):
    audit.start_run(con, "run-1", "test")
    with pytest.raises(ValueError):
        with audit.tracked_stage(con, "run-1", "quality", "b001_initial"):
            raise ValueError("boom")
    stage = con.execute("SELECT status FROM audit.pipeline_stage_runs").fetchone()
    assert stage[0] == "FAILED"
    failure = con.execute("SELECT stage, error_type, error_message FROM audit.failed_executions").fetchone()
    assert failure == ("quality", "ValueError", "boom")


def test_blocked_status_can_be_recorded(con):
    audit.start_run(con, "run-1", "test")
    with audit.tracked_stage(con, "run-1", "quality", "b001_initial") as info:
        info["status"] = "BLOCKED"
    assert con.execute("SELECT status FROM audit.pipeline_stage_runs").fetchone()[0] == "BLOCKED"
