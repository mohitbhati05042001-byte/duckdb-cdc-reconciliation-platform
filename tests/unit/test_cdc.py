"""Unit tests: local snapshot-based CDC."""

import pytest

from dq_platform import cdc as cdc_module
from dq_platform.cdc import process_batch
from helpers import crm_record, load_batch

B1, B2, B3, B4, B5 = "b001_initial", "b002_inserts", "b003_updates", "b004_deletes", "b005_invalid"


def event_counts(con, batch_id: str) -> dict:
    return dict(con.execute(
        "SELECT operation, count(*) FROM silver.cdc_events WHERE batch_id = ? GROUP BY 1", [batch_id]
    ).fetchall())


def silver_row(con, customer_id: str):
    return con.execute(
        "SELECT email, is_deleted FROM silver.customers WHERE source_system = 'CRM' AND source_customer_id = ?",
        [customer_id],
    ).fetchone()


def critical_failure(con, batch_id: str, record_key: str) -> None:
    con.execute(
        "INSERT INTO quality.dq_record_failures (batch_id, source_system, record_key, rule_id, severity, "
        "field_name, message, raw_row) VALUES (?, 'CRM', ?, 'DQ003', 'CRITICAL', 'email', 'invalid', '{}') "
        "ON CONFLICT DO NOTHING",
        [batch_id, record_key],
    )


def test_insert_update_delete_flow(con):
    load_batch(con, B1, "CRM", [crm_record("CRM-000001", email="a@example.com"),
                                crm_record("CRM-000002", email="b@example.com")])
    result = process_batch(con, B1)
    assert (result.insert_events, result.applied) == (2, 2)
    assert con.execute("SELECT count(*) FROM silver.customers").fetchone()[0] == 2

    load_batch(con, B2, "CRM", [crm_record("CRM-000001", email="a2@example.com"),
                                crm_record("CRM-000002", email="b@example.com"),
                                crm_record("CRM-000003", email="c@example.com")])
    result = process_batch(con, B2)
    assert event_counts(con, B2) == {"INSERT": 1, "UPDATE": 1}
    assert result.applied == 2
    assert silver_row(con, "CRM-000001")[0] == "a2@example.com"

    load_batch(con, B3, "CRM", [crm_record("CRM-000001", email="a2@example.com"),
                                crm_record("CRM-000003", email="c@example.com")])
    result = process_batch(con, B3)
    assert event_counts(con, B3) == {"DELETE": 1}
    assert silver_row(con, "CRM-000002")[1] is True


def test_replaying_a_batch_creates_no_duplicates(con):
    load_batch(con, B1, "CRM", [crm_record("CRM-000001")])
    process_batch(con, B1)
    events = con.execute("SELECT count(*) FROM silver.cdc_events").fetchone()[0]
    process_batch(con, B1)
    process_batch(con, B1)
    assert con.execute("SELECT count(*) FROM silver.cdc_events").fetchone()[0] == events
    assert con.execute("SELECT count(*) FROM silver.customers").fetchone()[0] == 1
    audit = con.execute("SELECT applied FROM silver.cdc_audit WHERE batch_id = ?", [B1]).fetchone()[0]
    assert audit == 1


def test_update_is_rejected_for_quarantined_record(con):
    load_batch(con, B1, "CRM", [crm_record("CRM-000001", email="good@example.com")])
    process_batch(con, B1)
    load_batch(con, B2, "CRM", [crm_record("CRM-000001", email="invalid")])
    critical_failure(con, B2, "CRM-000001")
    result = process_batch(con, B2)
    assert result.rejected == 1
    assert silver_row(con, "CRM-000001")[0] == "good@example.com"
    assert con.execute(
        "SELECT status FROM silver.cdc_events WHERE batch_id = ? AND operation = 'UPDATE'", [B2]
    ).fetchone()[0] == "REJECTED"


def test_apply_is_transactional(con, monkeypatch):
    load_batch(con, B1, "CRM", [crm_record("CRM-000001", email="first@example.com")])
    process_batch(con, B1)
    load_batch(con, B2, "CRM", [crm_record("CRM-000001", email="second@example.com")])

    def boom(*args, **kwargs):
        raise RuntimeError("simulated database interruption")

    monkeypatch.setattr(cdc_module, "_silver_values", boom)
    with pytest.raises(RuntimeError):
        process_batch(con, B2)
    assert silver_row(con, "CRM-000001")[0] == "first@example.com"
    assert con.execute(
        "SELECT status FROM silver.cdc_events WHERE batch_id = ?", [B2]
    ).fetchone()[0] == "PENDING"

    monkeypatch.undo()
    result = process_batch(con, B2)  # rerun after the interruption succeeds
    assert result.applied == 1
    assert silver_row(con, "CRM-000001")[0] == "second@example.com"


def test_delete_of_never_applied_record_is_a_noop(con):
    load_batch(con, B1, "CRM", [crm_record("CRM-000001")])
    load_batch(con, B2, "CRM", [])
    result = process_batch(con, B2)
    assert result.delete_events == 1
    assert result.failed == 0
    assert con.execute("SELECT count(*) FROM silver.customers").fetchone()[0] == 0


def test_blank_primary_key_rows_produce_no_events(con):
    load_batch(con, B1, "CRM", [crm_record(""), crm_record("CRM-000001")])
    process_batch(con, B1)
    assert con.execute("SELECT count(*) FROM silver.cdc_events").fetchone()[0] == 1
