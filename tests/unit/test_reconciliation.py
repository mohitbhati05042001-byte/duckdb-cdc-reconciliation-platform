"""Unit tests: source-to-target reconciliation."""

from datetime import datetime

from dq_platform.reconciliation import reconcile_source
from helpers import billing_record, crm_record, load_batch, quarantined, silver_row

BATCH = "b001_initial"


def _crm_silver(con, customer_id: str, **fields):
    values = {"first_name": "Test", "last_name": "User", "email": f"{customer_id.lower()}@example.com",
              "phone": "919876543210", "city": "Mumbai", "country": "India",
              "customer_status": "ACTIVE", "source_updated_at": datetime(2025, 1, 2, 10, 0)}
    values.update(fields)
    silver_row(con, "CRM", customer_id, **values)


def test_exact_match_passes(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.status == "PASSED"
    assert (result.missing, result.unexpected, result.mismatched, result.duplicates) == (0, 0, 0, 0)


def test_missing_record_detected(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001"), crm_record("CRM-000002")])
    _crm_silver(con, "CRM-000001")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.missing == 1 and result.status == "FAILED"
    assert con.execute(
        "SELECT count(*) FROM reconciliation.row_results WHERE category = 'MISSING'"
    ).fetchone()[0] == 1


def test_field_mismatch_detected(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001", email="different@example.com")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.mismatched == 1 and result.status == "FAILED"
    assert con.execute(
        "SELECT count(*) FROM reconciliation.row_results WHERE category = 'MISMATCH' AND field_name = 'email'"
    ).fetchone()[0] == 1


def test_case_and_whitespace_do_not_cause_mismatch(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email="Test@Example.com ", city=" Mumbai ")])
    _crm_silver(con, "CRM-000001", email="test@example.com", city="mumbai")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.mismatched == 0


def test_unexpected_record_detected(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001")
    _crm_silver(con, "CRM-000099", email="extra@example.com")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.unexpected == 1 and result.status == "FAILED"


def test_quarantined_record_is_explained(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001")
    quarantined(con, BATCH, "CRM", "CRM-000001")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.explained == 1 and result.unexpected == 0
    assert result.status == "WARNING"


def test_explained_duplicates_are_warnings(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000003"), crm_record("CRM-000003", email="dup@example.com")])
    _crm_silver(con, "CRM-000003")
    quarantined(con, BATCH, "CRM", "CRM-000003")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.duplicates == 1 and result.explained >= 1
    assert result.status == "WARNING"


def test_unexplained_duplicates_fail(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000003"), crm_record("CRM-000003", email="dup@example.com")])
    _crm_silver(con, "CRM-000003")
    result = reconcile_source(con, settings, BATCH, "CRM")
    assert result.duplicates == 1 and result.status == "FAILED"


def test_billing_aggregate_is_compared(con, settings):
    load_batch(con, BATCH, "BILLING", [
        billing_record("BIL-000001", outstanding_amount="10.00", crm_reference_id=""),
        billing_record("BIL-000002", outstanding_amount="20.00", crm_reference_id=""),
    ])
    silver_row(con, "BILLING", "BIL-000001", customer_name="Test User", email="test@example.com",
               phone="919876543211", total_invoices=3, total_paid=300.0, outstanding_amount=10.0,
               last_payment_date=datetime(2025, 1, 1).date())
    silver_row(con, "BILLING", "BIL-000002", customer_name="Test User", email="test@example.com",
               phone="919876543211", total_invoices=3, total_paid=300.0, outstanding_amount=20.0,
               last_payment_date=datetime(2025, 1, 1).date())
    result = reconcile_source(con, settings, BATCH, "BILLING")
    assert result.aggregate_source == result.aggregate_target == 30.0
    assert result.status == "PASSED"


def test_missing_column_fails(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001")
    con.execute(
        "INSERT INTO bronze.schema_drift (drift_id, batch_id, source_system, drift_type, column_name, "
        "details, detected_at) VALUES ('x', ?, 'CRM', 'MISSING_COLUMN', 'country', 'x', ?)",
        [BATCH, datetime.now()],
    )
    assert reconcile_source(con, settings, BATCH, "CRM").status == "FAILED"


def test_reconciliation_is_idempotent(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    _crm_silver(con, "CRM-000001")
    first = reconcile_source(con, settings, BATCH, "CRM")
    second = reconcile_source(con, settings, BATCH, "CRM")
    assert first == second
    assert con.execute("SELECT count(*) FROM reconciliation.summary").fetchone()[0] == 1
