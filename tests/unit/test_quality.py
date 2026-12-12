"""Unit tests: data quality rules, scoring, quarantine and idempotency."""

from datetime import datetime

import pytest

from dq_platform.quality import record_quality_status, run_quality
from helpers import billing_record, crm_record, load_batch, support_record

BATCH = "b001_initial"


def rule_failed(con, source: str, rule_id: str) -> int:
    row = con.execute(
        "SELECT failed FROM quality.dq_rule_results WHERE batch_id = ? AND source_system = ? AND rule_id = ?",
        [BATCH, source, rule_id],
    ).fetchone()
    return row[0] if row else 0


def summary(con, source: str):
    return con.execute(
        "SELECT total_records, valid_records, warning_records, invalid_records, quarantined_records, "
        "quality_score FROM quality.dq_summary WHERE batch_id = ? AND source_system = ?",
        [BATCH, source],
    ).fetchone()


def test_clean_cross_source_batch_scores_100(con, settings):
    common_email = "shared@example.com"
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email=common_email, first_name="Shared", last_name="User")])
    load_batch(con, BATCH, "BILLING", [billing_record("BIL-000001", email=common_email,
                                                      crm_reference_id="CRM-000001", customer_name="Shared User")])
    load_batch(con, BATCH, "SUPPORT", [support_record("SUP-000001", email=common_email, customer_name="Shared User")])
    result = run_quality(con, settings, BATCH, "run-test")
    assert result.gate_status == "PASSED"
    for source in ("CRM", "BILLING", "SUPPORT"):
        total, valid, warning, invalid, quarantined, score = summary(con, source)
        assert total == 1 and valid == 1 and invalid == 0 and quarantined == 0
        assert score == 100.0


def test_duplicate_primary_key_is_critical_and_quarantined(con, settings):
    load_batch(con, BATCH, "CRM", [
        crm_record("CRM-000001"),
        crm_record("CRM-000001", email="other@example.com"),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ001") == 2
    total, valid, warning, invalid, quarantined, score = summary(con, "CRM")
    assert total == 2 and invalid == 1 and quarantined == 1
    assert con.execute("SELECT count(*) FROM quarantine.records WHERE batch_id = ?", [BATCH]).fetchone()[0] == 1


def test_missing_customer_id(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ002") == 1
    assert summary(con, "CRM")[4] == 1


@pytest.mark.parametrize("email,rule", [
    ("bad-email", "DQ003"),
    ("", "DQ004"),
])
def test_email_rules(con, settings, email, rule):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email=email)])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", rule) == 1


def test_invalid_phone_and_missing_timestamp(con, settings):
    load_batch(con, BATCH, "CRM", [
        crm_record("CRM-000001", phone="abc", updated_at=""),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ007") == 1
    assert rule_failed(con, "CRM", "DQ011") == 1


def test_invalid_date(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", updated_at="not-a-date")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ006") == 1


def test_billing_numeric_rules(con, settings):
    load_batch(con, BATCH, "BILLING", [
        billing_record("BIL-000001", outstanding_amount="-250.00"),
        billing_record("BIL-000002", total_invoices="many"),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "BILLING", "DQ008") == 1
    assert rule_failed(con, "BILLING", "DQ009") == 1


def test_support_numeric_rules(con, settings):
    load_batch(con, BATCH, "SUPPORT", [support_record("SUP-000001", satisfaction_score="great")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "SUPPORT", "DQ009") == 1


def test_orphan_reference(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    load_batch(con, BATCH, "BILLING", [billing_record("BIL-000001", crm_reference_id="CRM-999999",
                                                      email="orphan@example.com")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "BILLING", "DQ014") == 1


def test_missing_source_record_informational(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email="lonely@example.com")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ015") == 1


def test_inconsistent_attributes(con, settings):
    email = "same@example.com"
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email=email, first_name="Alice", last_name="A")])
    load_batch(con, BATCH, "SUPPORT", [support_record("SUP-000001", email=email, customer_name="Bob B")])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ016") == 1
    assert rule_failed(con, "SUPPORT", "DQ016") == 1


def test_whitespace_and_capitalization_are_informational(con, settings):
    load_batch(con, BATCH, "CRM", [
        crm_record("CRM-000001", email="Mixed@Example.com", city=" Mumbai "),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ012") == 1
    assert rule_failed(con, "CRM", "DQ013") == 1
    assert summary(con, "CRM")[4] == 0  # not quarantined


def test_quality_score_formula(con, settings):
    # row1: valid email, no other sources -> DQ015 info (0.25)
    # row2: invalid email -> DQ003 warning AND DQ015 info -> max penalty 0.5
    # score = 100 * (1 - 0.75 / 2) = 62.5
    load_batch(con, BATCH, "CRM", [
        crm_record("CRM-000001", email="a@example.com"),
        crm_record("CRM-000002", email="bad"),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert summary(con, "CRM")[5] == 62.5


def test_quality_is_idempotent(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001", email="bad")])
    first = run_quality(con, settings, BATCH, "run-test")
    second = run_quality(con, settings, BATCH, "run-test")
    assert first.summaries["CRM"].quality_score == second.summaries["CRM"].quality_score
    assert con.execute(
        "SELECT count(*) FROM quality.dq_summary WHERE source_system = 'CRM'"
    ).fetchone()[0] == 1
    assert con.execute("SELECT count(*) FROM quality.dq_record_failures").fetchone()[0] == \
        con.execute("SELECT count(DISTINCT rule_id || record_key) FROM quality.dq_record_failures").fetchone()[0]


def test_quality_gate_blocks_when_threshold_exceeded(con):
    from dq_platform.config import load_settings

    strict = load_settings().with_(max_critical_ratio=0.0)
    load_batch(con, BATCH, "CRM", [crm_record("")])
    result = run_quality(con, strict, BATCH, "run-test")
    assert result.gate_status == "BLOCKED"
    assert con.execute("SELECT gate_status FROM quality.gate_results").fetchone()[0] == "BLOCKED"


def test_schema_drift_rules(con, settings):
    load_batch(con, BATCH, "CRM", [crm_record("CRM-000001")])
    con.execute(
        "INSERT INTO bronze.schema_drift (drift_id, batch_id, source_system, drift_type, column_name, "
        "details, detected_at) VALUES ('d1', ?, 'CRM', 'EXTRA_COLUMN', 'loyalty_tier', 'extra', ?), "
        "('d2', ?, 'CRM', 'MISSING_COLUMN', 'country', 'missing', ?)",
        [BATCH, datetime.now(), BATCH, datetime.now()],
    )
    run_quality(con, settings, BATCH, "run-test")
    assert rule_failed(con, "CRM", "DQ017") == 1
    assert rule_failed(con, "CRM", "DQ018") == 1


def test_record_quality_status_helper(con, settings):
    load_batch(con, BATCH, "CRM", [
        crm_record("CRM-000001", email="bad"),
        crm_record("CRM-000002", email=""),
        crm_record("CRM-000003"),
    ])
    run_quality(con, settings, BATCH, "run-test")
    assert record_quality_status(con, BATCH, "CRM", "CRM-000001")[0] == "WARNING"
    assert record_quality_status(con, BATCH, "CRM", "CRM-000003")[0] == "PASS"
