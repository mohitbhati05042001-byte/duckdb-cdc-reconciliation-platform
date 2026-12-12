"""Unit tests: deterministic identity resolution."""

from dq_platform.identity import resolve_identities
from helpers import silver_row


def master_of(con, source: str, source_id: str) -> str:
    return con.execute(
        "SELECT master_customer_id FROM silver.identity_map WHERE source_system = ? AND source_customer_id = ?",
        [source, source_id],
    ).fetchone()[0]


def status_of(con, source: str, source_id: str) -> str:
    return con.execute(
        "SELECT match_status FROM silver.identity_map WHERE source_system = ? AND source_customer_id = ?",
        [source, source_id],
    ).fetchone()[0]


def test_email_matching_is_normalized(con):
    silver_row(con, "CRM", "CRM-1", email="Alice@Example.COM")
    silver_row(con, "BILLING", "BIL-1", email="alice@example.com")
    silver_row(con, "SUPPORT", "SUP-1", email="  ALICE@example.com ")
    stats = resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-1") == master_of(con, "BILLING", "BIL-1") == master_of(con, "SUPPORT", "SUP-1")
    assert status_of(con, "BILLING", "BIL-1") == "MATCHED_EMAIL"
    assert stats.matched == 3 and stats.masters == 1


def test_crm_reference_matching(con):
    silver_row(con, "CRM", "CRM-2", email="b@example.com")
    silver_row(con, "BILLING", "BIL-2", email="different@example.com", crm_reference_id="CRM-2")
    resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-2") == master_of(con, "BILLING", "BIL-2")
    assert status_of(con, "BILLING", "BIL-2") == "MATCHED_CRM_REFERENCE"


def test_invalid_crm_reference_does_not_merge(con):
    silver_row(con, "CRM", "CRM-2", email="b@example.com")
    silver_row(con, "BILLING", "BIL-2", email="different@example.com", crm_reference_id="CRM-999")
    resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-2") != master_of(con, "BILLING", "BIL-2")


def test_unique_phone_matching(con):
    silver_row(con, "CRM", "CRM-3", email="d@example.com", phone="+91 98765-43210")
    silver_row(con, "SUPPORT", "SUP-3", email="e@example.com", phone="91 98765 43210")
    resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-3") == master_of(con, "SUPPORT", "SUP-3")
    assert status_of(con, "SUPPORT", "SUP-3") == "MATCHED_PHONE"


def test_ambiguous_phone_is_not_merged(con):
    # two established identities share a phone with an extra singleton record
    silver_row(con, "CRM", "CRM-4A", email="f@example.com", phone="9999999999")
    silver_row(con, "BILLING", "BIL-4A", email="f@example.com", phone="9999999999")
    silver_row(con, "CRM", "CRM-4B", email="g@example.com", phone="9999999999")
    silver_row(con, "BILLING", "BIL-4B", email="g@example.com", phone="9999999999")
    silver_row(con, "SUPPORT", "SUP-4", email="h@example.com", phone="9999999999")
    stats = resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-4A") == master_of(con, "BILLING", "BIL-4A")
    assert master_of(con, "CRM", "CRM-4B") == master_of(con, "BILLING", "BIL-4B")
    assert master_of(con, "CRM", "CRM-4A") != master_of(con, "CRM", "CRM-4B")
    assert stats.ambiguous == 1
    assert status_of(con, "SUPPORT", "SUP-4") == "AMBIGUOUS"


def test_unmatched_records_are_reported(con):
    silver_row(con, "CRM", "CRM-5", email="unique@example.com")
    silver_row(con, "CRM", "CRM-6")
    stats = resolve_identities(con, "run-1")
    assert stats.unmatched == 2
    assert con.execute("SELECT count(*) FROM silver.identity_unmatched").fetchone()[0] == 2
    assert status_of(con, "CRM", "CRM-5") == "UNMATCHED"


def test_names_alone_never_merge(con):
    silver_row(con, "CRM", "CRM-7", email="one@example.com", first_name="John", last_name="Doe")
    silver_row(con, "SUPPORT", "SUP-7", email="two@example.com", customer_name="John Doe")
    resolve_identities(con, "run-1")
    assert master_of(con, "CRM", "CRM-7") != master_of(con, "SUPPORT", "SUP-7")


def test_master_id_is_stable_when_email_changes(con):
    silver_row(con, "CRM", "CRM-8", email="old@example.com")
    silver_row(con, "BILLING", "BIL-8", email="old@example.com")
    resolve_identities(con, "run-1")
    before = master_of(con, "CRM", "CRM-8")
    # the same customer changes its email in every source system
    con.execute("UPDATE silver.customers SET email = 'new@example.com' WHERE source_customer_id IN ('CRM-8', 'BIL-8')")
    resolve_identities(con, "run-2")
    assert master_of(con, "CRM", "CRM-8") == before
    assert master_of(con, "BILLING", "BIL-8") == before
    # unchanged mapping -> exactly one history entry (no spurious history rows)
    assert con.execute(
        "SELECT count(*) FROM silver.identity_map_history WHERE source_system = 'CRM' AND source_customer_id = 'CRM-8'"
    ).fetchone()[0] == 1


def test_mapping_is_idempotent(con):
    silver_row(con, "CRM", "CRM-9", email="x@example.com")
    silver_row(con, "BILLING", "BIL-9", email="x@example.com")
    resolve_identities(con, "run-1")
    first = con.execute("SELECT master_customer_id, match_status FROM silver.identity_map ORDER BY 1, 2").fetchall()
    history = con.execute("SELECT count(*) FROM silver.identity_map_history").fetchone()[0]
    resolve_identities(con, "run-2")
    second = con.execute("SELECT master_customer_id, match_status FROM silver.identity_map ORDER BY 1, 2").fetchall()
    assert first == second
    assert con.execute("SELECT count(*) FROM silver.identity_map_history").fetchone()[0] == history
    assert con.execute("SELECT count(*) FROM silver.identity_map").fetchone()[0] == 2
