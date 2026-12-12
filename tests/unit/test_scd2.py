"""Unit tests: SCD Type 2 versioning, history and idempotency."""

from datetime import datetime

from dq_platform.scd2 import check_scd2_invariants, process_scd2
from helpers import silver_row


def map_identity(con, source: str, source_id: str, master: str = "MC-TEST") -> None:
    con.execute(
        "INSERT INTO silver.identity_map (source_system, source_customer_id, master_customer_id, "
        "mapping_method, match_status, mapped_at, run_id) VALUES (?, ?, ?, 'EMAIL', 'MATCHED_EMAIL', ?, 'run') "
        "ON CONFLICT (source_system, source_customer_id) DO UPDATE SET "
        "master_customer_id = excluded.master_customer_id, match_status = excluded.match_status",
        [source, source_id, master, datetime.now()],
    )


def versions(con, master: str = "MC-TEST"):
    return con.execute(
        "SELECT email, city, is_current, is_deleted, valid_to FROM gold.customer_scd2 "
        "WHERE master_customer_id = ? ORDER BY valid_from", [master]
    ).fetchall()


def test_initial_version_then_change_creates_history(con):
    silver_row(con, "CRM", "CRM-1", email="old@example.com", city="Mumbai", first_name="A", last_name="B")
    map_identity(con, "CRM", "CRM-1")
    stats = process_scd2(con, "b001")
    assert stats.new_versions == 1
    assert len(versions(con)) == 1 and versions(con)[0][2] is True

    con.execute("UPDATE silver.customers SET email = 'new@example.com', city = 'Pune' WHERE source_customer_id = 'CRM-1'")
    stats = process_scd2(con, "b002")
    assert stats.new_versions == 1 and stats.expired_versions == 1
    history = versions(con)
    assert len(history) == 2
    old, new = history
    assert old[0] == "old@example.com" and old[2] is False and old[4] is not None
    assert new[0] == "new@example.com" and new[2] is True and new[3] is False


def test_repeated_processing_is_idempotent(con):
    silver_row(con, "CRM", "CRM-1", email="a@example.com")
    map_identity(con, "CRM", "CRM-1")
    process_scd2(con, "b001")
    stats = process_scd2(con, "b001")
    assert stats.new_versions == 0 and stats.unchanged == 1
    assert len(versions(con)) == 1


def test_multiple_updates_produce_multiple_versions(con):
    silver_row(con, "CRM", "CRM-1", email="v1@example.com")
    map_identity(con, "CRM", "CRM-1")
    for index, email in enumerate(["v1@example.com", "v2@example.com", "v3@example.com", "v4@example.com"]):
        con.execute("UPDATE silver.customers SET email = ? WHERE source_customer_id = 'CRM-1'", [email])
        process_scd2(con, f"b00{index + 1}")
    assert len(versions(con)) == 4
    assert sum(1 for v in versions(con) if v[2]) == 1


def test_delete_creates_tombstone_and_resurrection_works(con):
    silver_row(con, "CRM", "CRM-1", email="a@example.com", city="Delhi")
    map_identity(con, "CRM", "CRM-1")
    process_scd2(con, "b001")

    con.execute("DELETE FROM silver.customers WHERE source_customer_id = 'CRM-1'")
    stats = process_scd2(con, "b002")
    assert stats.delete_tombstones == 1
    current = [v for v in versions(con) if v[2]]
    assert len(current) == 1 and current[0][3] is True

    silver_row(con, "CRM", "CRM-1", email="back@example.com", city="Delhi")
    process_scd2(con, "b003")
    current = [v for v in versions(con) if v[2]]
    assert len(current) == 1 and current[0][3] is False
    assert current[0][0] == "back@example.com"
    assert check_scd2_invariants(con) == []


def test_deleted_source_record_does_not_tombstone_while_other_source_alive(con):
    silver_row(con, "CRM", "CRM-1", email="a@example.com")
    silver_row(con, "SUPPORT", "SUP-1", email="a@example.com")
    map_identity(con, "CRM", "CRM-1")
    map_identity(con, "SUPPORT", "SUP-1")
    process_scd2(con, "b001")
    con.execute("DELETE FROM silver.customers WHERE source_system = 'SUPPORT'")
    stats = process_scd2(con, "b002")
    assert stats.delete_tombstones == 0
    assert [v for v in versions(con) if v[2]][0][3] is False


def test_source_precedence_crm_wins(con):
    silver_row(con, "BILLING", "BIL-1", email="billing@example.com", customer_name="Billing Name")
    silver_row(con, "CRM", "CRM-1", email="crm@example.com", first_name="Crm", last_name="Name")
    map_identity(con, "BILLING", "BIL-1")
    map_identity(con, "CRM", "CRM-1")
    process_scd2(con, "b001")
    current = [v for v in versions(con) if v[2]][0]
    assert current[0] == "crm@example.com"


def test_merged_master_is_retired_without_tombstone(con):
    silver_row(con, "CRM", "CRM-1", email="a@example.com")
    map_identity(con, "CRM", "CRM-1", master="MC-OLD")
    process_scd2(con, "b001")
    assert [v for v in versions(con, "MC-OLD") if v[2]][0][3] is False

    # the record is merged into another master: MC-OLD disappears from identity_map
    con.execute("UPDATE silver.identity_map SET master_customer_id = 'MC-NEW' WHERE source_customer_id = 'CRM-1'")
    process_scd2(con, "b002")
    old_versions = versions(con, "MC-OLD")
    assert all(v[2] is False for v in old_versions)  # retired, no tombstone
    assert not any(v[3] for v in old_versions)


def test_invariants_detect_duplicate_current_versions(con):
    now = datetime.now()
    for sk in ("SK-1", "SK-2"):
        con.execute(
            "INSERT INTO gold.customer_scd2 (customer_sk, master_customer_id, valid_from, is_current, "
            "record_hash, created_at) VALUES (?, 'MC-DUP', ?, TRUE, ?, ?)",
            [sk, now, sk, now],
        )
    violations = check_scd2_invariants(con)
    assert any("current versions" in v for v in violations)
