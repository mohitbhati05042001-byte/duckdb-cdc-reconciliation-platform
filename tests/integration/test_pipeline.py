"""Integration tests: full pipeline execution and idempotency."""

from pathlib import Path

from dq_platform.config import load_settings
from dq_platform.db import connect
from dq_platform.generator import SyntheticDataGenerator
from dq_platform.pipeline import run_pipeline


def small_settings(root: Path, size: int = 25, **overrides):
    base = load_settings()
    configured = base.with_(
        records_per_source=size,
        db_path=root / "db" / "test.duckdb",
        raw_data_dir=root / "raw",
        reports_dir=root / "reports",
        dashboard_dir=root / "dashboard",
        logs_dir=root / "logs",
        **overrides,
    )
    configured.ensure_directories()
    return configured


def table_counts(settings) -> dict:
    con = connect(settings)
    try:
        return {
            table: con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in (
                "bronze.ingestion_batches", "silver.customers", "silver.identity_map",
                "silver.identity_map_history", "silver.cdc_events", "quality.dq_summary",
                "quarantine.records", "gold.customer_scd2", "gold.customer_360",
                "reconciliation.summary",
            )
        }
    finally:
        con.close()


def test_full_pipeline_succeeds(demo_project):
    settings, summary = demo_project
    assert summary["status"] == "SUCCESS"
    assert summary["data"]["total_ingested"] > 0
    assert summary["data"]["batches"] == 5
    assert 0 <= summary["data_quality"]["average_quality_score"] <= 100
    assert summary["data_quality"]["quarantined_records"] > 0
    assert summary["cdc"]["pending"] == 0
    assert summary["cdc"]["rejected"] > 0
    assert summary["reconciliation"]["missing"] == 0
    assert summary["reconciliation"]["mismatched"] == 0
    assert set(summary["reconciliation"]["statuses"]) <= {"PASSED", "WARNING"}
    assert summary["scd2"]["invariant_violations"] == 0


def test_quality_counts_are_consistent(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        total, valid, invalid, quarantined = con.execute(
            "SELECT SUM(total_records), SUM(valid_records), SUM(invalid_records), "
            "SUM(quarantined_records) FROM quality.dq_summary"
        ).fetchone()
        assert valid + invalid == total
        assert quarantined == invalid
        assert con.execute("SELECT count(*) FROM quarantine.records").fetchone()[0] == quarantined
    finally:
        con.close()


def test_cdc_events_all_terminal(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        counts = dict(con.execute("SELECT status, count(*) FROM silver.cdc_events GROUP BY 1").fetchall())
        assert counts.get("PENDING", 0) == 0
        assert counts.get("FAILED", 0) == 0
        assert counts.get("APPLIED", 0) > 0
        assert counts.get("REJECTED", 0) > 0
    finally:
        con.close()


def test_scd2_has_one_current_version_and_demo_history(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        masters = con.execute("SELECT count(DISTINCT master_customer_id) FROM silver.identity_map").fetchone()[0]
        current = con.execute("SELECT count(*) FROM gold.customer_scd2 WHERE is_current").fetchone()[0]
        assert current == masters
        assert con.execute("SELECT count(*) FROM gold.customer_scd2 WHERE NOT is_current").fetchone()[0] > 0
        assert con.execute("SELECT count(*) FROM gold.customer_scd2 WHERE is_current AND is_deleted").fetchone()[0] > 0

        master = con.execute(
            "SELECT master_customer_id FROM silver.identity_map WHERE source_system = 'CRM' "
            "AND source_customer_id = 'CRM-000008'"
        ).fetchone()[0]
        history = con.execute(
            "SELECT email, city, is_current FROM gold.customer_scd2 WHERE master_customer_id = ? "
            "ORDER BY valid_from", [master]
        ).fetchall()
        assert len(history) == 2
        assert {row[0] for row in history} == {"demo.updated@example.com", history[0][0]}
        assert history[0][2] is False and history[1][2] is True
        assert history[1][0] == "demo.updated@example.com" and history[1][1] == "Pune"
    finally:
        con.close()


def test_customer_360_matches_current_dimension(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        masters = con.execute("SELECT count(DISTINCT master_customer_id) FROM silver.identity_map").fetchone()[0]
        gold = con.execute("SELECT count(*) FROM gold.customer_360").fetchone()[0]
        assert gold == masters
        assert con.execute("SELECT count(*) FROM gold.customer_360 WHERE match_status IS NULL").fetchone()[0] == 0
    finally:
        con.close()


def test_schema_drift_is_only_the_expected_example(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        drift = con.execute("SELECT batch_id, source_system, drift_type, column_name FROM bronze.schema_drift").fetchall()
        assert drift == [("b005_invalid", "CRM", "EXTRA_COLUMN", "loyalty_tier")]
    finally:
        con.close()


def test_no_failed_executions_in_successful_run(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        assert con.execute("SELECT count(*) FROM audit.failed_executions").fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM audit.pipeline_runs WHERE status = 'SUCCESS'").fetchone()[0] == 1
    finally:
        con.close()


def test_pipeline_rerun_is_idempotent(tmp_path):
    settings = small_settings(tmp_path, size=25)
    first = run_pipeline(settings)
    assert first["status"] == "SUCCESS"
    counts_before = table_counts(settings)
    second = run_pipeline(settings)
    assert second["status"] == "SUCCESS"
    assert table_counts(settings) == counts_before


def test_quality_gate_blocks_downstream_publishing(tmp_path):
    settings = small_settings(tmp_path, size=25, max_critical_ratio=0.0)
    summary = run_pipeline(settings, batches=["b001_initial"])
    assert summary["status"] == "DEGRADED"
    con = connect(settings)
    try:
        assert con.execute("SELECT gate_status FROM quality.gate_results").fetchone()[0] == "BLOCKED"
        assert con.execute("SELECT count(*) FROM silver.customers").fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM silver.cdc_events").fetchone()[0] == 0
    finally:
        con.close()


def test_missing_source_file_degrades_pipeline(tmp_path):
    settings = small_settings(tmp_path, size=25)
    SyntheticDataGenerator(settings).generate(force=True)
    (settings.raw_data_dir / "b001_initial" / "crm.csv").unlink()
    summary = run_pipeline(settings, batches=["b001_initial"], generate=False)
    assert summary["status"] in ("DEGRADED", "FAILED")
    con = connect(settings)
    try:
        assert con.execute("SELECT count(*) FROM audit.failed_executions").fetchone()[0] >= 1
        assert con.execute(
            "SELECT status FROM bronze.ingestion_batches WHERE source_system = 'CRM'"
        ).fetchone()[0] == "FAILED"
    finally:
        con.close()
