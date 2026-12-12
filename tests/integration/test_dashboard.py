"""Integration tests: the self-contained local dashboard."""

import json

from dq_platform.dashboard import generate_dashboard
from dq_platform.db import connect


def test_dashboard_contains_all_sections_and_real_data(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        path = generate_dashboard(con, settings)
        total = con.execute(
            "SELECT SUM(row_count) FROM bronze.ingestion_batches WHERE status = 'SUCCESS'"
        ).fetchone()[0]
    finally:
        con.close()

    html = path.read_text(encoding="utf-8")
    for section in ("Pipeline Health", "Data Quality", "Reconciliation", "Change Data Capture",
                    "SCD Type 2", "Source System Health", "Pipeline Execution History"):
        assert section in html
    assert f"{total:,}" in html  # metric comes from the database, not hardcoded
    assert "Refresh" in html


def test_dashboard_is_self_contained(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        path = generate_dashboard(con, settings)
    finally:
        con.close()
    html = path.read_text(encoding="utf-8").lower()
    assert "https://" not in html
    assert "http://" not in html
    assert "<script src=" not in html  # no external scripts
    assert "<link " not in html  # no external stylesheets
    assert "<script" in html and "<style>" in html


def test_dashboard_data_json_matches_database(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        generate_dashboard(con, settings)
        expected = con.execute("SELECT SUM(row_count) FROM bronze.ingestion_batches WHERE status = 'SUCCESS'").fetchone()[0]
    finally:
        con.close()
    data = json.loads((settings.dashboard_dir / "dashboard_data.json").read_text(encoding="utf-8"))
    assert data["ingestion"]["total"] == expected
    assert data["quality"]["quarantined"] >= 1
    assert data["cdc"]["pending"] == 0
    assert "runs" in data and "source_health" in data


def test_dashboard_can_be_regenerated_after_new_run(demo_project):
    settings, _ = demo_project
    con = connect(settings)
    try:
        generate_dashboard(con, settings)
        first = json.loads((settings.dashboard_dir / "dashboard_data.json").read_text(encoding="utf-8"))
        generate_dashboard(con, settings)
        second = json.loads((settings.dashboard_dir / "dashboard_data.json").read_text(encoding="utf-8"))
    finally:
        con.close()
    first.pop("generated_at")
    second.pop("generated_at")
    # identical database state -> identical dashboard data (timestamp excluded)
    assert first == second
