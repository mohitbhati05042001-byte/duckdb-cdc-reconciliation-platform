"""Failure-oriented tests: bad configuration, interruption, reset safety."""

import tomllib
from datetime import datetime

import pytest

from dq_platform.config import load_settings
from dq_platform.db import transaction
from dq_platform.ingestion import ingest_source
from dq_platform.pipeline import reset_local_state
from helpers import crm_record


def write_csv(path, rows):
    import csv

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return path


def test_invalid_config_file_raises_clear_error(tmp_path, monkeypatch):
    bad = tmp_path / "bad.toml"
    bad.write_text("this is [[[ not valid toml", encoding="utf-8")
    monkeypatch.setenv("DQ_CONFIG", str(bad))
    with pytest.raises(tomllib.TOMLDecodeError):
        load_settings()


def test_environment_variables_override_config(tmp_path, monkeypatch):
    monkeypatch.setenv("DQ_SEED", "123")
    monkeypatch.setenv("DQ_RECORDS_PER_SOURCE", "17")
    monkeypatch.setenv("DQ_DB_PATH", str(tmp_path / "custom.duckdb"))
    settings = load_settings()
    assert settings.seed == 123
    assert settings.records_per_source == 17
    assert settings.db_path == tmp_path / "custom.duckdb"


def test_missing_environment_variables_fall_back_to_defaults(monkeypatch):
    for name in ("DQ_SEED", "DQ_RECORDS_PER_SOURCE", "DQ_DB_PATH", "DQ_MEMORY_LIMIT",
                 "DQ_THREADS", "DQ_MAX_CRITICAL_RATIO", "DQ_CONFIG"):
        monkeypatch.delenv(name, raising=False)
    settings = load_settings()
    assert settings.seed == 42
    assert settings.records_per_source == 1000
    assert settings.memory_limit == "1GB"


def test_transaction_rolls_back_on_error(con):
    with pytest.raises(RuntimeError):
        with transaction(con):
            con.execute(
                "INSERT INTO bronze.ingestion_batches (batch_id, source_system, status, started_at) "
                "VALUES ('b001_initial', 'CRM', 'SUCCESS', ?)", [datetime.now()],
            )
            raise RuntimeError("interrupted")
    assert con.execute("SELECT count(*) FROM bronze.ingestion_batches").fetchone()[0] == 0


def test_transaction_commits_on_success(con):
    with transaction(con):
        con.execute(
            "INSERT INTO bronze.ingestion_batches (batch_id, source_system, status, started_at) "
            "VALUES ('b001_initial', 'CRM', 'SUCCESS', ?)", [datetime.now()],
        )
    assert con.execute("SELECT count(*) FROM bronze.ingestion_batches").fetchone()[0] == 1


def test_ingestion_is_atomic_when_the_database_errors(con, settings):
    # simulate a corrupted/partial local schema: the insert must fail as a whole
    con.execute("ALTER TABLE bronze.crm RENAME TO crm_backup")
    con.execute("CREATE TABLE bronze.crm AS SELECT * EXCLUDE (updated_at) FROM bronze.crm_backup LIMIT 0")
    path = write_csv(settings.raw_data_dir / "b001_initial" / "crm.csv", [crm_record("CRM-000001")])
    result = ingest_source(con, settings, "b001_initial", "CRM", path, "run-1")
    assert result.status == "FAILED"
    assert con.execute("SELECT count(*) FROM bronze.crm").fetchone()[0] == 0
    assert con.execute("SELECT status FROM bronze.ingestion_batches").fetchone()[0] == "FAILED"


def test_reset_only_removes_project_owned_state(tmp_path):
    base = load_settings()
    settings = base.with_(
        db_path=tmp_path / "data" / "db" / "local.duckdb",
        raw_data_dir=tmp_path / "data" / "raw",
        reports_dir=tmp_path / "data" / "reports",
        dashboard_dir=tmp_path / "dashboard",
    )
    settings.ensure_directories()
    settings.db_path.write_text("db")
    (settings.raw_data_dir / "b001_initial").mkdir(parents=True)
    (settings.raw_data_dir / "b001_initial" / "crm.csv").write_text("data")
    (settings.dashboard_dir / "index.html").write_text("html")
    unrelated = tmp_path / "important_user_file.txt"
    unrelated.write_text("keep me")

    removed = reset_local_state(settings)

    assert removed  # something was deleted
    assert not settings.db_path.exists()
    assert not settings.raw_data_dir.exists()
    assert not (settings.dashboard_dir / "index.html").exists()
    assert unrelated.exists(), "reset must never touch unrelated files"
    assert tmp_path.exists()
