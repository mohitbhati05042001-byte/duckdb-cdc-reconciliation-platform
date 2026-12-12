"""Integration tests: CSV ingestion, idempotency and failure handling."""

import csv
import json

from dq_platform.ingestion import ingest_source
from helpers import crm_record

BATCH = "b001_initial"


def write_csv(path, rows, columns=None, extra_columns=None):
    if columns is None:
        columns = list(rows[0].keys()) if rows else []
    columns = list(columns)
    if extra_columns:
        columns += [c for c in extra_columns if c not in columns]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return path


def crm_rows(count=2):
    return [crm_record(f"CRM-{i:06d}") for i in range(1, count + 1)]


def test_ingest_csv_and_idempotent_rerun(con, settings):
    path = write_csv(settings.raw_data_dir / BATCH / "crm.csv", crm_rows(3))
    first = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert first.status == "SUCCESS" and first.rows_loaded == 3
    assert con.execute("SELECT count(*) FROM bronze.crm").fetchone()[0] == 3

    second = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert second.status == "ALREADY_INGESTED"
    assert con.execute("SELECT count(*) FROM bronze.crm").fetchone()[0] == 3
    assert con.execute("SELECT count(*) FROM bronze.ingestion_batches").fetchone()[0] == 1


def test_missing_file_is_handled(con, settings):
    result = ingest_source(con, settings, BATCH, "CRM", settings.raw_data_dir / "nope.csv", "run-1")
    assert result.status == "FAILED" and "not found" in result.error.lower()
    audit = con.execute("SELECT status, error_message FROM bronze.ingestion_batches").fetchone()
    assert audit[0] == "FAILED" and "not found" in audit[1].lower()


def test_empty_file_is_handled(con, settings):
    path = settings.raw_data_dir / BATCH / "crm.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("", encoding="utf-8")
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "FAILED" and "empty" in result.error.lower()


def test_header_only_file_is_handled(con, settings):
    path = write_csv(settings.raw_data_dir / BATCH / "crm.csv", [], columns=list(crm_record("x").keys()))
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "FAILED" and "no data rows" in result.error.lower()


def test_invalid_utf8_is_handled(con, settings):
    path = settings.raw_data_dir / BATCH / "crm.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"\xff\xfe\x00bad")
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "FAILED" and "utf-8" in result.error.lower()


def test_duplicate_header_columns_are_rejected(con, settings):
    path = settings.raw_data_dir / BATCH / "crm.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("crm_customer_id,crm_customer_id,email\n1,2,a@b.com\n", encoding="utf-8")
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "FAILED" and "duplicate column" in result.error.lower()


def test_extra_column_is_schema_drift_but_rows_are_kept(con, settings):
    rows = crm_rows(2)
    rows[0]["loyalty_tier"] = "GOLD"
    path = write_csv(settings.raw_data_dir / BATCH / "crm.csv", rows, extra_columns=["loyalty_tier"])
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "SUCCESS"
    drift = con.execute(
        "SELECT drift_type, column_name FROM bronze.schema_drift"
    ).fetchall()
    assert drift == [("EXTRA_COLUMN", "loyalty_tier")]
    raw = json.loads(con.execute("SELECT _raw_row FROM bronze.crm LIMIT 1").fetchone()[0])
    assert raw["loyalty_tier"] == "GOLD"


def test_missing_column_is_schema_drift(con, settings):
    columns = [c for c in crm_record("x").keys() if c != "country"]
    path = write_csv(settings.raw_data_dir / BATCH / "crm.csv", crm_rows(1), columns=columns)
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "SUCCESS"
    assert con.execute("SELECT drift_type, column_name FROM bronze.schema_drift").fetchone() == \
        ("MISSING_COLUMN", "country")
    assert con.execute("SELECT country FROM bronze.crm").fetchone()[0] is None


def test_changed_file_for_same_batch_is_refused(con, settings):
    path = write_csv(settings.raw_data_dir / BATCH / "crm.csv", crm_rows(2))
    ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    write_csv(path, crm_rows(3))
    result = ingest_source(con, settings, BATCH, "CRM", path, "run-1")
    assert result.status == "FAILED" and "different content" in result.error
    assert con.execute("SELECT count(*) FROM bronze.crm").fetchone()[0] == 2


def test_multiple_batches_are_independent(con, settings):
    b1 = write_csv(settings.raw_data_dir / "b001_initial" / "crm.csv", crm_rows(2))
    b2 = write_csv(settings.raw_data_dir / "b002_inserts" / "crm.csv", crm_rows(4))
    assert ingest_source(con, settings, "b001_initial", "CRM", b1, "run-1").status == "SUCCESS"
    assert ingest_source(con, settings, "b002_inserts", "CRM", b2, "run-1").status == "SUCCESS"
    assert con.execute("SELECT count(*) FROM bronze.crm").fetchone()[0] == 6
