"""End-to-end local pipeline orchestration.

    generate -> ingest (BRONZE) -> quality (+quarantine) -> CDC -> SILVER
    -> identity resolution -> reconciliation -> SCD2 -> Customer 360 (GOLD)
    -> dashboard

Every stage is audited in audit.pipeline_runs / pipeline_stage_runs. The
pipeline is idempotent: re-running it on the same data creates no duplicate
rows, events or SCD2 versions.
"""

from __future__ import annotations

import ctypes
import json
import logging
import os
import platform
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import duckdb

from . import audit
from .cdc import process_batch
from .config import SOURCE_SYSTEMS, Settings, load_settings
from .customer360 import build_customer_360
from .dashboard import generate_dashboard
from .db import connect, database_size_bytes, init_database
from .generator import SyntheticDataGenerator
from .identity import resolve_identities
from .ingestion import ingest_source
from .quality import run_quality
from .reconciliation import reconcile_source
from .scd2 import check_scd2_invariants, process_scd2

log = logging.getLogger(__name__)


def reset_local_state(settings: Settings) -> list[str]:
    """Explicitly delete ONLY this project's generated local state."""
    removed: list[str] = []
    candidates = [
        settings.db_path,
        settings.raw_data_dir,
        settings.reports_dir,
        settings.dashboard_dir / "index.html",
        settings.dashboard_dir / "dashboard_data.json",
    ]
    for path in candidates:
        path = Path(path)
        if path == settings.project_root or path.parent == path:
            continue  # never delete a root
        if path.is_dir():
            shutil.rmtree(path)
            removed.append(str(path))
        elif path.exists():
            path.unlink()
            removed.append(str(path))
    return removed


def _memory_status() -> dict:
    if os.name != "nt":
        return {"total_gb": None, "available_gb": None}
    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]
    status = MEMORYSTATUSEX()
    status.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
    if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return {
            "total_gb": round(status.ullTotalPhys / 1024 ** 3, 2),
            "available_gb": round(status.ullAvailPhys / 1024 ** 3, 2),
        }
    return {"total_gb": None, "available_gb": None}


def _git_info(settings: Settings) -> dict:
    def run(*args: str) -> str:
        try:
            return subprocess.run(
                ["git", *args], cwd=settings.project_root, capture_output=True, text=True, timeout=15
            ).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""
    if not (settings.project_root / ".git").exists():
        return {"initialized": False}
    status = run("status", "--porcelain")
    return {
        "initialized": True,
        "branch": run("branch", "--show-current"),
        "dirty_files": len([line for line in status.splitlines() if line.strip()]),
        "last_commit": run("log", "-1", "--oneline"),
    }


def collect_summary(
    con: duckdb.DuckDBPyConnection,
    settings: Settings,
    run_id: str,
    status: str,
    duration_seconds: float,
) -> dict:
    def scalar(sql: str, default=0):
        row = con.execute(sql).fetchone()
        return row[0] if row and row[0] is not None else default

    ingestion_by_source = dict(con.execute(
        "SELECT source_system, SUM(row_count) FROM bronze.ingestion_batches "
        "WHERE status = 'SUCCESS' GROUP BY source_system"
    ).fetchall())
    recon_status = dict(con.execute(
        "SELECT status, COUNT(*) FROM reconciliation.summary GROUP BY status"
    ).fetchall())
    summary = {
        "run_id": run_id,
        "status": status,
        "environment": {
            "os": f"{platform.system()} {platform.release()} ({platform.version()})",
            "machine": platform.machine(),
            "python": sys.version.split()[0],
            "python_executable": sys.executable,
            "cpu_count": os.cpu_count(),
            "memory": _memory_status(),
            "database_engine": f"DuckDB {duckdb.__version__} (local mode A)",
            "memory_limit": settings.memory_limit,
            "threads": settings.threads,
        },
        "data": {
            "crm_records": ingestion_by_source.get("CRM", 0),
            "billing_records": ingestion_by_source.get("BILLING", 0),
            "support_records": ingestion_by_source.get("SUPPORT", 0),
            "total_ingested": sum(ingestion_by_source.values()),
            "batches": scalar("SELECT COUNT(DISTINCT batch_id) FROM bronze.ingestion_batches WHERE status = 'SUCCESS'"),
        },
        "data_quality": {
            "valid_records": scalar("SELECT SUM(valid_records) FROM quality.dq_summary"),
            "invalid_records": scalar("SELECT SUM(invalid_records) FROM quality.dq_summary"),
            "warning_records": scalar("SELECT SUM(warning_records) FROM quality.dq_summary"),
            "quarantined_records": scalar("SELECT COUNT(*) FROM quarantine.records"),
            "duplicate_pk_findings": scalar(
                "SELECT COUNT(*) FROM quality.dq_record_failures WHERE rule_id = 'DQ001'"),
            "average_quality_score": round(float(scalar(
                "SELECT AVG(quality_score) FROM quality.dq_summary", 0.0)), 2),
            "gate_blocked_batches": scalar(
                "SELECT COUNT(*) FROM quality.gate_results WHERE gate_status = 'BLOCKED'"),
        },
        "reconciliation": {
            "source_records": scalar("SELECT SUM(source_count) FROM reconciliation.summary"),
            "target_records": scalar("SELECT SUM(target_count) FROM reconciliation.summary"),
            "matched": scalar("SELECT SUM(matched_count) FROM reconciliation.summary"),
            "missing": scalar("SELECT SUM(missing_count) FROM reconciliation.summary"),
            "unexpected": scalar("SELECT SUM(unexpected_count) FROM reconciliation.summary"),
            "mismatched": scalar("SELECT SUM(mismatched_count) FROM reconciliation.summary"),
            "explained": scalar("SELECT SUM(explained_count) FROM reconciliation.summary"),
            "statuses": recon_status,
            "final_status": "PASSED" if recon_status and set(recon_status) == {"PASSED"}
            else ("WARNING" if recon_status and set(recon_status) <= {"PASSED", "WARNING"} else "FAILED"),
        },
        "cdc": {
            "insert_events": scalar("SELECT SUM(insert_events) FROM silver.cdc_audit"),
            "update_events": scalar("SELECT SUM(update_events) FROM silver.cdc_audit"),
            "delete_events": scalar("SELECT SUM(delete_events) FROM silver.cdc_audit"),
            "applied": scalar("SELECT SUM(applied) FROM silver.cdc_audit"),
            "rejected": scalar("SELECT SUM(rejected) FROM silver.cdc_audit"),
            "pending": scalar("SELECT SUM(pending) FROM silver.cdc_audit"),
            "failed": scalar("SELECT SUM(failed) FROM silver.cdc_audit"),
        },
        "scd2": {
            "total_versions": scalar("SELECT COUNT(*) FROM gold.customer_scd2"),
            "current_records": scalar("SELECT COUNT(*) FROM gold.customer_scd2 WHERE is_current"),
            "historical_versions": scalar("SELECT COUNT(*) FROM gold.customer_scd2 WHERE NOT is_current"),
            "versions_created": scalar("SELECT COUNT(*) FROM gold.customer_scd2"),
            "versions_expired": scalar("SELECT COUNT(*) FROM gold.customer_scd2 WHERE NOT is_current"),
            "delete_tombstones": scalar(
                "SELECT COUNT(*) FROM gold.customer_scd2 WHERE is_current AND is_deleted"),
            "invariant_violations": len(check_scd2_invariants(con)),
        },
        "gold": {
            "customer_360_rows": scalar("SELECT COUNT(*) FROM gold.customer_360"),
        },
        "performance": {
            "duration_seconds": round(duration_seconds, 2),
            "database_size_mb": round(database_size_bytes(settings) / 1024 / 1024, 2),
            "memory": _memory_status(),
        },
        "snowflake": {
            "scripts_generated": len(list((settings.project_root / "snowflake").glob("*.sql"))),
            "live_connection": "NOT TESTED - requires an authenticated Snowflake account (Mode B is optional)",
        },
        "git": _git_info(settings),
        "generated_at": datetime.now().isoformat(timespec="seconds"),
    }
    return summary


def run_pipeline(
    settings: Settings | None = None,
    batches: list[str] | None = None,
    reset: bool = False,
    generate: bool = True,
    open_dashboard: bool = False,
) -> dict:
    settings = settings or load_settings()
    started = time.time()
    if reset:
        removed = reset_local_state(settings)
        log.info("local state reset", extra={"removed": removed})
    settings.ensure_directories()

    if generate:
        SyntheticDataGenerator(settings).generate()

    con = connect(settings)
    init_database(con)
    run_id = f"run-{datetime.now():%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}"
    audit.start_run(con, run_id, "full" if reset else "incremental")
    batch_list = batches or list(settings.batches)
    status = "SUCCESS"
    errors: list[str] = []
    processed = 0
    try:
        for batch_id in batch_list:
            batch_ok = True
            ingest_ok = True
            for source in SOURCE_SYSTEMS:
                csv_path = settings.raw_data_dir / batch_id / f"{source.lower()}.csv"
                try:
                    with audit.tracked_stage(con, run_id, f"ingest:{source}", batch_id) as info:
                        result = ingest_source(con, settings, batch_id, source, csv_path, run_id)
                        info["records_in"] = result.rows_loaded
                        info["records_out"] = result.rows_loaded
                        info["details"] = result.status
                        if result.status == "FAILED":
                            info["status"] = "FAILED"
                            raise RuntimeError(result.error or "ingestion failed")
                except Exception as exc:  # keep going with the other sources / audit
                    ingest_ok = False
                    batch_ok = False
                    errors.append(f"{batch_id}/{source}: {exc}")
                    log.error("ingestion stage failed", extra={"batch": batch_id, "source": source})
            if not ingest_ok:
                status = "DEGRADED" if status != "FAILED" else status
                continue

            blocked = False
            try:
                with audit.tracked_stage(con, run_id, "quality", batch_id) as info:
                    quality = run_quality(con, settings, batch_id, run_id)
                    info["records_in"] = quality.total_records
                    info["records_out"] = quality.total_records - quality.quarantined
                    info["details"] = f"gate={quality.gate_status} critical_ratio={quality.critical_ratio}"
                    if quality.gate_status == "BLOCKED":
                        info["status"] = "BLOCKED"
                        blocked = True
                if blocked:
                    status = "DEGRADED" if status != "FAILED" else status
                    errors.append(f"{batch_id}: quality gate BLOCKED - downstream publication skipped")
                    continue

                with audit.tracked_stage(con, run_id, "cdc", batch_id) as info:
                    cdc = process_batch(con, batch_id)
                    info["records_in"] = cdc.insert_events + cdc.update_events + cdc.delete_events
                    info["records_out"] = cdc.applied
                    info["details"] = f"applied={cdc.applied} rejected={cdc.rejected} pending={cdc.pending}"

                with audit.tracked_stage(con, run_id, "identity_resolution", batch_id) as info:
                    identity = resolve_identities(con, run_id)
                    info["records_in"] = identity.records
                    info["records_out"] = identity.masters
                    info["details"] = f"matched={identity.matched} unmatched={identity.unmatched} ambiguous={identity.ambiguous}"

                for source in SOURCE_SYSTEMS:
                    with audit.tracked_stage(con, run_id, f"reconciliation:{source}", batch_id) as info:
                        recon = reconcile_source(con, settings, batch_id, source, run_id)
                        info["records_in"] = recon.source_count
                        info["records_out"] = recon.target_count
                        info["details"] = f"status={recon.status} missing={recon.missing} mismatched={recon.mismatched}"

                with audit.tracked_stage(con, run_id, "scd2", batch_id) as info:
                    scd2 = process_scd2(con, batch_id, run_id)
                    info["records_in"] = scd2.masters_processed
                    info["records_out"] = scd2.new_versions
                    info["details"] = (f"new={scd2.new_versions} expired={scd2.expired_versions} "
                                       f"unchanged={scd2.unchanged} tombstones={scd2.delete_tombstones}")

                with audit.tracked_stage(con, run_id, "customer_360", batch_id) as info:
                    rows = build_customer_360(con)
                    info["records_in"] = rows
                    info["records_out"] = rows
                processed += 1
            except Exception as exc:
                batch_ok = False
                errors.append(f"{batch_id}: {exc}")
                log.exception("batch processing failed", extra={"batch": batch_id})
            if not batch_ok:
                status = "FAILED"

        try:
            with audit.tracked_stage(con, run_id, "dashboard") as info:
                path = generate_dashboard(con, settings, open_browser=open_dashboard)
                info["records_out"] = 1
                info["details"] = str(path)
        except Exception as exc:
            status = "FAILED"
            errors.append(f"dashboard: {exc}")
            log.exception("dashboard generation failed")

        duration = time.time() - started
        summary = collect_summary(con, settings, run_id, status, duration)
        audit.finish_run(con, run_id, status, processed,
                         "; ".join(errors)[:4000] if errors else None, summary)
        settings.reports_dir.mkdir(parents=True, exist_ok=True)
        (settings.reports_dir / f"{run_id}.json").write_text(
            json.dumps(summary, indent=2, default=str), encoding="utf-8")
        (settings.reports_dir / "latest_run.json").write_text(
            json.dumps(summary, indent=2, default=str), encoding="utf-8")
        log.info("pipeline finished", extra={"run_id": run_id, "status": status,
                                            "duration_seconds": round(duration, 2),
                                            "batches_processed": processed})
        return summary
    finally:
        con.close()
