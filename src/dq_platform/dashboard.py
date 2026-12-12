"""Self-contained local dashboard (no CDN, no login, no internet required).

Every metric is queried from the DuckDB database / audit tables at generation
time - nothing is hardcoded. The generated HTML embeds a JSON snapshot and can
be refreshed by reloading (or re-running the pipeline to regenerate it).
"""

from __future__ import annotations

import html
import json
import logging
import webbrowser
from datetime import datetime
from pathlib import Path

import duckdb

from .config import Settings

log = logging.getLogger(__name__)


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, default=0):
    row = con.execute(sql).fetchone()
    return row[0] if row and row[0] is not None else default


def collect_metrics(con: duckdb.DuckDBPyConnection) -> dict:
    latest_run = con.execute(
        "SELECT run_id, mode, status, started_at, finished_at, duration_seconds, error_summary "
        "FROM audit.pipeline_runs ORDER BY started_at DESC, run_id DESC LIMIT 1"
    ).fetchone()
    metrics: dict = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "pipeline": {
            "run_id": latest_run[0] if latest_run else "n/a",
            "mode": latest_run[1] if latest_run else "n/a",
            "status": latest_run[2] if latest_run else "NOT RUN",
            "started_at": str(latest_run[3]) if latest_run else "",
            "duration_seconds": round(latest_run[5] or 0, 2) if latest_run else 0,
            "error_summary": latest_run[6],
        },
        "ingestion": {
            "total": _scalar(con, "SELECT SUM(row_count) FROM bronze.ingestion_batches WHERE status = 'SUCCESS'"),
            "batches": _scalar(con, "SELECT COUNT(*) FROM bronze.ingestion_batches WHERE status = 'SUCCESS'"),
            "failed": _scalar(con, "SELECT COUNT(*) FROM bronze.ingestion_batches WHERE status = 'FAILED'"),
            "by_source": con.execute(
                "SELECT source_system, SUM(row_count), COUNT(*) FROM bronze.ingestion_batches "
                "WHERE status = 'SUCCESS' GROUP BY source_system ORDER BY source_system"
            ).fetchall(),
            "by_batch": con.execute(
                "SELECT batch_id, SUM(row_count) FROM bronze.ingestion_batches WHERE status = 'SUCCESS' "
                "GROUP BY batch_id ORDER BY batch_id"
            ).fetchall(),
        },
        "quality": {
            "avg_score": round(float(_scalar(con, "SELECT AVG(quality_score) FROM quality.dq_summary")), 2),
            "valid": _scalar(con, "SELECT SUM(valid_records) FROM quality.dq_summary"),
            "invalid": _scalar(con, "SELECT SUM(invalid_records) FROM quality.dq_summary"),
            "warning": _scalar(con, "SELECT SUM(warning_records) FROM quality.dq_summary"),
            "quarantined": _scalar(con, "SELECT COUNT(*) FROM quarantine.records"),
            "critical_failures": _scalar(con, "SELECT SUM(critical_failures) FROM quality.dq_summary"),
            "by_source": con.execute(
                "SELECT source_system, ROUND(AVG(quality_score), 2), SUM(valid_records), "
                "SUM(invalid_records), SUM(quarantined_records) FROM quality.dq_summary "
                "GROUP BY source_system ORDER BY source_system"
            ).fetchall(),
            "trend": con.execute(
                "SELECT batch_id, source_system, quality_score FROM quality.dq_summary ORDER BY batch_id, source_system"
            ).fetchall(),
            "gate_blocked": _scalar(con, "SELECT COUNT(*) FROM quality.gate_results WHERE gate_status = 'BLOCKED'"),
        },
        "duplicates": {
            "duplicate_pk_records": _scalar(
                con, "SELECT COUNT(DISTINCT record_key) FROM quality.dq_record_failures WHERE rule_id = 'DQ001'"),
            "duplicate_pk_findings": _scalar(
                con, "SELECT COUNT(*) FROM quality.dq_record_failures WHERE rule_id = 'DQ001'"),
            "duplicate_business_keys": _scalar(
                con, "SELECT COUNT(*) FROM quality.dq_record_failures WHERE rule_id = 'DQ010'"),
        },
        "reconciliation": {
            "status_counts": con.execute(
                "SELECT status, COUNT(*) FROM reconciliation.summary GROUP BY status ORDER BY status"
            ).fetchall(),
            "missing": _scalar(con, "SELECT SUM(missing_count) FROM reconciliation.summary"),
            "unexpected": _scalar(con, "SELECT SUM(unexpected_count) FROM reconciliation.summary"),
            "mismatched": _scalar(con, "SELECT SUM(mismatched_count) FROM reconciliation.summary"),
            "explained": _scalar(con, "SELECT SUM(explained_count) FROM reconciliation.summary"),
            "rows": con.execute(
                "SELECT batch_id, source_system, source_count, target_count, matched_count, "
                "missing_count, unexpected_count, mismatched_count, status "
                "FROM reconciliation.summary ORDER BY batch_id, source_system"
            ).fetchall(),
        },
        "schema_drift": con.execute(
            "SELECT batch_id, source_system, drift_type, column_name, detected_at FROM bronze.schema_drift "
            "ORDER BY batch_id, source_system, drift_type"
        ).fetchall(),
        "cdc": {
            "inserts": _scalar(con, "SELECT SUM(insert_events) FROM silver.cdc_audit"),
            "updates": _scalar(con, "SELECT SUM(update_events) FROM silver.cdc_audit"),
            "deletes": _scalar(con, "SELECT SUM(delete_events) FROM silver.cdc_audit"),
            "applied": _scalar(con, "SELECT SUM(applied) FROM silver.cdc_audit"),
            "rejected": _scalar(con, "SELECT SUM(rejected) FROM silver.cdc_audit"),
            "pending": _scalar(con, "SELECT SUM(pending) FROM silver.cdc_audit"),
            "by_source": con.execute(
                "SELECT source_system, SUM(insert_events), SUM(update_events), SUM(delete_events), "
                "SUM(applied), SUM(rejected) FROM silver.cdc_audit GROUP BY source_system ORDER BY source_system"
            ).fetchall(),
        },
        "scd2": {
            "versions": _scalar(con, "SELECT COUNT(*) FROM gold.customer_scd2"),
            "current": _scalar(con, "SELECT COUNT(*) FROM gold.customer_scd2 WHERE is_current"),
            "expired": _scalar(con, "SELECT COUNT(*) FROM gold.customer_scd2 WHERE NOT is_current"),
            "tombstones": _scalar(con, "SELECT COUNT(*) FROM gold.customer_scd2 WHERE is_current AND is_deleted"),
            "by_batch": con.execute(
                "SELECT batch_id, masters_processed, new_versions, expired_versions, unchanged, "
                "delete_tombstones FROM gold.scd2_audit ORDER BY batch_id"
            ).fetchall(),
        },
        "source_health": con.execute(
            "SELECT batch_id, source_system, ingested_rows, ingestion_status, quality_score, "
            "invalid_records, reconciliation_status FROM gold.v_source_health "
            "ORDER BY batch_id DESC, source_system LIMIT 12"
        ).fetchall(),
        "runs": con.execute(
            "SELECT run_id, mode, status, started_at, ROUND(duration_seconds, 2), batches_processed "
            "FROM audit.pipeline_runs ORDER BY started_at DESC LIMIT 10"
        ).fetchall(),
        "stages": con.execute(
            "SELECT stage, status, COUNT(*) FROM audit.pipeline_stage_runs "
            "WHERE run_id = ? GROUP BY stage, status ORDER BY stage", [latest_run[0] if latest_run else ""]
        ).fetchall(),
        "failures": con.execute(
            "SELECT stage, batch_id, error_type, occurred_at FROM audit.failed_executions "
            "ORDER BY occurred_at DESC LIMIT 10"
        ).fetchall(),
        "gold": {
            "customers": _scalar(con, "SELECT COUNT(*) FROM gold.customer_360"),
            "warnings": _scalar(con, "SELECT COUNT(*) FROM gold.customer_360 WHERE data_quality_status = 'WARNING'"),
        },
    }
    return metrics


def _e(value) -> str:
    return html.escape("" if value is None else str(value))


def _table(headers: list[str], rows: list[tuple], empty: str = "No data yet.") -> str:
    if not rows:
        return f'<p class="muted">{_e(empty)}</p>'
    head = "".join(f"<th>{_e(h)}</th>" for h in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{_e(cell)}</td>" for cell in row) + "</tr>" for row in rows
    )
    return f'<div class="table-wrap"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def _cards(items: list[tuple[str, str, str]]) -> str:
    return '<div class="cards">' + "".join(
        f'<div class="card {_e(cls)}"><div class="card-label">{_e(label)}</div>'
        f'<div class="card-value">{_e(value)}</div></div>' for label, value, cls in items
    ) + "</div>"


def _bar(value: float, maximum: float, label: str, text: str) -> str:
    pct = 0 if not maximum else max(0.0, min(100.0, value / maximum * 100))
    return (
        f'<div class="bar-row"><span class="bar-label">{_e(label)}</span>'
        f'<span class="bar-track"><span class="bar-fill" style="width:{pct:.1f}%"></span></span>'
        f'<span class="bar-text">{_e(text)}</span></div>'
    )


TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Data Quality &amp; CDC Platform - Local Dashboard</title>
<style>
  :root { --bg:#0f172a; --panel:#1e293b; --panel2:#243247; --text:#e2e8f0; --muted:#94a3b8;
          --accent:#38bdf8; --good:#22c55e; --warn:#f59e0b; --bad:#ef4444; --line:#334155; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:"Segoe UI",system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { padding:24px 32px; background:linear-gradient(120deg,#0b1220,#16233b 60%,#0e2a3a);
           border-bottom:1px solid var(--line); display:flex; justify-content:space-between;
           align-items:center; gap:16px; flex-wrap:wrap; }
  header h1 { margin:0; font-size:22px; letter-spacing:.2px; }
  header .sub { color:var(--muted); font-size:13px; margin-top:4px; }
  button.refresh { background:var(--accent); color:#04121c; border:0; border-radius:8px;
                   padding:9px 16px; font-weight:600; cursor:pointer; }
  button.refresh:hover { filter:brightness(1.1); }
  nav { display:flex; gap:8px; flex-wrap:wrap; padding:14px 32px; position:sticky; top:0;
        background:rgba(15,23,42,.96); border-bottom:1px solid var(--line); z-index:5; }
  nav button { background:var(--panel); color:var(--text); border:1px solid var(--line);
               padding:7px 12px; border-radius:999px; cursor:pointer; font-size:13px; }
  nav button.active { border-color:var(--accent); color:var(--accent); }
  main { padding:24px 32px 60px; max-width:1400px; margin:0 auto; }
  section { display:none; }
  section.active { display:block; }
  h2 { font-size:17px; margin:26px 0 12px; color:#f1f5f9; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(430px,1fr)); gap:18px; }
  .panel { background:var(--panel); border:1px solid var(--line); border-radius:12px; padding:18px; }
  .panel h3 { margin:0 0 12px; font-size:14px; text-transform:uppercase; letter-spacing:.7px; color:var(--muted); }
  .cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; margin-bottom:18px; }
  .card { background:var(--panel2); border:1px solid var(--line); border-radius:10px; padding:14px; }
  .card-label { font-size:11px; text-transform:uppercase; letter-spacing:.6px; color:var(--muted); }
  .card-value { font-size:24px; font-weight:700; margin-top:6px; }
  .card.good .card-value { color:var(--good); } .card.warn .card-value { color:var(--warn); }
  .card.bad .card-value { color:var(--bad); } .card.accent .card-value { color:var(--accent); }
  .table-wrap { overflow-x:auto; }
  table { border-collapse:collapse; width:100%; font-size:12.5px; }
  th,td { text-align:left; padding:7px 9px; border-bottom:1px solid var(--line); white-space:nowrap; }
  th { color:var(--muted); font-weight:600; text-transform:uppercase; font-size:10.5px; letter-spacing:.5px; }
  tbody tr:hover { background:rgba(56,189,248,.05); }
  .muted { color:var(--muted); font-size:13px; }
  .bar-row { display:flex; align-items:center; gap:10px; margin:7px 0; font-size:12px; }
  .bar-label { width:130px; color:var(--muted); }
  .bar-track { flex:1; background:#0b1220; border-radius:6px; height:10px; overflow:hidden; }
  .bar-fill { display:block; height:100%; background:linear-gradient(90deg,#0ea5e9,#22d3ee); }
  .bar-text { width:80px; text-align:right; color:var(--text); }
  .tag { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; }
  .tag.PASSED,.tag.SUCCESS,.tag.COMPLETE { background:rgba(34,197,94,.15); color:var(--good); }
  .tag.WARNING,.tag.RUNNING { background:rgba(245,158,11,.15); color:var(--warn); }
  .tag.FAILED,.tag.BLOCKED { background:rgba(239,68,68,.15); color:var(--bad); }
  footer { color:var(--muted); font-size:12px; text-align:center; padding:24px; border-top:1px solid var(--line); }
</style>
</head>
<body>
<header>
  <div>
    <h1>Multi-Source Data Quality &amp; CDC Reconciliation Platform</h1>
    <div class="sub">Local DuckDB mode &middot; generated __GENERATED_AT__ &middot; run __RUN_ID__ &middot;
      status <span class="tag __RUN_STATUS_CLASS__">__RUN_STATUS__</span></div>
  </div>
  <button class="refresh" onclick="location.reload()">&#8635; Refresh</button>
</header>
<nav>
  <button class="active" data-target="health">Pipeline Health</button>
  <button data-target="quality">Data Quality</button>
  <button data-target="recon">Reconciliation</button>
  <button data-target="cdc">CDC</button>
  <button data-target="scd2">SCD Type 2</button>
  <button data-target="sources">Source Health</button>
  <button data-target="history">Run History</button>
</nav>
<main>
<section id="health" class="active">
  <h2>Pipeline Health</h2>
  __PIPELINE_CARDS__
  <div class="grid">
    <div class="panel"><h3>Latest execution stages</h3>__STAGES__</div>
    <div class="panel"><h3>Recent failures</h3>__FAILURES__</div>
    <div class="panel"><h3>Ingestion by source system</h3>__INGEST_BARS__</div>
    <div class="panel"><h3>Ingestion by batch</h3>__INGEST_BATCH__</div>
  </div>
</section>
<section id="quality">
  <h2>Data Quality</h2>
  __QUALITY_CARDS__
  <div class="grid">
    <div class="panel"><h3>Quality score by source</h3>__QUALITY_BARS__</div>
    <div class="panel"><h3>Per-source detail</h3>__QUALITY_TABLE__</div>
    <div class="panel"><h3>Quality trend per batch</h3>__QUALITY_TREND__</div>
    <div class="panel"><h3>Duplicate detection</h3>__DUP_TABLE__</div>
    <div class="panel"><h3>Schema drift alerts</h3>__DRIFT_TABLE__</div>
  </div>
</section>
<section id="recon">
  <h2>Source-to-Target Reconciliation</h2>
  __RECON_CARDS__
  <div class="panel"><h3>Reconciliation detail (latest per batch/source)</h3>__RECON_TABLE__</div>
</section>
<section id="cdc">
  <h2>Change Data Capture</h2>
  __CDC_CARDS__
  <div class="grid">
    <div class="panel"><h3>Events by source</h3>__CDC_TABLE__</div>
    <div class="panel"><h3>Operation mix</h3>__CDC_BARS__</div>
  </div>
</section>
<section id="scd2">
  <h2>SCD Type 2 Customer History</h2>
  __SCD2_CARDS__
  <div class="panel"><h3>Version changes per batch</h3>__SCD2_TABLE__</div>
</section>
<section id="sources">
  <h2>Source System Health</h2>
  <div class="panel"><h3>Latest batch per source</h3>__SOURCE_TABLE__</div>
  <div class="panel"><h3>Gold Customer 360</h3>__GOLD_TABLE__</div>
</section>
<section id="history">
  <h2>Pipeline Execution History</h2>
  <div class="panel">__RUNS_TABLE__</div>
</section>
</main>
<footer>Self-contained local report &middot; no CDN, no login, no external service &middot; data from DuckDB audit tables</footer>
<script>
  const DATA = __DATA_JSON__;
  const buttons = document.querySelectorAll('nav button');
  const sections = document.querySelectorAll('main section');
  buttons.forEach(btn => btn.addEventListener('click', () => {
    buttons.forEach(b => b.classList.remove('active'));
    sections.forEach(s => s.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById(btn.dataset.target).classList.add('active');
    window.scrollTo({ top: 0, behavior: 'smooth' });
  }));
</script>
</body>
</html>
"""


def render_dashboard(metrics: dict) -> str:
    pipeline = metrics["pipeline"]
    ingestion = metrics["ingestion"]
    quality = metrics["quality"]
    recon = metrics["reconciliation"]
    cdc = metrics["cdc"]
    scd2 = metrics["scd2"]
    duplicates = metrics["duplicates"]

    recon_pass = sum(count for status, count in recon["status_counts"] if status == "PASSED")
    recon_total = sum(count for _, count in recon["status_counts"]) or 1
    cdc_ops = max(cdc["inserts"] + cdc["updates"] + cdc["deletes"], 1)

    replacements = {
        "__GENERATED_AT__": _e(metrics["generated_at"]),
        "__RUN_ID__": _e(pipeline["run_id"]),
        "__RUN_STATUS__": _e(pipeline["status"]),
        "__RUN_STATUS_CLASS__": _e(pipeline["status"]),
        "__DATA_JSON__": json.dumps(metrics, default=str).replace("</", "<\\/"),
        "__PIPELINE_CARDS__": _cards([
            ("Pipeline status", str(pipeline["status"]), "good" if pipeline["status"] == "SUCCESS" else "warn"),
            ("Last run duration", f'{pipeline["duration_seconds"]} s', "accent"),
            ("Records ingested", f'{ingestion["total"]:,}', "accent"),
            ("Quarantined records", f'{quality["quarantined"]:,}', "bad" if quality["quarantined"] else "good"),
            ("Reconciliation pass rate", f"{recon_pass / recon_total * 100:.0f}%", "good" if recon_pass == recon_total else "warn"),
            ("Gold customers", f'{metrics["gold"]["customers"]:,}', "accent"),
        ]),
        "__STAGES__": _table(["Stage", "Status", "Count"], metrics["stages"]),
        "__FAILURES__": _table(["Stage", "Batch", "Error type", "When"], metrics["failures"]),
        "__INGEST_BARS__": "".join(
            _bar(count, max((c for _, c, _ in ingestion["by_source"]), default=1), source, f"{count:,}")
            for source, count, _ in ingestion["by_source"]
        ) or '<p class="muted">No ingestion data yet.</p>',
        "__INGEST_BATCH__": _table(["Batch", "Rows"], ingestion["by_batch"]),
        "__QUALITY_CARDS__": _cards([
            ("Average quality score", f'{quality["avg_score"]:.2f}', "good" if quality["avg_score"] >= 95 else "warn"),
            ("Valid records", f'{quality["valid"]:,}', "good"),
            ("Invalid records", f'{quality["invalid"]:,}', "bad"),
            ("Warning records", f'{quality["warning"]:,}', "warn"),
            ("Quarantined", f'{quality["quarantined"]:,}', "bad"),
            ("Blocked gates", str(quality["gate_blocked"]), "bad" if quality["gate_blocked"] else "good"),
        ]),
        "__QUALITY_BARS__": "".join(
            _bar(float(score), 100, source, f"{score:.1f}") for source, score, *_ in quality["by_source"]
        ) or '<p class="muted">No quality data yet.</p>',
        "__QUALITY_TABLE__": _table(
            ["Source", "Avg score", "Valid", "Invalid", "Quarantined"], quality["by_source"]),
        "__QUALITY_TREND__": _table(["Batch", "Source", "Score"], quality["trend"]),
        "__DUP_TABLE__": _table(
            ["Metric", "Value"],
            [("Duplicate PK records", duplicates["duplicate_pk_records"]),
             ("Duplicate PK findings", duplicates["duplicate_pk_findings"]),
             ("Duplicate business keys", duplicates["duplicate_business_keys"])]),
        "__DRIFT_TABLE__": _table(["Batch", "Source", "Type", "Column", "Detected"], metrics["schema_drift"]),
        "__RECON_CARDS__": _cards([
            ("Missing records", f'{recon["missing"]:,}', "bad" if recon["missing"] else "good"),
            ("Unexpected records", f'{recon["unexpected"]:,}', "bad" if recon["unexpected"] else "good"),
            ("Mismatched records", f'{recon["mismatched"]:,}', "bad" if recon["mismatched"] else "good"),
            ("Explained (quarantine)", f'{recon["explained"]:,}', "warn"),
            ("Statuses", ", ".join(f"{s}: {c}" for s, c in recon["status_counts"]) or "n/a", "accent"),
        ]),
        "__RECON_TABLE__": _table(
            ["Batch", "Source", "Source", "Target", "Matched", "Missing", "Unexpected", "Mismatched", "Status"],
            recon["rows"]),
        "__CDC_CARDS__": _cards([
            ("Insert events", f'{cdc["inserts"]:,}', "accent"),
            ("Update events", f'{cdc["updates"]:,}', "accent"),
            ("Delete events", f'{cdc["deletes"]:,}', "warn"),
            ("Applied", f'{cdc["applied"]:,}', "good"),
            ("Rejected", f'{cdc["rejected"]:,}', "bad"),
            ("Pending", f'{cdc["pending"]:,}', "warn" if cdc["pending"] else "good"),
        ]),
        "__CDC_TABLE__": _table(
            ["Source", "Inserts", "Updates", "Deletes", "Applied", "Rejected"], cdc["by_source"]),
        "__CDC_BARS__": "".join([
            _bar(cdc["inserts"], cdc_ops, "INSERT", f'{cdc["inserts"]:,}'),
            _bar(cdc["updates"], cdc_ops, "UPDATE", f'{cdc["updates"]:,}'),
            _bar(cdc["deletes"], cdc_ops, "DELETE", f'{cdc["deletes"]:,}'),
            _bar(cdc["applied"], cdc_ops, "APPLIED", f'{cdc["applied"]:,}'),
            _bar(cdc["rejected"], cdc_ops, "REJECTED", f'{cdc["rejected"]:,}'),
        ]),
        "__SCD2_CARDS__": _cards([
            ("Total versions", f'{scd2["versions"]:,}', "accent"),
            ("Current records", f'{scd2["current"]:,}', "good"),
            ("Historical versions", f'{scd2["expired"]:,}', "accent"),
            ("Delete tombstones", f'{scd2["tombstones"]:,}', "warn"),
        ]),
        "__SCD2_TABLE__": _table(
            ["Batch", "Masters", "New versions", "Expired", "Unchanged", "Tombstones"], scd2["by_batch"]),
        "__SOURCE_TABLE__": _table(
            ["Batch", "Source", "Rows", "Ingestion", "Quality", "Invalid", "Reconciliation"],
            metrics["source_health"]),
        "__GOLD_TABLE__": _table(
            ["Metric", "Value"],
            [("Customer 360 rows", metrics["gold"]["customers"]),
             ("Rows flagged WARNING", metrics["gold"]["warnings"])]),
        "__RUNS_TABLE__": _table(
            ["Run", "Mode", "Status", "Started", "Duration (s)", "Batches"], metrics["runs"]),
    }
    html_text = TEMPLATE
    for token, value in replacements.items():
        html_text = html_text.replace(token, value)
    return html_text


def generate_dashboard(
    con: duckdb.DuckDBPyConnection,
    settings: Settings,
    open_browser: bool = False,
) -> Path:
    metrics = collect_metrics(con)
    settings.dashboard_dir.mkdir(parents=True, exist_ok=True)
    html_path = settings.dashboard_dir / "index.html"
    html_path.write_text(render_dashboard(metrics), encoding="utf-8")
    (settings.dashboard_dir / "dashboard_data.json").write_text(
        json.dumps(metrics, indent=2, default=str), encoding="utf-8"
    )
    log.info("dashboard generated", extra={"path": str(html_path)})
    if open_browser:
        open_dashboard(html_path)
    return html_path


def open_dashboard(path: Path | None = None, settings: Settings | None = None) -> None:
    target = path or (settings.dashboard_dir / "index.html" if settings else None)
    if target is None or not Path(target).exists():
        raise FileNotFoundError("Dashboard has not been generated yet - run the pipeline first.")
    webbrowser.open(Path(target).resolve().as_uri())
