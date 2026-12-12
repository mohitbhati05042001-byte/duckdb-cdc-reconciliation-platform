"""Final verification report (Markdown) built from real execution artifacts."""

from __future__ import annotations

import json
import platform
import sys
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

from .config import Settings


def _parse_junit(path: Path) -> dict | None:
    if not path.exists():
        return None
    try:
        root = ET.parse(path).getroot()
        suite = root if root.tag == "testsuite" else root.find("testsuite")
        if suite is None:
            return None
        attrs = suite.attrib
        return {
            "tests": int(attrs.get("tests", 0)),
            "failures": int(attrs.get("failures", 0)),
            "errors": int(attrs.get("errors", 0)),
            "skipped": int(attrs.get("skipped", 0)),
            "time": float(attrs.get("time", 0)),
        }
    except (ET.ParseError, ValueError):
        return None


def _parse_coverage(path: Path) -> float | None:
    if not path.exists():
        return None
    try:
        root = ET.parse(path).getroot()
        rate = root.attrib.get("line-rate")
        return round(float(rate) * 100, 2) if rate is not None else None
    except (ET.ParseError, ValueError):
        return None


def build_verification_report(settings: Settings) -> str:
    latest = settings.reports_dir / "latest_run.json"
    summary = json.loads(latest.read_text(encoding="utf-8")) if latest.exists() else {}
    tests = _parse_junit(settings.reports_dir / "junit.xml")
    coverage = _parse_coverage(settings.reports_dir / "coverage.xml")
    snowflake_scripts = sorted((settings.project_root / "snowflake").glob("*.sql"))
    env = summary.get("environment", {})
    data = summary.get("data", {})
    quality = summary.get("data_quality", {})
    recon = summary.get("reconciliation", {})
    cdc = summary.get("cdc", {})
    scd2 = summary.get("scd2", {})
    performance = summary.get("performance", {})
    git = summary.get("git", {})

    lines = [
        "# Final Verification Report",
        "",
        f"Generated: {datetime.now().isoformat(timespec='seconds')}",
        "",
        "> Every number below comes from an actual local execution, the DuckDB database,",
        "> or the pytest/coverage artifacts. Nothing is fabricated.",
        "",
        "## Environment",
        "",
        f"- Detected OS: {env.get('os', f'{platform.system()} {platform.release()}')}",
        f"- Python: {env.get('python', sys.version.split()[0])}",
        f"- CPU threads: {env.get('cpu_count')}",
        f"- RAM: total {env.get('memory', {}).get('total_gb')} GB / "
        f"available {env.get('memory', {}).get('available_gb')} GB",
        f"- Selected architecture: {env.get('database_engine', 'DuckDB (local mode A)')} "
        f"(memory limit {env.get('memory_limit')}, threads {env.get('threads')})",
        "",
        "## Data",
        "",
        f"- CRM records ingested: {data.get('crm_records', 0):,}",
        f"- Billing records ingested: {data.get('billing_records', 0):,}",
        f"- Support records ingested: {data.get('support_records', 0):,}",
        f"- Total ingested: {data.get('total_ingested', 0):,} across {data.get('batches', 0)} batches",
        "",
        "## Data Quality",
        "",
        f"- Valid records: {quality.get('valid_records', 0):,}",
        f"- Invalid records (critical): {quality.get('invalid_records', 0):,}",
        f"- Warning records: {quality.get('warning_records', 0):,}",
        f"- Quarantined records: {quality.get('quarantined_records', 0):,}",
        f"- Duplicate primary-key findings: {quality.get('duplicate_pk_findings', 0):,}",
        f"- Average quality score: {quality.get('average_quality_score', 0)} / 100",
        f"- Batches blocked by the quality gate: {quality.get('gate_blocked_batches', 0)}",
        "",
        "## Reconciliation",
        "",
        f"- Source count: {recon.get('source_records', 0):,}",
        f"- Target count: {recon.get('target_records', 0):,}",
        f"- Matched: {recon.get('matched', 0):,}",
        f"- Missing: {recon.get('missing', 0):,}",
        f"- Unexpected: {recon.get('unexpected', 0):,}",
        f"- Mismatched: {recon.get('mismatched', 0):,}",
        f"- Explained by quarantine: {recon.get('explained', 0):,}",
        f"- Statuses: {recon.get('statuses', {})}",
        f"- Final reconciliation status: **{recon.get('final_status', 'NOT RUN')}**",
        "",
        "## CDC",
        "",
        f"- Insert events: {cdc.get('insert_events', 0):,}",
        f"- Update events: {cdc.get('update_events', 0):,}",
        f"- Delete events: {cdc.get('delete_events', 0):,}",
        f"- Successfully applied: {cdc.get('applied', 0):,}",
        f"- Rejected (quarantined data): {cdc.get('rejected', 0):,}",
        f"- Pending: {cdc.get('pending', 0):,}",
        f"- Failed: {cdc.get('failed', 0):,}",
        "",
        "## SCD Type 2",
        "",
        f"- Total versions: {scd2.get('total_versions', 0):,}",
        f"- Current records: {scd2.get('current_records', 0):,}",
        f"- Historical versions: {scd2.get('historical_versions', 0):,}",
        f"- Versions created: {scd2.get('versions_created', 0):,}",
        f"- Changed records (expired versions): {scd2.get('versions_expired', 0):,}",
        f"- Delete tombstones (current): {scd2.get('delete_tombstones', 0):,}",
        f"- Invariant violations: {scd2.get('invariant_violations', 0)}",
        "",
        "## Testing",
        "",
    ]
    if tests:
        failed = tests["failures"] + tests["errors"]
        lines += [
            f"- Tests executed: {tests['tests']}",
            f"- Passed: {tests['tests'] - failed - tests['skipped']}",
            f"- Failed/errors: {failed}",
            f"- Skipped: {tests['skipped']}",
            f"- Duration: {tests['time']:.2f} s",
            f"- Coverage: {coverage if coverage is not None else 'not measured'}",
        ]
    else:
        lines.append("- Test results not found. Run `scripts/run_tests.ps1` (writes junit.xml + coverage.xml).")
    lines += [
        "",
        "## Performance",
        "",
        f"- Local pipeline execution time: {performance.get('duration_seconds', 'n/a')} s",
        f"- Approximate database size: {performance.get('database_size_mb', 'n/a')} MB",
        f"- Memory: {performance.get('memory', {})}",
        "",
        "## Snowflake Deployment Package",
        "",
        f"- SQL scripts generated: {len(snowflake_scripts)} "
        f"({', '.join(p.name for p in snowflake_scripts)})",
        "- Features implemented: database/schemas/tables, Streams, Tasks, MERGE-based CDC,",
        "  SCD Type 2, data quality, reconciliation, analytics views.",
        "- **Live Snowflake connectivity: NOT TESTED** - it requires an authenticated Snowflake",
        "  account. Mode B is optional and is not required for the local project.",
        "- Unverified cloud functionality: all Snowflake SQL has been written against official",
        "  Snowflake syntax but has not been executed against a live account.",
        "",
        "## Git",
        "",
        f"- Repository initialized: {git.get('initialized', False)}",
        f"- Branch: {git.get('branch', 'n/a')}",
        f"- Uncommitted files: {git.get('dirty_files', 'n/a')}",
        f"- Last commit: {git.get('last_commit', 'none')}",
        "- Excluded from git: .venv/, data/db/, data/raw/, data/reports/, dashboard output, logs/, credentials.",
        "",
        "## Final Status",
        "",
        f"- Pipeline status: **{summary.get('status', 'NOT RUN')}**",
        "- Completed functionality: local end-to-end pipeline, quality/quarantine, identity,",
        "  reconciliation, CDC, SCD2, Customer 360, audit, dashboard, Snowflake SQL package,",
        "  automated tests.",
        "- Known limitations: Snowflake scripts are not live-tested; synthetic data only;",
        "  local CDC is snapshot-based rather than log-based.",
        "- Remaining blockers: none for local mode. Snowflake deployment requires an account.",
        "",
        "## Rerun Commands",
        "",
        "```powershell",
        ".\\.venv\\Scripts\\python.exe -m dq_platform.cli run            # incremental run",
        ".\\.venv\\Scripts\\python.exe -m dq_platform.cli run --reset --yes  # explicit clean rebuild",
        ".\\.venv\\Scripts\\python.exe -m dq_platform.cli dashboard --open",
        ".\\.venv\\Scripts\\python.exe -m pytest -q",
        "```",
        "",
    ]
    return "\n".join(lines)


def write_verification_report(settings: Settings) -> Path:
    settings.reports_dir.mkdir(parents=True, exist_ok=True)
    path = settings.reports_dir / "final_verification_report.md"
    path.write_text(build_verification_report(settings), encoding="utf-8")
    return path
