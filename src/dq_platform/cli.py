"""Command line interface (cross-platform).

Examples:
    python -m dq_platform.cli run
    python -m dq_platform.cli run --reset --yes
    python -m dq_platform.cli dashboard --open
    python -m dq_platform.cli report
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from .config import SOURCE_SYSTEMS, load_settings
from .dashboard import generate_dashboard, open_dashboard
from .db import connect, init_database
from .generator import SyntheticDataGenerator
from .logging_utils import setup_logging
from .pipeline import reset_local_state, run_pipeline
from .reporting import write_verification_report

log = logging.getLogger(__name__)


def _print_run_summary(summary: dict) -> None:
    quality = summary["data_quality"]
    recon = summary["reconciliation"]
    cdc = summary["cdc"]
    scd2 = summary["scd2"]
    print("\n" + "=" * 78)
    print(" PIPELINE SUMMARY")
    print("=" * 78)
    print(f" Run id:            {summary['run_id']}")
    print(f" Status:            {summary['status']}")
    print(f" Duration:          {summary['performance']['duration_seconds']} s")
    print(f" Records ingested:  {summary['data']['total_ingested']:,}")
    print(f" Quality score:     {quality['average_quality_score']} / 100")
    print(f" Valid / invalid:   {quality['valid_records']:,} / {quality['invalid_records']:,}")
    print(f" Quarantined:       {quality['quarantined_records']:,}")
    print(f" Reconciliation:    {recon['final_status']} "
          f"(missing {recon['missing']}, mismatched {recon['mismatched']})")
    print(f" CDC ins/upd/del:   {cdc['insert_events']:,} / {cdc['update_events']:,} / {cdc['delete_events']:,}")
    print(f" SCD2 versions:     {scd2['total_versions']:,} "
          f"(current {scd2['current_records']:,}, historical {scd2['historical_versions']:,})")
    print(f" Customer 360 rows: {summary['gold']['customer_360_rows']:,}")
    print(f" Dashboard:         dashboard/index.html")
    print("=" * 78 + "\n")


def cmd_init(args: argparse.Namespace, settings) -> int:
    con = connect(settings)
    init_database(con)
    con.close()
    print(f"Database initialized: {settings.db_path}")
    return 0


def cmd_generate(args: argparse.Namespace, settings) -> int:
    if args.size:
        settings = settings.with_(records_per_source=args.size)
    manifest = SyntheticDataGenerator(settings).generate(force=args.force)
    total = sum(f["rows"] for batch in manifest["batches"] for f in batch["files"].values())
    print(f"Generated synthetic datasets in {settings.raw_data_dir}")
    print(f"  seed={manifest['seed']} records_per_source={manifest['records_per_source']} "
          f"files={sum(len(b['files']) for b in manifest['batches'])} total_rows={total}")
    return 0


def cmd_run(args: argparse.Namespace, settings) -> int:
    if args.reset and not args.yes:
        print("Refusing to reset without --yes. Reset deletes ONLY this project's generated data.")
        return 2
    batches = args.batches.split(",") if args.batches else None
    if batches:
        unknown = [b for b in batches if b not in settings.batches]
        if unknown:
            print(f"Unknown batch ids: {unknown}. Known: {list(settings.batches)}")
            return 2
    summary = run_pipeline(settings, batches=batches, reset=args.reset,
                           generate=not args.no_generate, open_dashboard=args.open)
    _print_run_summary(summary)
    return 0 if summary["status"] == "SUCCESS" else 1


def cmd_dashboard(args: argparse.Namespace, settings) -> int:
    con = connect(settings)
    path = generate_dashboard(con, settings, open_browser=args.open)
    con.close()
    print(f"Dashboard generated: {path}")
    return 0


def cmd_report(args: argparse.Namespace, settings) -> int:
    path = write_verification_report(settings)
    print(path.read_text(encoding="utf-8"))
    print(f"\nSaved to: {path}")
    return 0


def cmd_status(args: argparse.Namespace, settings) -> int:
    latest = settings.reports_dir / "latest_run.json"
    if not latest.exists():
        print("No pipeline run yet. Run: python -m dq_platform.cli run")
        return 0
    summary = json.loads(latest.read_text(encoding="utf-8"))
    print(json.dumps({
        "run_id": summary.get("run_id"), "status": summary.get("status"),
        "data": summary.get("data"), "quality": summary.get("data_quality"),
        "reconciliation": summary.get("reconciliation", {}).get("final_status"),
        "cdc": summary.get("cdc"), "scd2": summary.get("scd2"),
    }, indent=2))
    return 0


def cmd_reset(args: argparse.Namespace, settings) -> int:
    if not args.yes:
        print("Refusing to reset without --yes.")
        return 2
    removed = reset_local_state(settings)
    print("Removed project-owned generated state:")
    for path in removed:
        print(f"  - {path}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dq-platform",
        description="Multi-Source Data Quality, CDC & Reconciliation Platform (local DuckDB mode)",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="create the local DuckDB schema")
    p.set_defaults(func=cmd_init)

    p = sub.add_parser("generate-data", help="generate deterministic synthetic datasets")
    p.add_argument("--size", type=int, default=None, help="records per source (default from settings)")
    p.add_argument("--force", action="store_true", help="regenerate even if a manifest exists")
    p.set_defaults(func=cmd_generate)

    p = sub.add_parser("run", help="run the complete local pipeline")
    p.add_argument("--batches", default=None, help="comma separated batch ids (default: all)")
    p.add_argument("--reset", action="store_true", help="delete project-owned state first")
    p.add_argument("--yes", action="store_true", help="confirm reset")
    p.add_argument("--no-generate", action="store_true", help="do not generate datasets if missing")
    p.add_argument("--open", action="store_true", help="open the dashboard in the browser")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("dashboard", help="regenerate the local HTML dashboard")
    p.add_argument("--open", action="store_true", help="open it in the browser")
    p.set_defaults(func=cmd_dashboard)

    p = sub.add_parser("report", help="print/write the final verification report")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("status", help="show the latest pipeline summary")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("reset", help="delete ONLY this project's generated local state")
    p.add_argument("--yes", action="store_true", help="confirm")
    p.set_defaults(func=cmd_reset)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = load_settings()
    setup_logging(settings.logs_dir, verbose=args.verbose)
    try:
        return args.func(args, settings)
    except KeyboardInterrupt:
        print("Interrupted.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
