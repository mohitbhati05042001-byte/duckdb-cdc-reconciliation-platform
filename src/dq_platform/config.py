"""Central configuration for the platform.

Values are read from ``config/settings.toml`` when present and can be
overridden with environment variables:

    DQ_DB_PATH, DQ_SEED, DQ_RECORDS_PER_SOURCE, DQ_MEMORY_LIMIT,
    DQ_THREADS, DQ_MAX_CRITICAL_RATIO, DQ_CONFIG

No credentials are ever required in local mode.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field, replace
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_SYSTEMS = ("CRM", "BILLING", "SUPPORT")

# Expected source schemas. Extra columns are tolerated (schema drift is
# recorded); missing columns are treated as nullability violations.
SOURCE_COLUMNS: dict[str, list[str]] = {
    "CRM": [
        "crm_customer_id",
        "first_name",
        "last_name",
        "email",
        "phone",
        "city",
        "country",
        "customer_status",
        "created_at",
        "updated_at",
    ],
    "BILLING": [
        "billing_customer_id",
        "crm_reference_id",
        "customer_name",
        "email",
        "phone",
        "total_invoices",
        "total_paid",
        "outstanding_amount",
        "last_payment_date",
        "updated_at",
    ],
    "SUPPORT": [
        "support_customer_id",
        "email",
        "customer_name",
        "total_tickets",
        "resolved_tickets",
        "open_tickets",
        "last_ticket_date",
        "satisfaction_score",
        "updated_at",
    ],
}

# Column that uniquely identifies a record inside each source system.
SOURCE_PK: dict[str, str] = {
    "CRM": "crm_customer_id",
    "BILLING": "billing_customer_id",
    "SUPPORT": "support_customer_id",
}


@dataclass(frozen=True)
class Settings:
    project_root: Path = PROJECT_ROOT
    seed: int = 42
    records_per_source: int = 1000

    db_path: Path = PROJECT_ROOT / "data" / "db" / "customer360.duckdb"
    memory_limit: str = "1GB"
    threads: int = 4

    max_critical_ratio: float = 0.50
    penalty_critical: float = 1.00
    penalty_warning: float = 0.50
    penalty_informational: float = 0.25
    amount_tolerance: float = 0.01

    raw_data_dir: Path = PROJECT_ROOT / "data" / "raw"
    reports_dir: Path = PROJECT_ROOT / "data" / "reports"
    dashboard_dir: Path = PROJECT_ROOT / "dashboard"
    logs_dir: Path = PROJECT_ROOT / "logs"

    batches: tuple[str, ...] = (
        "b001_initial",
        "b002_inserts",
        "b003_updates",
        "b004_deletes",
        "b005_invalid",
    )

    def with_(self, **kwargs: object) -> "Settings":
        return replace(self, **kwargs)

    def ensure_directories(self) -> None:
        for path in (
            self.db_path.parent,
            self.raw_data_dir,
            self.reports_dir,
            self.dashboard_dir,
            self.logs_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


def _load_toml(path: Path) -> dict:
    if not path.exists():
        return {}
    with path.open("rb") as handle:
        return tomllib.load(handle)


def load_settings(config_path: Path | None = None) -> Settings:
    """Load settings from TOML + environment overrides."""
    config_path = Path(
        os.environ.get("DQ_CONFIG", config_path or PROJECT_ROOT / "config" / "settings.toml")
    )
    raw = _load_toml(config_path)
    project = raw.get("project", {})
    database = raw.get("database", {})
    quality = raw.get("quality", {})
    reconciliation = raw.get("reconciliation", {})
    paths = raw.get("paths", {})

    def resolve(value: str) -> Path:
        candidate = Path(value)
        return candidate if candidate.is_absolute() else PROJECT_ROOT / candidate

    defaults = Settings()
    settings = Settings(
        seed=int(os.environ.get("DQ_SEED", project.get("seed", defaults.seed))),
        records_per_source=int(
            os.environ.get(
                "DQ_RECORDS_PER_SOURCE", project.get("records_per_source", defaults.records_per_source)
            )
        ),
        db_path=Path(
            os.environ.get("DQ_DB_PATH", str(resolve(database.get("path", "data/db/customer360.duckdb"))))
        ),
        memory_limit=os.environ.get(
            "DQ_MEMORY_LIMIT", database.get("memory_limit", defaults.memory_limit)
        ),
        threads=int(os.environ.get("DQ_THREADS", database.get("threads", defaults.threads))),
        max_critical_ratio=float(
            os.environ.get(
                "DQ_MAX_CRITICAL_RATIO", quality.get("max_critical_ratio", defaults.max_critical_ratio)
            )
        ),
        penalty_critical=float(quality.get("penalty_critical", defaults.penalty_critical)),
        penalty_warning=float(quality.get("penalty_warning", defaults.penalty_warning)),
        penalty_informational=float(
            quality.get("penalty_informational", defaults.penalty_informational)
        ),
        amount_tolerance=float(
            reconciliation.get("amount_tolerance", defaults.amount_tolerance)
        ),
        raw_data_dir=resolve(paths.get("raw_data", "data/raw")),
        reports_dir=resolve(paths.get("reports", "data/reports")),
        dashboard_dir=resolve(paths.get("dashboard", "dashboard")),
        logs_dir=resolve(paths.get("logs", "logs")),
    )
    # Keep the database inside the configured data directory when a test
    # overrides paths but not the db path.
    if config_path != PROJECT_ROOT / "config" / "settings.toml" and "DQ_DB_PATH" not in os.environ:
        settings = settings.with_(db_path=settings.raw_data_dir.parent / "db" / "customer360.duckdb")
    return settings
