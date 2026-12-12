import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

import pytest  # noqa: E402

from dq_platform.config import Settings, load_settings  # noqa: E402
from dq_platform.db import connect, init_database  # noqa: E402
from dq_platform.pipeline import run_pipeline  # noqa: E402


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    base = load_settings()
    configured = base.with_(
        records_per_source=40,
        db_path=tmp_path / "db" / "test.duckdb",
        raw_data_dir=tmp_path / "raw",
        reports_dir=tmp_path / "reports",
        dashboard_dir=tmp_path / "dashboard",
        logs_dir=tmp_path / "logs",
    )
    configured.ensure_directories()
    return configured


@pytest.fixture
def con(settings: Settings):
    connection = connect(settings)
    init_database(connection)
    yield connection
    connection.close()


@pytest.fixture(scope="session")
def demo_project(tmp_path_factory):
    """One full pipeline execution shared by read-only integration tests."""
    root = tmp_path_factory.mktemp("demo")
    base = load_settings()
    configured = base.with_(
        records_per_source=60,
        db_path=root / "db" / "demo.duckdb",
        raw_data_dir=root / "raw",
        reports_dir=root / "reports",
        dashboard_dir = root / "dashboard",
        logs_dir=root / "logs",
    )
    configured.ensure_directories()
    summary = run_pipeline(configured)
    return configured, summary
