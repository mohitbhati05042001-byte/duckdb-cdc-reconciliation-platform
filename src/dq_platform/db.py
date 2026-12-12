"""DuckDB connection helpers and schema bootstrap."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator
from pathlib import Path

import duckdb

from .config import Settings

log = logging.getLogger(__name__)

SCHEMA_FILE = Path(__file__).with_name("sql") / "local_schema.sql"


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open the persistent local DuckDB database with resource limits."""
    settings.db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.db_path), read_only=read_only)
    if not read_only:
        con.execute(f"SET memory_limit = '{settings.memory_limit}'")
        con.execute(f"SET threads = {max(1, int(settings.threads))}")
    return con


@contextlib.contextmanager
def transaction(con: duckdb.DuckDBPyConnection) -> Iterator[duckdb.DuckDBPyConnection]:
    """Explicit transaction scope with rollback on error."""
    con.execute("BEGIN TRANSACTION")
    try:
        yield con
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def execute_script(con: duckdb.DuckDBPyConnection, script: str) -> None:
    """Execute a multi-statement SQL script.

    Statements are executed one by one; blank lines and ``--`` comments are
    skipped. The project's own scripts never contain semicolons inside string
    literals, so a simple split is safe here.
    """
    statements = []
    buffer: list[str] = []
    for line in script.splitlines():
        stripped = line.strip()
        if stripped.startswith("--") or not stripped:
            continue
        buffer.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(buffer).rstrip(";").strip())
            buffer = []
    if buffer:
        statements.append("\n".join(buffer).strip())
    for statement in statements:
        if statement:
            con.execute(statement)


def init_database(con: duckdb.DuckDBPyConnection) -> None:
    """Create all schemas and tables if they do not exist."""
    execute_script(con, SCHEMA_FILE.read_text(encoding="utf-8"))
    log.info("database schema initialized")


def database_size_bytes(settings: Settings) -> int:
    try:
        return settings.db_path.stat().st_size
    except FileNotFoundError:
        return 0
