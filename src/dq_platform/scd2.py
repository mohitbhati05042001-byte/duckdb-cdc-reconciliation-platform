"""Slowly Changing Dimension Type 2 for the unified customer dimension.

Business rules (documented in docs/scd_type_2_explanation.md):
  * A new version is created whenever the canonical customer attributes
    (name, email, phone, city, country, status) change.
  * The previous version is expired (valid_to set, is_current = FALSE) and a
    new current version is inserted - full history is preserved.
  * Exactly one current version exists per master customer id.
  * Deletes: when every source record of a customer is deleted, the current
    version is expired and a tombstone version (is_deleted = TRUE,
    customer_status = 'DELETED') is inserted, preserving the last known values.
  * If the customer reappears later, the tombstone is expired and a new active
    version becomes current.
  * record_hash comparison makes repeated execution idempotent: no duplicate
    versions are ever created for unchanged data.

Attribute precedence: CRM > BILLING > SUPPORT for contact fields (see
docs/architecture.md); each field takes the first non-empty value by
precedence from the most recently updated record of each source.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime

import duckdb

from .db import transaction
from .normalization import normalize_email, normalize_phone, normalize_text

log = logging.getLogger(__name__)

CONTACT_PRECEDENCE = ("CRM", "BILLING", "SUPPORT")


@dataclass
class Scd2Stats:
    masters_processed: int = 0
    new_versions: int = 0
    expired_versions: int = 0
    unchanged: int = 0
    delete_tombstones: int = 0


def _latest_by_source(rows: list[dict]) -> dict[str, dict]:
    latest: dict[str, dict] = {}
    for row in rows:
        current = latest.get(row["source_system"])
        if current is None or (row["source_updated_at"] or datetime.min) >= (current["source_updated_at"] or datetime.min):
            latest[row["source_system"]] = row
    return latest


def _first_value(records: list[dict], field: str):
    for record in records:
        value = record.get(field)
        if value not in (None, ""):
            return value
    return None


def canonical_attributes(records: list[dict]) -> dict:
    """Build the canonical customer attributes from active silver records."""
    by_source = _latest_by_source(records)
    ordered = [by_source[s] for s in CONTACT_PRECEDENCE if s in by_source]
    crm = by_source.get("CRM")
    customer_name = None
    if crm and (crm.get("first_name") or crm.get("last_name")):
        customer_name = " ".join(x for x in (crm.get("first_name"), crm.get("last_name")) if x)
    customer_name = customer_name or _first_value(ordered, "customer_name")
    email = normalize_email(_first_value(ordered, "email"))
    phone = normalize_phone(_first_value(ordered, "phone"))
    city = normalize_text(_first_value(ordered, "city"))
    country = normalize_text(_first_value(ordered, "country"))
    status = normalize_text(_first_value(ordered, "customer_status")) or "UNKNOWN"
    return {
        "customer_name": customer_name,
        "email": email,
        "phone": phone,
        "city": city,
        "country": country,
        "customer_status": status,
    }


def _record_hash(attributes: dict, is_deleted: bool) -> str:
    payload = json.dumps({**attributes, "is_deleted": is_deleted}, sort_keys=True)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def _sk(master_id: str, record_hash: str, valid_from: datetime) -> str:
    return "SK-" + hashlib.sha1(
        f"{master_id}|{record_hash}|{valid_from.isoformat()}".encode()
    ).hexdigest()[:20].upper()


def process_scd2(con: duckdb.DuckDBPyConnection, batch_id: str, run_id: str | None = None) -> Scd2Stats:
    now = datetime.now()
    stats = Scd2Stats()

    current_rows = con.execute(
        "SELECT master_customer_id, customer_sk, customer_name, email, phone, city, country, "
        "customer_status, is_deleted, record_hash FROM gold.customer_scd2 WHERE is_current"
    ).fetchall()
    current = {row[0]: {
        "customer_sk": row[1], "customer_name": row[2], "email": row[3], "phone": row[4],
        "city": row[5], "country": row[6], "customer_status": row[7], "is_deleted": row[8],
        "record_hash": row[9],
    } for row in current_rows}

    silver_rows = con.execute(
        "SELECT c.source_system, c.source_customer_id, c.first_name, c.last_name, c.customer_name, "
        "c.email, c.phone, c.city, c.country, c.customer_status, c.source_updated_at, m.master_customer_id "
        "FROM silver.current_customers c "
        "JOIN silver.identity_map m USING (source_system, source_customer_id)"
    ).fetchall()
    columns = ["source_system", "source_customer_id", "first_name", "last_name", "customer_name",
               "email", "phone", "city", "country", "customer_status", "source_updated_at",
               "master_customer_id"]
    records_by_master: dict[str, list[dict]] = {}
    for row in silver_rows:
        record = dict(zip(columns, row))
        records_by_master.setdefault(record["master_customer_id"], []).append(record)

    identity_masters = {
        row[0] for row in con.execute(
            "SELECT DISTINCT master_customer_id FROM silver.identity_map"
        ).fetchall()
    }
    all_masters = sorted(set(current) | set(records_by_master))
    inserts: list[tuple] = []
    expirations: list[tuple] = []
    for master in all_masters:
        stats.masters_processed += 1
        records = records_by_master.get(master, [])
        existing = current.get(master)
        if records:
            attributes = canonical_attributes(records)
            is_deleted = False
        else:
            # all sources deleted: tombstone keeping the last known values
            if existing is None:
                continue
            if master not in identity_masters:
                # master was merged into another identity: retire it silently
                expirations.append((now, master, existing["customer_sk"]))
                stats.expired_versions += 1
                continue
            attributes = {key: existing[key] for key in
                          ("customer_name", "email", "phone", "city", "country")}
            attributes["customer_status"] = "DELETED"
            is_deleted = True
        record_hash = _record_hash(attributes, is_deleted)
        if existing and existing["record_hash"] == record_hash:
            stats.unchanged += 1
            continue
        if existing:
            expirations.append((now, master, existing["customer_sk"]))
            stats.expired_versions += 1
        sk = _sk(master, record_hash, now)
        inserts.append((sk, master, attributes["customer_name"], attributes["email"],
                        attributes["phone"], attributes["city"], attributes["country"],
                        attributes["customer_status"], is_deleted, now, None, True, record_hash, now))
        stats.new_versions += 1
        if is_deleted:
            stats.delete_tombstones += 1

    with transaction(con):
        for valid_to, master, sk in expirations:
            con.execute(
                "UPDATE gold.customer_scd2 SET valid_to = ?, is_current = FALSE "
                "WHERE master_customer_id = ? AND customer_sk = ? AND is_current",
                [valid_to, master, sk],
            )
        if inserts:
            con.executemany(
                "INSERT INTO gold.customer_scd2 (customer_sk, master_customer_id, customer_name, email, "
                "phone, city, country, customer_status, is_deleted, valid_from, valid_to, is_current, "
                "record_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT (customer_sk) DO NOTHING",
                inserts,
            )
        audit_id = hashlib.sha1(f"scd2:{batch_id}".encode()).hexdigest()[:24]
        con.execute(
            "INSERT INTO gold.scd2_audit (audit_id, run_id, batch_id, masters_processed, new_versions, "
            "expired_versions, unchanged, delete_tombstones, executed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (audit_id) DO UPDATE SET run_id = excluded.run_id, "
            "masters_processed = excluded.masters_processed, new_versions = excluded.new_versions, "
            "expired_versions = excluded.expired_versions, unchanged = excluded.unchanged, "
            "delete_tombstones = excluded.delete_tombstones, executed_at = excluded.executed_at",
            [audit_id, run_id, batch_id, stats.masters_processed, stats.new_versions,
             stats.expired_versions, stats.unchanged, stats.delete_tombstones, now],
        )
    log.info("SCD2 processed", extra={
        "batch": batch_id, "new_versions": stats.new_versions,
        "expired": stats.expired_versions, "unchanged": stats.unchanged,
        "tombstones": stats.delete_tombstones,
    })
    return stats


def check_scd2_invariants(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Return a list of invariant violations (empty when the dimension is valid)."""
    violations: list[str] = []
    duplicates = con.execute(
        "SELECT master_customer_id, count(*) FROM gold.customer_scd2 WHERE is_current "
        "GROUP BY master_customer_id HAVING count(*) > 1"
    ).fetchall()
    for master, count in duplicates:
        violations.append(f"{master} has {count} current versions")
    overlaps = con.execute(
        "SELECT a.master_customer_id FROM gold.customer_scd2 a JOIN gold.customer_scd2 b "
        "ON a.master_customer_id = b.master_customer_id AND a.customer_sk < b.customer_sk "
        "AND a.valid_from < COALESCE(b.valid_to, TIMESTAMP '9999-12-31') "
        "AND b.valid_from < COALESCE(a.valid_to, TIMESTAMP '9999-12-31')"
    ).fetchall()
    for (master,) in overlaps:
        violations.append(f"{master} has overlapping versions")
    orphans = con.execute(
        "SELECT DISTINCT master_customer_id FROM gold.customer_scd2 WHERE is_current "
        "AND master_customer_id NOT IN (SELECT master_customer_id FROM silver.identity_map)"
    ).fetchall()
    for (master,) in orphans:
        violations.append(f"{master} has no identity mapping")
    return violations
