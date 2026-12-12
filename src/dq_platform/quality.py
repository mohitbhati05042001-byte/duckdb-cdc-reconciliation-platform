"""Reusable data quality framework.

Rules are registered with an id, severity (CRITICAL / WARNING / INFORMATIONAL)
and scope (record / dataset / cross_source). Every execution persists:
  * quality.dq_rule_results   - one row per rule per source per batch
  * quality.dq_record_failures - one row per failing record per rule
  * quarantine.records        - every record with a CRITICAL failure (never deleted)
  * quality.dq_summary        - per-source quality score

Quality score formula (documented in docs/data_quality_rules.md):

    record_penalty = max penalty of all failed rules for that record
                     (CRITICAL=1.0, WARNING=0.5, INFORMATIONAL=0.25)
    quality_score  = 100 * (1 - sum(record_penalty) / total_records)

A record is INVALID when it has at least one CRITICAL failure; it is then
quarantined and cannot reach the silver/gold layers. Warning records are
published but flagged; informational findings are logged only.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime

import duckdb

from .config import SOURCE_COLUMNS, SOURCE_PK, SOURCE_SYSTEMS, Settings
from .db import transaction
from .normalization import (
    has_whitespace_issue,
    is_valid_date,
    is_valid_email,
    is_valid_phone,
    normalize_email,
    normalize_name,
    parse_number,
)

log = logging.getLogger(__name__)

SEVERITY_ORDER = {"INFORMATIONAL": 1, "WARNING": 2, "CRITICAL": 3}
BRONZE_TABLE = {"CRM": "bronze.crm", "BILLING": "bronze.billing", "SUPPORT": "bronze.support"}


@dataclass(frozen=True)
class Rule:
    rule_id: str
    name: str
    severity: str
    scope: str
    description: str


RULES: list[Rule] = [
    Rule("DQ001", "duplicate_primary_key", "CRITICAL", "dataset",
         "The same source primary key appears more than once in a batch."),
    Rule("DQ002", "missing_customer_id", "CRITICAL", "record",
         "Source customer id is empty."),
    Rule("DQ003", "invalid_email_format", "WARNING", "record",
         "Non-empty email does not match the email pattern."),
    Rule("DQ004", "missing_email", "WARNING", "record",
         "Email is empty - identity resolution cannot use it."),
    Rule("DQ005", "missing_mandatory_name", "CRITICAL", "record",
         "Customer name (or first/last name) is empty."),
    Rule("DQ006", "invalid_date", "WARNING", "record",
         "A date/timestamp field is non-empty but cannot be parsed."),
    Rule("DQ007", "invalid_phone_format", "WARNING", "record",
         "Non-empty phone cannot be normalized to 10-15 digits."),
    Rule("DQ008", "negative_billing_amount", "CRITICAL", "record",
         "Billing amount is negative."),
    Rule("DQ009", "invalid_numeric_value", "CRITICAL", "record",
         "A numeric field contains a non-numeric or out-of-range value."),
    Rule("DQ010", "duplicate_business_key", "WARNING", "dataset",
         "Normalized email appears on multiple records of the same source."),
    Rule("DQ011", "nullability_violation", "WARNING", "record",
         "A required timestamp (updated_at) is missing."),
    Rule("DQ012", "whitespace_inconsistency", "INFORMATIONAL", "record",
         "A field contains leading/trailing or repeated whitespace."),
    Rule("DQ013", "inconsistent_capitalization", "INFORMATIONAL", "record",
         "Email is not stored in lowercase (normalized during processing)."),
    Rule("DQ014", "orphan_reference", "WARNING", "cross_source",
         "Billing references a CRM id that does not exist in the batch."),
    Rule("DQ015", "missing_source_record", "INFORMATIONAL", "cross_source",
         "A customer has no matching record in another source system."),
    Rule("DQ016", "inconsistent_customer_attributes", "INFORMATIONAL", "cross_source",
         "Same normalized email maps to different customer names across sources."),
    Rule("DQ017", "unexpected_column", "WARNING", "dataset",
         "Source file contains a column that is not part of the expected schema."),
    Rule("DQ018", "missing_column", "CRITICAL", "dataset",
         "Source file is missing an expected column."),
]
RULE_BY_ID = {rule.rule_id: rule for rule in RULES}


@dataclass
class Finding:
    source: str
    record_key: str
    rule_id: str
    field: str | None
    message: str
    raw_row: dict


@dataclass
class QualitySummary:
    source: str
    total: int
    valid: int
    warning: int
    invalid: int
    quarantined: int
    quality_score: float
    critical_failures: int = 0
    warning_failures: int = 0
    info_failures: int = 0


@dataclass
class BatchQualityResult:
    batch_id: str
    summaries: dict[str, QualitySummary] = field(default_factory=dict)
    critical_ratio: float = 0.0
    gate_status: str = "NOT_EVALUATED"

    @property
    def total_records(self) -> int:
        return sum(s.total for s in self.summaries.values())

    @property
    def quarantined(self) -> int:
        return sum(s.quarantined for s in self.summaries.values())


def register_rules(con: duckdb.DuckDBPyConnection) -> None:
    con.executemany(
        "INSERT INTO quality.dq_rule_registry (rule_id, name, severity, scope, description) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT (rule_id) DO NOTHING",
        [[r.rule_id, r.name, r.severity, r.scope, r.description] for r in RULES],
    )


def _read_bronze(con: duckdb.DuckDBPyConnection, batch_id: str, source: str) -> list[dict]:
    columns = SOURCE_COLUMNS[source]
    rows = con.execute(
        f"SELECT _row_number, {', '.join(columns)}, _raw_row FROM {BRONZE_TABLE[source]} "
        "WHERE _batch_id = ? ORDER BY _row_number",
        [batch_id],
    ).fetchall()
    result = []
    for row in rows:
        record = dict(zip(["row_number", *columns, "raw_row"], row))
        record["raw_row"] = record["raw_row"] or {}
        result.append(record)
    return result


def _record_key(source: str, record: dict) -> str:
    pk = (record.get(SOURCE_PK[source]) or "").strip()
    return pk if pk else f"ROW-{record['row_number']:06d}"


def _email_key(record: dict) -> str | None:
    return normalize_email(record.get("email"))


def _name(record: dict) -> str | None:
    if record.get("first_name") or record.get("last_name"):
        return " ".join(x for x in [record.get("first_name"), record.get("last_name")] if x)
    return record.get("customer_name")


def _evaluate_source(
    source: str, records: list[dict]
) -> tuple[dict[str, list[Finding]], dict[str, tuple[int, int]]]:
    """Record-level rules for one source. Returns findings + rule counters."""
    findings: dict[str, list[Finding]] = {}
    counters: dict[str, tuple[int, int]] = {}

    def add(rule_id: str, record: dict, field_name: str | None, message: str) -> None:
        rule = RULE_BY_ID[rule_id]
        findings.setdefault(rule_id, []).append(
            Finding(source, _record_key(source, record), rule_id, field_name, message, record["raw_row"])
        )

    pk_col = SOURCE_PK[source]
    pk_counts: dict[str, int] = {}
    email_counts: dict[str, int] = {}
    for record in records:
        pk = (record.get(pk_col) or "").strip()
        if pk:
            pk_counts[pk] = pk_counts.get(pk, 0) + 1
        email = _email_key(record)
        if email:
            email_counts[email] = email_counts.get(email, 0) + 1

    for record in records:
        pk = (record.get(pk_col) or "").strip()
        if pk and pk_counts.get(pk, 0) > 1:
            add("DQ001", record, pk_col, f"Primary key '{pk}' occurs {pk_counts[pk]} times")
        if not pk:
            add("DQ002", record, pk_col, "Customer id is empty")

        email = record.get("email")
        if email is None or str(email).strip() == "":
            add("DQ004", record, "email", "Email is empty")
        elif not is_valid_email(email):
            add("DQ003", record, "email", f"Invalid email: {email!r}")
        elif str(email) != str(email).strip().lower():
            add("DQ013", record, "email", "Email is not lowercase/trimmed")

        if not (_name(record) or "").strip():
            add("DQ005", record, "customer_name", "Customer name is empty")

        for date_field in ("updated_at", "created_at", "last_payment_date", "last_ticket_date"):
            value = record.get(date_field)
            if value not in (None, "") and not is_valid_date(value):
                add("DQ006", record, date_field, f"Invalid date {value!r} in {date_field}")

        phone = record.get("phone")
        if phone not in (None, "") and not is_valid_phone(phone):
            add("DQ007", record, "phone", f"Invalid phone: {phone!r}")

        if source == "BILLING":
            for amount_field in ("outstanding_amount", "total_paid"):
                amount = parse_number(record.get(amount_field))
                if amount is not None and amount < 0:
                    add("DQ008", record, amount_field, f"Negative amount {amount} in {amount_field}")
            for numeric_field in ("total_invoices", "total_paid", "outstanding_amount"):
                value = record.get(numeric_field)
                if value not in (None, "") and parse_number(value) is None:
                    add("DQ009", record, numeric_field, f"Non-numeric value {value!r}")
        if source == "SUPPORT":
            for numeric_field in ("total_tickets", "resolved_tickets", "open_tickets", "satisfaction_score"):
                value = record.get(numeric_field)
                if value not in (None, "") and parse_number(value) is None:
                    add("DQ009", record, numeric_field, f"Non-numeric value {value!r}")
            satisfaction = parse_number(record.get("satisfaction_score"))
            if satisfaction is not None and not (0 <= satisfaction <= 5):
                add("DQ009", record, "satisfaction_score", f"Satisfaction out of range: {satisfaction}")

        email_key = _email_key(record)
        if email_key and email_counts.get(email_key, 0) > 1:
            add("DQ010", record, "email", f"Email '{email_key}' occurs {email_counts[email_key]} times")

        if not (record.get("updated_at") or "").strip():
            add("DQ011", record, "updated_at", "updated_at is missing")

        for column in SOURCE_COLUMNS[source]:
            if has_whitespace_issue(record.get(column)):
                add("DQ012", record, column, f"Whitespace issue in {column}")
                break

    for rule in RULES:
        if rule.scope == "record":
            evaluated = len(records) if rule.rule_id not in ("DQ008", "DQ009") else len(records)
            counters[rule.rule_id] = (evaluated, len(findings.get(rule.rule_id, [])))
    counters["DQ001"] = (len([r for r in records if (r.get(pk_col) or "").strip()]), len(findings.get("DQ001", [])))
    counters["DQ010"] = (len([r for r in records if _email_key(r)]), len(findings.get("DQ010", [])))
    return findings, counters


def _evaluate_cross_source(
    all_records: dict[str, list[dict]],
) -> tuple[dict[str, list[Finding]], dict[str, tuple[int, int]]]:
    findings: dict[str, list[Finding]] = {}
    counters: dict[str, tuple[int, int]] = {}

    def add(rule_id: str, source: str, record: dict, field_name: str | None, message: str) -> None:
        findings.setdefault(rule_id, []).append(
            Finding(source, _record_key(source, record), rule_id, field_name, message, record["raw_row"])
        )

    crm_ids = {
        (r.get("crm_customer_id") or "").strip()
        for r in all_records.get("CRM", [])
        if (r.get("crm_customer_id") or "").strip()
    }
    crm_emails = {_email_key(r) for r in all_records.get("CRM", []) if _email_key(r)}

    evaluated_orphans = 0
    for record in all_records.get("BILLING", []):
        ref = (record.get("crm_reference_id") or "").strip()
        if ref:
            evaluated_orphans += 1
            if ref not in crm_ids:
                add("DQ014", "BILLING", record, "crm_reference_id", f"CRM reference '{ref}' not found")
    counters["DQ014"] = (evaluated_orphans, len(findings.get("DQ014", [])))

    evaluated_missing = 0
    for source in ("BILLING", "SUPPORT"):
        for record in all_records.get(source, []):
            email = _email_key(record)
            if email:
                evaluated_missing += 1
                if email not in crm_emails:
                    add("DQ015", source, record, "email", f"No CRM record for email '{email}'")
    for record in all_records.get("CRM", []):
        email = _email_key(record)
        if email:
            evaluated_missing += 1
            has_other = any(
                _email_key(r) == email
                for src in ("BILLING", "SUPPORT")
                for r in all_records.get(src, [])
            )
            if not has_other:
                add("DQ015", "CRM", record, "email", f"No Billing/Support record for email '{email}'")
    counters["DQ015"] = (evaluated_missing, len(findings.get("DQ015", [])))

    by_email: dict[str, list[tuple[str, dict]]] = {}
    for source, records in all_records.items():
        for record in records:
            email = _email_key(record)
            if email:
                by_email.setdefault(email, []).append((source, record))
    evaluated_attr = 0
    for email, entries in by_email.items():
        names = {normalize_name(_name(rec)) for _, rec in entries} - {None}
        if len(names) > 1:
            evaluated_attr += len(entries)
            for source, record in entries:
                add("DQ016", source, record, "customer_name",
                    f"Conflicting names for '{email}': {sorted(names)}")
    counters["DQ016"] = (evaluated_attr, len(findings.get("DQ016", [])))
    return findings, counters


def _score(
    records: int,
    findings: list[Finding],
    settings: Settings,
) -> tuple[int, int, int, float]:
    penalties: dict[tuple[str, str], float] = {}
    for finding in findings:
        rule = RULE_BY_ID[finding.rule_id]
        penalty = {"CRITICAL": settings.penalty_critical,
                   "WARNING": settings.penalty_warning,
                   "INFORMATIONAL": settings.penalty_informational}[rule.severity]
        key = (finding.source, finding.record_key)
        penalties[key] = max(penalties.get(key, 0.0), penalty)
    critical_keys = {(f.source, f.record_key) for f in findings if RULE_BY_ID[f.rule_id].severity == "CRITICAL"}
    warning_keys = {(f.source, f.record_key) for f in findings if RULE_BY_ID[f.rule_id].severity == "WARNING"} - critical_keys
    invalid_records = len(critical_keys)
    warning_records = len(warning_keys)
    score = 100.0 * (1.0 - sum(penalties.values()) / records) if records else 100.0
    return invalid_records, warning_records, max(0.0, min(100.0, round(score, 2))), len(penalties)


def run_quality(
    con: duckdb.DuckDBPyConnection,
    settings: Settings,
    batch_id: str,
    run_id: str,
) -> BatchQualityResult:
    """Execute all quality rules for a batch (idempotent per batch)."""
    existing = con.execute(
        "SELECT status FROM quality.dq_runs WHERE batch_id = ?", [batch_id]
    ).fetchone()
    if existing and existing[0] == "COMPLETE":
        return _load_result(con, settings, batch_id)

    register_rules(con)
    started_at = datetime.now()
    with transaction(con):
        con.execute(
            "INSERT INTO quality.dq_runs (batch_id, run_id, status, started_at) VALUES (?, ?, 'PROCESSING', ?) "
            "ON CONFLICT (batch_id) DO UPDATE SET run_id = excluded.run_id, status = 'PROCESSING', "
            "started_at = excluded.started_at, finished_at = NULL",
            [batch_id, run_id, started_at],
        )
        for table in ("quality.dq_rule_results", "quality.dq_record_failures", "quality.dq_summary",
                      "quarantine.records", "quality.gate_results"):
            con.execute(f"DELETE FROM {table} WHERE batch_id = ?", [batch_id])

        all_records = {source: _read_bronze(con, batch_id, source) for source in SOURCE_SYSTEMS}
        source_findings: dict[str, list[Finding]] = {}
        counters: dict[str, dict[str, tuple[int, int]]] = {}
        for source in SOURCE_SYSTEMS:
            findings, source_counters = _evaluate_source(source, all_records[source])
            counters[source] = source_counters
            source_findings[source] = [f for group in findings.values() for f in group]

        cross_findings, cross_counters = _evaluate_cross_source(all_records)
        for source in SOURCE_SYSTEMS:
            for group in cross_findings.values():
                source_findings[source].extend(f for f in group if f.source == source)

        # schema drift as dataset-level rules
        drift = con.execute(
            "SELECT source_system, drift_type, COUNT(*) FROM bronze.schema_drift WHERE batch_id = ? "
            "GROUP BY source_system, drift_type", [batch_id]
        ).fetchall()
        drift_map = {(src, kind): count for src, kind, count in drift}

        result = BatchQualityResult(batch_id=batch_id)
        for source in SOURCE_SYSTEMS:
            records = all_records[source]
            findings = source_findings[source]
            total = len(records)
            invalid, warning, score, _ = _score(total, findings, settings)

            for rule in RULES:
                if rule.rule_id == "DQ017":
                    evaluated, failed = 1, 1 if drift_map.get((source, "EXTRA_COLUMN")) else 0
                elif rule.rule_id == "DQ018":
                    evaluated, failed = 1, 1 if drift_map.get((source, "MISSING_COLUMN")) else 0
                elif rule.scope == "cross_source":
                    applies = rule.rule_id != "DQ014" or source == "BILLING"
                    evaluated = len(records) if applies else 0
                    failed = len([f for f in findings if f.rule_id == rule.rule_id])
                else:
                    evaluated, failed = counters[source].get(rule.rule_id, (0, 0))
                con.execute(
                    "INSERT INTO quality.dq_rule_results (batch_id, source_system, rule_id, severity, "
                    "evaluated, failed, status, executed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [batch_id, source, rule.rule_id, rule.severity, evaluated, failed,
                     "PASS" if failed == 0 else "FAIL", started_at],
                )

            seen: set[tuple[str, str]] = set()
            for finding in findings:
                key = (finding.record_key, finding.rule_id)
                if key in seen:
                    continue
                seen.add(key)
                rule = RULE_BY_ID[finding.rule_id]
                con.execute(
                    "INSERT INTO quality.dq_record_failures (batch_id, source_system, record_key, rule_id, "
                    "severity, field_name, message, raw_row) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT DO NOTHING",
                    [batch_id, source, finding.record_key, finding.rule_id, rule.severity,
                     finding.field, finding.message, json.dumps(finding.raw_row)],
                )

            # quarantine every critically-invalid record (raw row retained)
            quarantined = con.execute(
                """
                SELECT record_key, string_agg(DISTINCT rule_id, ','), string_agg(DISTINCT message, ' | '),
                       any_value(raw_row)
                FROM quality.dq_record_failures
                WHERE batch_id = ? AND source_system = ? AND severity = 'CRITICAL'
                GROUP BY record_key
                """,
                [batch_id, source],
            ).fetchall()
            for record_key, rule_ids, reasons, raw_row in quarantined:
                con.execute(
                    "INSERT INTO quarantine.records (quarantine_id, batch_id, source_system, record_key, "
                    "severity, rule_ids, reasons, raw_row, quarantined_at) VALUES (?, ?, ?, ?, 'CRITICAL', ?, ?, ?, ?) "
                    "ON CONFLICT DO NOTHING",
                    [f"{batch_id}:{source}:{record_key}", batch_id, source, record_key,
                     rule_ids, reasons, raw_row, started_at],
                )

            severity_counts = {"CRITICAL": 0, "WARNING": 0, "INFORMATIONAL": 0}
            for finding in findings:
                severity_counts[RULE_BY_ID[finding.rule_id].severity] += 1
            con.execute(
                "INSERT INTO quality.dq_summary (batch_id, source_system, total_records, valid_records, "
                "warning_records, invalid_records, quarantined_records, critical_failures, warning_failures, "
                "info_failures, quality_score, executed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [batch_id, source, total, total - invalid, warning, invalid, len(quarantined),
                 severity_counts["CRITICAL"], severity_counts["WARNING"],
                 severity_counts["INFORMATIONAL"], score, started_at],
            )
            result.summaries[source] = QualitySummary(
                source, total, total - invalid, warning, invalid, len(quarantined), score,
                severity_counts["CRITICAL"], severity_counts["WARNING"], severity_counts["INFORMATIONAL"],
            )

        total_records = result.total_records
        result.critical_ratio = round(result.quarantined / total_records, 4) if total_records else 0.0
        result.gate_status = "PASSED" if result.critical_ratio <= settings.max_critical_ratio else "BLOCKED"
        con.execute(
            "INSERT INTO quality.gate_results (batch_id, critical_ratio, threshold, gate_status, evaluated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            [batch_id, result.critical_ratio, settings.max_critical_ratio, result.gate_status, started_at],
        )
        con.execute(
            "UPDATE quality.dq_runs SET status = 'COMPLETE', finished_at = ? WHERE batch_id = ?",
            [datetime.now(), batch_id],
        )
    log.info("quality evaluation complete", extra={
        "batch": batch_id, "critical_ratio": result.critical_ratio, "gate": result.gate_status,
    })
    return result


def _load_result(con: duckdb.DuckDBPyConnection, settings: Settings, batch_id: str) -> BatchQualityResult:
    rows = con.execute(
        "SELECT source_system, total_records, valid_records, warning_records, invalid_records, "
        "quarantined_records, quality_score, critical_failures, warning_failures, info_failures "
        "FROM quality.dq_summary WHERE batch_id = ?", [batch_id]
    ).fetchall()
    result = BatchQualityResult(batch_id=batch_id)
    for row in rows:
        result.summaries[row[0]] = QualitySummary(row[0], *row[1:])
    gate = con.execute(
        "SELECT critical_ratio, gate_status FROM quality.gate_results WHERE batch_id = ?", [batch_id]
    ).fetchone()
    if gate:
        result.critical_ratio, result.gate_status = gate
    return result


def record_quality_status(
    con: duckdb.DuckDBPyConnection, batch_id: str, source: str, record_key: str
) -> tuple[str, str | None]:
    """Return (PASS|WARNING|QUARANTINED, reason) for one record in a batch."""
    row = con.execute(
        "SELECT count(*) FILTER (WHERE severity = 'CRITICAL'), count(*) FILTER (WHERE severity = 'WARNING'), "
        "string_agg(DISTINCT rule_id, ',') FROM quality.dq_record_failures "
        "WHERE batch_id = ? AND source_system = ? AND record_key = ?",
        [batch_id, source, record_key],
    ).fetchone()
    critical, warning, rule_ids = row
    if critical:
        return "QUARANTINED", rule_ids
    if warning:
        return "WARNING", rule_ids
    return "PASS", None
