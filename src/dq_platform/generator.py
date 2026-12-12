"""Deterministic synthetic multi-source customer data generator.

All data is fabricated with a fixed random seed: the same seed and size always
produce byte-identical CSV files. Every batch is a FULL SNAPSHOT of the three
source systems at that point in time; the CDC engine derives INSERT / UPDATE /
DELETE events by diffing consecutive snapshots (snapshot-based CDC).

Intentional data quality issues are injected in every batch (duplicates,
missing/invalid emails, invalid phones, negative amounts, orphan references,
schema drift, ...). See docs/data_quality_rules.md for the full catalogue.
"""

from __future__ import annotations

import copy
import csv
import hashlib
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from .config import SOURCE_COLUMNS, SOURCE_SYSTEMS, Settings

BASE_TS = datetime(2025, 1, 1, 9, 0, 0)
BATCH_OFFSETS = {
    "b001_initial": 0,
    "b002_inserts": 30,
    "b003_updates": 60,
    "b004_deletes": 90,
    "b005_invalid": 120,
}
BATCH_DESCRIPTIONS = {
    "b001_initial": "Initial customer data from CRM, Billing and Support (with injected quality issues)",
    "b002_inserts": "New customer records inserted across the source systems",
    "b003_updates": "Existing records updated, including the SCD2 demo customer (email + city change)",
    "b004_deletes": "Selected customer records deleted from the source systems",
    "b005_invalid": "Additional records containing invalid data plus a schema drift example",
}
DEMO_INDEX = 7  # CRM-000008: email + city change demonstration

FIRST_NAMES = ["Aarav", "Priya", "Rohan", "Ananya", "Vikram", "Sneha", "Arjun", "Kavya", "Aditya", "Meera",
               "Ishaan", "Diya", "Kabir", "Riya", "Vivaan", "Nisha", "Dev", "Pooja", "Rahul", "Tara",
               "Nikhil", "Shreya", "Manish", "Neha", "Sanjay", "Aisha", "Karan", "Lakshmi", "Amit", "Sara"]
LAST_NAMES = ["Sharma", "Patel", "Reddy", "Iyer", "Khan", "Nair", "Gupta", "Singh", "Mehta", "Joshi",
              "Kulkarni", "Desai", "Bose", "Kapoor", "Rao", "Verma", "Chopra", "Menon", "Das", "Agarwal"]
CITIES = [("Mumbai", "India"), ("Delhi", "India"), ("Bengaluru", "India"), ("Hyderabad", "India"),
          ("Chennai", "India"), ("Pune", "India"), ("Kolkata", "India"), ("Ahmedabad", "India"),
          ("Jaipur", "India"), ("Kochi", "India"), ("Singapore", "Singapore"), ("Dubai", "UAE")]
STATUSES = ["ACTIVE", "ACTIVE", "ACTIVE", "INACTIVE", "SUSPENDED", "PROSPECT"]
CRM_COL = SOURCE_COLUMNS["CRM"]
BILLING_COL = SOURCE_COLUMNS["BILLING"]
SUPPORT_COL = SOURCE_COLUMNS["SUPPORT"]


@dataclass(frozen=True)
class Customer:
    index: int
    first_name: str
    last_name: str
    email: str
    phone: str
    city: str
    country: str


class SyntheticDataGenerator:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.n = settings.records_per_source

    # ------------------------------------------------------------------ universe
    def _universe(self) -> list[Customer]:
        rng = random.Random(self.settings.seed)
        customers: list[Customer] = []
        for i in range(self.n):
            first = rng.choice(FIRST_NAMES)
            last = rng.choice(LAST_NAMES)
            city, country = rng.choice(CITIES)
            email = f"{first.lower()}.{last.lower()}{i:04d}@example.com"
            phone = f"+91{rng.randint(6000000000, 9999999999)}"
            customers.append(Customer(i, first, last, email, phone, city, country))
        return customers

    @staticmethod
    def _ts(days: int, seconds: int) -> str:
        return (BASE_TS + timedelta(days=days, seconds=seconds)).strftime("%Y-%m-%d %H:%M:%S")

    # ------------------------------------------------------------------ records
    def _crm(self, c: Customer, days: int) -> dict[str, str]:
        return {
            "crm_customer_id": f"CRM-{c.index + 1:06d}",
            "first_name": c.first_name,
            "last_name": c.last_name,
            "email": c.email,
            "phone": c.phone,
            "city": c.city,
            "country": c.country,
            "customer_status": STATUSES[c.index % len(STATUSES)],
            "created_at": self._ts(0, c.index),
            "updated_at": self._ts(days, c.index),
        }

    def _billing(self, c: Customer, days: int) -> dict[str, str]:
        invoices = 1 + c.index % 25
        paid = round(invoices * 100.0 + (c.index % 7) * 12.5, 2)
        outstanding = round((c.index % 5) * 45.75, 2)
        return {
            "billing_customer_id": f"BIL-{c.index + 1:06d}",
            "crm_reference_id": f"CRM-{c.index + 1:06d}",
            "customer_name": f"{c.first_name} {c.last_name}",
            "email": c.email,
            "phone": c.phone,
            "total_invoices": str(invoices),
            "total_paid": f"{paid:.2f}",
            "outstanding_amount": f"{outstanding:.2f}",
            "last_payment_date": (BASE_TS + timedelta(days=days - 1)).strftime("%Y-%m-%d"),
            "updated_at": self._ts(days, c.index + 1),
        }

    def _support(self, c: Customer, days: int) -> dict[str, str]:
        tickets = 1 + c.index % 12
        open_tickets = c.index % 3
        return {
            "support_customer_id": f"SUP-{c.index + 1:06d}",
            "email": c.email,
            "customer_name": f"{c.first_name} {c.last_name}",
            "total_tickets": str(tickets),
            "resolved_tickets": str(tickets - open_tickets),
            "open_tickets": str(open_tickets),
            "last_ticket_date": (BASE_TS + timedelta(days=days - 2)).strftime("%Y-%m-%d"),
            "satisfaction_score": f"{3 + (c.index % 3) * 0.5:.1f}",
            "updated_at": self._ts(days, c.index + 2),
        }

    # ------------------------------------------------------------------ snapshots
    def build_snapshots(self) -> dict[str, dict[str, list[dict[str, str]]]]:
        customers = self._universe()
        n = self.n
        data: dict[str, dict[str, list[dict[str, str]]]] = {}

        # ---------------- batch 1: initial snapshot with injected issues
        crm = [self._crm(c, 0) for c in customers]
        billing = [self._billing(c, 0) for c in customers]
        support = [self._support(c, 0) for c in customers]

        # missing source records first (deterministic subset), so that every
        # injected issue below reliably lands on an existing record
        support = [r for i, r in enumerate(support) if i % 97 not in (0, 1)]
        billing = [r for i, r in enumerate(billing) if i % 89 not in (0, 1)]

        def at(records: list[dict], i: int) -> dict:
            return records[i % len(records)]

        def p(i: int) -> int:  # customer index modulo dataset size
            return i % n

        # full-row duplicates (duplicate primary keys)
        crm.append(copy.deepcopy(at(crm, 10)))
        crm.append(copy.deepcopy(at(crm, 11)))
        support.append(copy.deepcopy(at(support, 12)))

        # missing / invalid emails
        at(crm, 300)["email"] = ""
        at(crm, 301)["email"] = ""
        at(crm, 302)["email"] = "not-an-email"
        at(crm, 303)["email"] = "missing@domain"
        at(billing, 400)["email"] = "bad@@example.com"
        at(support, 401)["email"] = ""

        # missing customer id
        at(crm, 304)["crm_customer_id"] = ""
        at(support, 402)["support_customer_id"] = ""

        # inconsistent capitalization / whitespace
        for records in (crm, billing, support):
            for i, rec in enumerate(records):
                if i % 7 == 0 and rec.get("email"):
                    rec["email"] = rec["email"].upper()
                if i % 11 == 0:
                    for field in ("email", "city", "customer_name", "first_name"):
                        if field in rec and rec[field]:
                            rec[field] = "  " + rec[field] + " "
        at(crm, 305)["phone"] = "abc-phone"
        at(crm, 306)["phone"] = "12345"
        at(billing, 403)["phone"] = ""

        # missing timestamps
        at(crm, 307)["updated_at"] = ""
        at(support, 405)["updated_at"] = ""

        # invalid numerics / negative amounts
        at(billing, 500)["outstanding_amount"] = "-250.00"
        at(billing, 501)["total_paid"] = "-99.99"
        at(billing, 502)["total_invoices"] = "many"
        at(support, 503)["satisfaction_score"] = "great"
        at(support, 504)["total_tickets"] = "-5"

        # orphan billing references (no matching CRM record)
        for k in range(min(10, n)):
            orphan = at(billing, 600 + k)
            orphan["crm_reference_id"] = "CRM-999999"
            orphan["email"] = f"orphan.{k}@example.com"

        # duplicate business key: same email, different source ids
        if n > 25:
            at(crm, 20)["email"] = at(crm, 21)["email"]
            at(support, 20)["email"] = at(crm, 21)["email"]
            at(support, 20)["customer_name"] = (
                at(crm, 21)["first_name"].upper() + " " + at(crm, 21)["last_name"].upper()
            )

        data["b001_initial"] = {"CRM": crm, "BILLING": billing, "SUPPORT": support}

        # ---------------- batch 2: inserts (new customers)
        new_customers = []
        rng = random.Random(self.settings.seed + 2)
        for k in range(30):
            idx = n + k
            first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
            city, country = rng.choice(CITIES)
            new_customers.append(Customer(idx, first, last, f"{first.lower()}.{last.lower()}{idx:04d}@example.com",
                                          f"+91{rng.randint(6000000000, 9999999999)}", city, country))
        b2 = copy.deepcopy(data["b001_initial"])
        for k, c in enumerate(new_customers):
            b2["CRM"].append(self._crm(c, 30))
            if k < 25:
                b2["BILLING"].append(self._billing(c, 30))
            if k < 25:
                b2["SUPPORT"].append(self._support(c, 30))
        data["b002_inserts"] = b2

        # ---------------- batch 3: updates
        b3 = copy.deepcopy(b2)
        updated = [DEMO_INDEX] + [i for i in range(5, 30) if i != DEMO_INDEX]
        for i in updated:
            pos = p(i)
            for source, records in b3.items():
                for rec in records:
                    key_col = {"CRM": "crm_customer_id", "BILLING": "billing_customer_id",
                               "SUPPORT": "support_customer_id"}[source]
                    if rec.get(key_col) == f"{'CRM' if source == 'CRM' else 'BIL' if source == 'BILLING' else 'SUP'}-{pos + 1:06d}":
                        if i == DEMO_INDEX:
                            rec["email"] = "demo.updated@example.com"
                            if "city" in rec:
                                rec["city"] = "Pune"
                                rec["country"] = "India"
                            if "customer_name" in rec:
                                rec["customer_name"] = "Demo Updated Customer"
                        else:
                            if rec.get("email"):
                                rec["email"] = f"updated.{i}@example.com"
                            if "city" in rec and rec["city"]:
                                rec["city"] = CITIES[(i + 3) % len(CITIES)][0]
                        rec["updated_at"] = self._ts(60, i)
                        if source == "BILLING":
                            rec["outstanding_amount"] = f"{((i % 5) + 1) * 20.5:.2f}"
                        if source == "SUPPORT":
                            rec["total_tickets"] = str(int(rec.get("total_tickets") or 3) + 2)
                            rec["open_tickets"] = str((i % 2))
        data["b003_updates"] = b3

        # ---------------- batch 4: deletes
        b4 = copy.deepcopy(b3)
        delete_positions = {p(i) for i in range(100, 100 + max(1, min(12, n // 10)))}
        support_only = {p(n - 3)} if n > 5 else set()
        billing_only = {p(n - 4)} if n > 5 else set()
        for source in SOURCE_SYSTEMS:
            key_col = {"CRM": "crm_customer_id", "BILLING": "billing_customer_id",
                       "SUPPORT": "support_customer_id"}[source]
            kept = []
            for rec in b4[source]:
                raw_id = (rec.get(key_col) or "").strip()
                pos = None
                if raw_id:
                    try:
                        pos = int(raw_id.split("-")[-1]) - 1
                    except ValueError:
                        pos = None
                if pos in delete_positions:
                    continue
                if source == "SUPPORT" and pos in support_only:
                    continue
                if source == "BILLING" and pos in billing_only:
                    continue
                kept.append(rec)
            b4[source] = kept
        data["b004_deletes"] = b4

        # ---------------- batch 5: invalid data + schema drift
        b5 = copy.deepcopy(b4)
        for source in SOURCE_SYSTEMS:  # mutate existing records into invalid ones
            key_col = {"CRM": "crm_customer_id", "BILLING": "billing_customer_id",
                       "SUPPORT": "support_customer_id"}[source]
            for rec in b5[source]:
                raw_id = (rec.get(key_col) or "").strip()
                try:
                    pos = int(raw_id.split("-")[-1]) - 1 if raw_id else None
                except ValueError:
                    pos = None
                if pos is None:
                    continue
                if pos == p(40) and source == "CRM":
                    rec["email"] = "invalid at 40"
                if pos == p(41) and source == "CRM":
                    rec["phone"] = "xx"
                if pos == p(42) and source == "BILLING":
                    rec["outstanding_amount"] = "-1000.00"
                if pos == p(43) and source == "SUPPORT":
                    rec["satisfaction_score"] = "NaN-score"
                if pos == p(44) and source == "CRM":
                    rec["updated_at"] = ""

        # new invalid rows
        b5["CRM"].extend([
            {**{col: "" for col in CRM_COL}, "crm_customer_id": "CRM-900001",
             "first_name": "Broken", "last_name": "Email", "email": "broken-email",
             "phone": "+919999999999", "city": "Mumbai", "country": "India",
             "customer_status": "ACTIVE", "created_at": self._ts(120, 1),
             "updated_at": self._ts(120, 1)},
            {**{col: "" for col in CRM_COL}, "crm_customer_id": "CRM-900002",
             "first_name": "No", "last_name": "Email", "email": "",
             "phone": "+919999999998", "city": "Delhi", "country": "India",
             "customer_status": "ACTIVE", "created_at": self._ts(120, 2),
             "updated_at": self._ts(120, 2)},
            {**{col: "" for col in CRM_COL}, "crm_customer_id": "",
             "first_name": "Missing", "last_name": "Id", "email": "missing.id@example.com",
             "phone": "+919999999997", "city": "Pune", "country": "India",
             "customer_status": "ACTIVE", "created_at": self._ts(120, 3),
             "updated_at": self._ts(120, 3)},
            {**{col: "" for col in CRM_COL}, "crm_customer_id": "CRM-000001",
             "first_name": "Duplicate", "last_name": "Key", "email": "dup.pk@example.com",
             "phone": "+919999999996", "city": "Chennai", "country": "India",
             "customer_status": "ACTIVE", "created_at": self._ts(120, 4),
             "updated_at": self._ts(120, 4)},
        ])
        b5["BILLING"].extend([
            {**{col: "" for col in BILLING_COL}, "billing_customer_id": "BIL-900001",
             "crm_reference_id": "CRM-900001", "customer_name": "Negative Amount",
             "email": "negative@example.com", "phone": "+919999999995",
             "total_invoices": "3", "total_paid": "100.00", "outstanding_amount": "-500.00",
             "last_payment_date": self._ts(120, 5), "updated_at": self._ts(120, 5)},
            {**{col: "" for col in BILLING_COL}, "billing_customer_id": "BIL-900002",
             "crm_reference_id": "CRM-900002", "customer_name": "Bad Number",
             "email": "badnumber@example.com", "phone": "+919999999994",
             "total_invoices": "not-a-number", "total_paid": "abc",
             "outstanding_amount": "xyz", "last_payment_date": "not-a-date",
             "updated_at": self._ts(120, 6)},
        ])
        b5["SUPPORT"].extend([
            {**{col: "" for col in SUPPORT_COL}, "support_customer_id": "SUP-900001",
             "email": "support.invalid@example.com", "customer_name": "Bad Score",
             "total_tickets": "2", "resolved_tickets": "1", "open_tickets": "x",
             "last_ticket_date": self._ts(120, 7), "satisfaction_score": "excellent",
             "updated_at": self._ts(120, 7)},
        ])
        # exact duplicate row
        b5["CRM"].append(copy.deepcopy(b5["CRM"][0]))
        # schema drift: unexpected column only present in the batch-5 CRM file
        # (deterministic assignment - never use Python's salted hash() for data)
        for rec in b5["CRM"]:
            digest = hashlib.sha256(str(rec.get("crm_customer_id")).encode()).hexdigest()
            rec["loyalty_tier"] = "GOLD" if int(digest[:2], 16) % 2 else "SILVER"
        data["b005_invalid"] = b5
        return data

    # ------------------------------------------------------------------ files
    def generate(self, output_dir: Path | None = None, force: bool = False) -> dict:
        """Write CSV snapshots + manifest. Returns the manifest."""
        output_dir = Path(output_dir or self.settings.raw_data_dir)
        manifest_path = output_dir / "manifest.json"
        if manifest_path.exists() and not force:
            return json.loads(manifest_path.read_text(encoding="utf-8"))
        output_dir.mkdir(parents=True, exist_ok=True)
        snapshots = self.build_snapshots()
        manifest: dict = {
            "generator": "dq_platform.generator.SyntheticDataGenerator",
            "seed": self.settings.seed,
            "records_per_source": self.n,
            "synthetic": True,
            "warning": "All customer information is synthetic and generated with a fixed seed.",
            "generated_from": BASE_TS.isoformat(),
            "batches": [],
        }
        for batch_id in self.settings.batches:
            batch_dir = output_dir / batch_id
            batch_dir.mkdir(parents=True, exist_ok=True)
            entry = {"batch_id": batch_id, "description": BATCH_DESCRIPTIONS[batch_id], "files": {}}
            for source in SOURCE_SYSTEMS:
                records = snapshots[batch_id][source]
                # union of expected columns and any drifted extra columns
                header = list(SOURCE_COLUMNS[source])
                for rec in records:
                    for col in rec:
                        if col not in header:
                            header.append(col)
                path = batch_dir / f"{source.lower()}.csv"
                with path.open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=header)
                    writer.writeheader()
                    for rec in records:
                        writer.writerow({col: rec.get(col, "") for col in header})
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                entry["files"][source] = {
                    "path": str(path.relative_to(output_dir)).replace("\\", "/"),
                    "rows": len(records),
                    "sha256": digest,
                    "columns": header,
                }
            manifest["batches"].append(entry)
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        return manifest
