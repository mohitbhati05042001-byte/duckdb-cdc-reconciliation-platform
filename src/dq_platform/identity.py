"""Deterministic customer identity resolution across source systems.

Matching hierarchy (documented in docs/architecture.md):
  1. exact normalized email
  2. verified CRM reference id (billing.crm_reference_id -> CRM id)
  3. exact normalized phone, only when it maps to exactly one cluster
  4. otherwise UNMATCHED; phone collisions across clusters are AMBIGUOUS

Customer names are never used to merge records automatically.
Master ids are derived deterministically from a cluster anchor, so re-running
the same data produces the same mapping (idempotent upsert).
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

import duckdb

from .db import transaction
from .normalization import normalize_email, normalize_phone, normalize_text

log = logging.getLogger(__name__)

METHOD_PRIORITY = {"EMAIL": 3, "CRM_REFERENCE": 2, "PHONE": 1, "NONE": 0}


@dataclass
class IdentityStats:
    records: int = 0
    masters: int = 0
    matched: int = 0
    unmatched: int = 0
    ambiguous: int = 0


class _UnionFind:
    def __init__(self) -> None:
        self.parent: dict[str, str] = {}
        self.sizes: dict[str, int] = {}

    def add(self, item: str) -> None:
        if item not in self.parent:
            self.parent[item] = item
            self.sizes[item] = 1

    def find(self, item: str) -> str:
        root = item
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[item] != root:
            self.parent[item], item = root, self.parent[item]
        return root

    def size(self, item: str) -> int:
        return self.sizes[self.find(item)]

    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            # deterministic: smaller root becomes the parent
            if rb < ra:
                ra, rb = rb, ra
            self.parent[rb] = ra
            self.sizes[ra] += self.sizes[rb]
            del self.sizes[rb]


def _master_id(anchor: str) -> str:
    return "MC-" + hashlib.sha1(anchor.encode("utf-8")).hexdigest()[:12].upper()


def resolve_identities(con: duckdb.DuckDBPyConnection, run_id: str | None = None) -> IdentityStats:
    rows = con.execute(
        "SELECT source_system, source_customer_id, email, phone, crm_reference_id "
        "FROM silver.current_customers ORDER BY source_system, source_customer_id"
    ).fetchall()
    if not rows:
        return IdentityStats()

    records = []
    for source, source_id, email, phone, crm_ref in rows:
        records.append({
            "key": f"{source}:{source_id}", "source": source, "id": source_id,
            "email": normalize_email(email), "phone": normalize_phone(phone),
            "crm_ref": normalize_text(crm_ref), "crm_id": source_id if source == "CRM" else None,
        })
    by_key = {r["key"]: r for r in records}

    uf = _UnionFind()
    for record in records:
        uf.add(record["key"])
    method: dict[str, str] = {r["key"]: "NONE" for r in records}

    # 1) exact normalized email
    by_email: dict[str, list[str]] = defaultdict(list)
    for record in records:
        if record["email"]:
            by_email[record["email"]].append(record["key"])
    for keys in by_email.values():
        if len(keys) > 1:
            for key in keys:
                uf.union(keys[0], key)
                method[key] = "EMAIL"

    # 2) verified CRM reference
    crm_by_id = {r["id"]: r["key"] for r in records if r["source"] == "CRM"}
    for record in records:
        if record["source"] == "BILLING" and record["crm_ref"] and record["crm_ref"] in crm_by_id:
            other = crm_by_id[record["crm_ref"]]
            uf.union(record["key"], other)
            for key in (record["key"], other):
                if METHOD_PRIORITY[method[key]] < METHOD_PRIORITY["CRM_REFERENCE"]:
                    method[key] = "CRM_REFERENCE"

    # 3) unique normalized phone (only for records still alone in their cluster)
    by_phone: dict[str, list[str]] = defaultdict(list)
    for record in records:
        if record["phone"]:
            by_phone[record["phone"]].append(record["key"])
    ambiguous_keys: dict[str, list[str]] = {}
    for phone, keys in by_phone.items():
        roots = {uf.find(k) for k in keys}
        if len(roots) <= 1:
            continue
        sizes = {k: uf.size(k) for k in keys}
        if all(size == 1 for size in sizes.values()):
            # every record is still alone: the phone unambiguously identifies one person
            for key in keys:
                uf.union(keys[0], key)
                if METHOD_PRIORITY[method[key]] < METHOD_PRIORITY["PHONE"]:
                    method[key] = "PHONE"
        else:
            # the phone is shared with an already-established identity: do NOT
            # merge clusters, only report the still-unassigned records
            for key in keys:
                if sizes[key] == 1:
                    ambiguous_keys[key] = [f"candidate-cluster:{r}" for r in sorted(roots)]

    clusters: dict[str, list[str]] = defaultdict(list)
    for key in by_key:
        clusters[uf.find(key)].append(key)

    now = datetime.now()
    stats = IdentityStats(records=len(records), masters=len(clusters))
    mapping_rows: list[tuple] = []
    ambiguous_rows: list[tuple] = []
    unmatched_rows: list[tuple] = []
    history_rows: list[tuple] = []

    existing = {
        (s, i): (m, st)
        for s, i, m, st in con.execute(
            "SELECT source_system, source_customer_id, master_customer_id, match_status FROM silver.identity_map"
        ).fetchall()
    }
    history_counts = {
        (s, i): count
        for s, i, count in con.execute(
            "SELECT source_system, source_customer_id, count(*) FROM silver.identity_map_history "
            "GROUP BY 1, 2"
        ).fetchall()
    }

    assigned_masters: set[str] = set()
    for root in sorted(clusters):
        members = sorted(clusters[root])
        emails = sorted({by_key[k]["email"] for k in members if by_key[k]["email"]})
        crm_ids = sorted({by_key[k]["id"] for k in members if by_key[k]["source"] == "CRM"})
        if emails:
            anchor = f"email:{emails[0]}"
        elif crm_ids:
            anchor = f"crm:{crm_ids[0]}"
        else:
            anchor = f"src:{members[0]}"
        # Master ids must be STABLE across runs, otherwise an email change would
        # fork a customer into a new master and destroy its SCD2 history.
        # Reuse an existing mapping when the cluster already has one; only
        # derive a new id for genuinely new identities.
        previous_masters = [
            existing[(by_key[k]["source"], by_key[k]["id"])][0]
            for k in members if (by_key[k]["source"], by_key[k]["id"]) in existing
        ]
        ranked = sorted(
            {m: previous_masters.count(m) for m in previous_masters}.items(),
            key=lambda item: (-item[1], item[0]),
        )
        master = next((m for m, _ in ranked if m not in assigned_masters), None)
        if master is None:
            master = _master_id(anchor)
            if master in assigned_masters:  # extremely unlikely hash collision / split cluster
                master = _master_id(anchor + ":" + members[0])
        assigned_masters.add(master)
        for key in members:
            record = by_key[key]
            if key in ambiguous_keys:
                status, method_name = "AMBIGUOUS", "PHONE"
                ambiguous_rows.append((record["source"], record["id"], json.dumps(ambiguous_keys[key]),
                                       "Phone matches records in multiple identity clusters", now))
                stats.ambiguous += 1
            elif len(members) > 1:
                cluster_method = max((method[k] for k in members),
                                     key=lambda m: METHOD_PRIORITY[m], default="NONE")
                if cluster_method == "NONE":
                    cluster_method = "EMAIL"
                method_name = method[key] if method[key] != "NONE" else cluster_method
                status = {"EMAIL": "MATCHED_EMAIL", "CRM_REFERENCE": "MATCHED_CRM_REFERENCE",
                          "PHONE": "MATCHED_PHONE"}[method_name]
                stats.matched += 1
            else:
                status, method_name = "UNMATCHED", "NONE"
                unmatched_rows.append((record["source"], record["id"],
                                       "No email, CRM reference or unique phone match", now))
                stats.unmatched += 1
            mapping_rows.append((record["source"], record["id"], master, method_name, status, now, run_id))
            previous = existing.get((record["source"], record["id"]))
            if previous is None or previous[0] != master or previous[1] != status:
                counter = history_counts.get((record["source"], record["id"]), 0)
                history_counts[(record["source"], record["id"])] = counter + 1
                history_id = hashlib.sha1(
                    f"{record['source']}:{record['id']}:{master}:{status}:{counter}".encode()
                ).hexdigest()[:24]
                history_rows.append((history_id, record["source"], record["id"], master, status, run_id, now))

    with transaction(con):
        con.executemany(
            "INSERT INTO silver.identity_map (source_system, source_customer_id, master_customer_id, "
            "mapping_method, match_status, mapped_at, run_id) VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (source_system, source_customer_id) DO UPDATE SET "
            "master_customer_id = excluded.master_customer_id, mapping_method = excluded.mapping_method, "
            "match_status = excluded.match_status, mapped_at = excluded.mapped_at, run_id = excluded.run_id",
            mapping_rows,
        )
        if history_rows:
            con.executemany(
                "INSERT INTO silver.identity_map_history (history_id, source_system, source_customer_id, "
                "master_customer_id, match_status, run_id, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT (history_id) DO NOTHING",
                history_rows,
            )
        con.execute("DELETE FROM silver.identity_ambiguous")
        con.execute("DELETE FROM silver.identity_unmatched")
        if ambiguous_rows:
            con.executemany(
                "INSERT INTO silver.identity_ambiguous (source_system, source_customer_id, candidate_master_ids, "
                "reason, recorded_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                ambiguous_rows,
            )
        if unmatched_rows:
            con.executemany(
                "INSERT INTO silver.identity_unmatched (source_system, source_customer_id, reason, recorded_at) "
                "VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                unmatched_rows,
            )
    log.info("identity resolution complete", extra={
        "records": stats.records, "masters": stats.masters,
        "matched": stats.matched, "unmatched": stats.unmatched, "ambiguous": stats.ambiguous,
    })
    return stats
