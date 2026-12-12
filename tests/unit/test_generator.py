"""Unit tests: deterministic synthetic data generation."""

import json

import pytest

from dq_platform.config import Settings, load_settings
from dq_platform.generator import SyntheticDataGenerator


@pytest.fixture
def gen_settings(tmp_path):
    base = load_settings()
    return base.with_(records_per_source=50, raw_data_dir=tmp_path / "raw")


def _hashes(manifest):
    return [(b["batch_id"], s, f["sha256"]) for b in manifest["batches"] for s, f in b["files"].items()]


def test_generation_is_deterministic(gen_settings, tmp_path):
    m1 = SyntheticDataGenerator(gen_settings).generate(force=True)
    other = gen_settings.with_(raw_data_dir=tmp_path / "raw2")
    m2 = SyntheticDataGenerator(other).generate(force=True)
    assert _hashes(m1) == _hashes(m2)


def test_generation_seed_changes_data(gen_settings, tmp_path):
    m1 = SyntheticDataGenerator(gen_settings).generate(force=True)
    m2 = SyntheticDataGenerator(gen_settings.with_(seed=7, raw_data_dir=tmp_path / "raw7")).generate(force=True)
    assert _hashes(m1) != _hashes(m2)


def test_all_batches_and_sources_generated(gen_settings):
    manifest = SyntheticDataGenerator(gen_settings).generate(force=True)
    assert [b["batch_id"] for b in manifest["batches"]] == list(gen_settings.batches)
    for batch in manifest["batches"]:
        assert set(batch["files"]) == {"CRM", "BILLING", "SUPPORT"}
        assert all(f["rows"] > 0 for f in batch["files"].values())
    assert manifest["synthetic"] is True


def test_batch_semantics_inserts_and_deletes(gen_settings):
    manifest = SyntheticDataGenerator(gen_settings).generate(force=True)
    rows = {b["batch_id"]: {s: f["rows"] for s, f in b["files"].items()} for b in manifest["batches"]}
    assert rows["b002_inserts"]["CRM"] > rows["b001_initial"]["CRM"]
    assert rows["b004_deletes"]["CRM"] < rows["b003_updates"]["CRM"]


def test_intentional_quality_issues_present(gen_settings):
    synthetic = SyntheticDataGenerator(gen_settings)
    snapshots = synthetic.build_snapshots()
    crm = snapshots["b001_initial"]["CRM"]
    ids = [r["crm_customer_id"] for r in crm]
    assert len(ids) != len(set(ids)), "expected duplicate primary keys"
    assert any(r["email"] == "" for r in crm), "expected missing emails"
    assert any("@" not in r["email"] for r in crm if r["email"]), "expected invalid emails"
    billing = snapshots["b001_initial"]["BILLING"]
    assert any((r["outstanding_amount"] or "").startswith("-") for r in billing), "expected negative amounts"
    assert any(r["crm_reference_id"] == "CRM-999999" for r in billing), "expected orphan references"


def test_schema_drift_only_in_batch_5_crm(gen_settings):
    synthetic = SyntheticDataGenerator(gen_settings)
    snapshots = synthetic.build_snapshots()
    assert "loyalty_tier" not in snapshots["b001_initial"]["CRM"][0]
    assert "loyalty_tier" in snapshots["b005_invalid"]["CRM"][0]
    assert all("loyalty_tier" not in r for r in snapshots["b005_invalid"]["SUPPORT"])


def test_configurable_size(tmp_path):
    base = load_settings()
    small = base.with_(records_per_source=12, raw_data_dir=tmp_path / "raw")
    manifest = SyntheticDataGenerator(small).generate(force=True)
    assert manifest["records_per_source"] == 12
    # a few records are intentionally dropped for "missing source record" scenarios
    assert all(f["rows"] >= 8 for b in manifest["batches"] for f in b["files"].values())


def test_manifest_is_reused_without_force(gen_settings):
    first = SyntheticDataGenerator(gen_settings).generate(force=True)
    second = SyntheticDataGenerator(gen_settings).generate(force=False)
    assert first == second
    assert json.loads((gen_settings.raw_data_dir / "manifest.json").read_text())["seed"] == gen_settings.seed
