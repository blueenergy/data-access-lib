"""Tests for the shared collection (asset) catalog."""

from copy import deepcopy

from stock_data_access.collections_catalog import (
    collections_catalog_index,
    find_collection,
    load_collections_catalog,
    load_collections_registry,
    resolve_collection,
    validate_collections_registry,
)


def test_catalog_is_valid():
    registry = load_collections_registry()
    assert validate_collections_registry(registry) == []
    assert registry["schema_version"] == 1


def test_p0_coverage_and_databases():
    entries = load_collections_catalog()
    assert 45 <= len(entries) <= 70

    databases = {entry["database"] for entry in entries}
    assert {"quant_data", "quant_realtime", "quant_ml"} <= databases

    # P0 scope: finance (application data) must not be catalogued here.
    assert "finance" not in databases

    # quant_realtime and quant_ml are small enough to cover fully at P0.
    counts = {db: sum(1 for entry in entries if entry["database"] == db) for db in databases}
    assert counts["quant_realtime"] == 8
    assert counts["quant_ml"] == 9


def test_keys_are_unique():
    keys = [entry["key"] for entry in load_collections_catalog()]
    assert len(keys) == len(set(keys))


def test_known_entries_are_present():
    volume_price = resolve_collection("quant_data.volume_price")
    assert volume_price["status"] == "active"
    assert volume_price["owner"]["repo"] == "quant-data-engine"
    assert volume_price["retention"]["kind"] == "permanent"
    assert "原始价" in " ".join(volume_price["caveats"])

    predictions = resolve_collection("model_predictions")
    assert predictions["key"] == "quant_ml.model_predictions"
    assert predictions["layer"] == "ml"

    sector_strength = resolve_collection("realtime_sector_strength")
    assert sector_strength["retention"]["kind"] == "undecided"


def test_find_and_resolve():
    assert find_collection("volume_price")["key"] == "quant_data.volume_price"
    assert find_collection("quant_ml.model_predictions")["key"] == "quant_ml.model_predictions"
    assert find_collection("does_not_exist") is None

    index = collections_catalog_index()
    assert "quant_data.stock_info" in index
    assert index["quant_data.stock_info"]["title"] == "股票基础信息"


def test_experiment_database_is_declared_but_not_a_catalog_database():
    registry = load_collections_registry()
    experiment_db = registry["experiment_database"]
    assert experiment_db["key"] == "quant_experiment"
    assert experiment_db["sensitivity"] == "admin_only"
    assert "quant_experiment" not in {db["key"] for db in registry["databases"]}


def test_validation_requires_expiry_for_experiment_status():
    registry = deepcopy(load_collections_registry())
    entry = next(item for item in registry["collections"] if item["status"] == "active")
    entry["status"] = "experiment"
    entry.pop("experiment", None)
    errors = validate_collections_registry(registry)
    assert any("experiment.expires_at" in error for error in errors)


def test_validation_catches_bad_keys_and_values():
    registry = deepcopy(load_collections_registry())
    registry["collections"][0]["key"] = "not_a_full_key"
    registry["collections"][1]["status"] = "retired"
    errors = validate_collections_registry(registry)
    assert any("key must be" in error for error in errors)
    assert any("status must be" in error for error in errors)
