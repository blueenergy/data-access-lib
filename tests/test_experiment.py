"""Tests for experiment database guardrails."""

from datetime import date, datetime, timedelta, timezone

import mongomock
import pytest

from stock_data_access.experiment import (
    EXPERIMENT_COLLECTION_PREFIX,
    REGISTRY_COLLECTION,
    experiment_collection,
    normalize_expires_at,
    normalize_owner,
)


def _future(days: int = 10) -> datetime:
    return datetime.now(timezone.utc) + timedelta(days=days)


def _as_utc(value: datetime) -> datetime:
    """Mongo/mongomock returns naive datetimes; treat them as UTC."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


@pytest.fixture
def experiment_db():
    return mongomock.MongoClient()["quant_experiment"]


@pytest.fixture
def registry():
    return mongomock.MongoClient()["finance"][REGISTRY_COLLECTION]


def _register(experiment_db, registry, name="exp_demo_topic", **overrides):
    kwargs = dict(
        owner="quant-factor-research",
        purpose="验证一个研究假设的增量",
        expires_at=_future(10),
        db=experiment_db,
        registry=registry,
    )
    kwargs.update(overrides)
    return experiment_collection(name, **kwargs)


def test_experiment_collection_registers_and_returns_handle(experiment_db, registry):
    coll = _register(experiment_db, registry)

    assert coll.name == "exp_demo_topic"
    doc = registry.find_one({"_id": "exp_demo_topic"})
    assert doc["collection"] == "exp_demo_topic"
    assert doc["owner"] == {"repo": "quant-factor-research"}
    assert doc["status"] == "running"
    assert doc["cleanup_policy"] == "manual_after_expiry"
    assert _as_utc(doc["expires_at"]) > datetime.now(timezone.utc)
    assert doc["created_at"] <= doc["updated_at"]


def test_name_must_use_exp_prefix(experiment_db, registry):
    with pytest.raises(ValueError, match="exp_"):
        _register(experiment_db, registry, name="demo_topic")


def test_purpose_is_required(experiment_db, registry):
    with pytest.raises(ValueError, match="purpose"):
        _register(experiment_db, registry, purpose="短")


def test_expiry_must_be_future(experiment_db, registry):
    with pytest.raises(ValueError, match="future"):
        _register(experiment_db, registry, expires_at=_future(-1))


def test_expiry_is_capped(experiment_db, registry):
    with pytest.raises(ValueError, match="within 180 days"):
        _register(experiment_db, registry, expires_at=_future(200))


def test_owner_can_be_a_mapping(experiment_db, registry):
    _register(
        experiment_db,
        registry,
        owner={"repo": "quant-factor-research", "task": "scripts/probe.py"},
    )
    doc = registry.find_one({"_id": "exp_demo_topic"})
    assert doc["owner"]["task"] == "scripts/probe.py"


def test_rerun_same_owner_refreshes_expiry_and_keeps_status(experiment_db, registry):
    _register(experiment_db, registry, expires_at=_future(10))
    registry.update_one(
        {"_id": "exp_demo_topic"}, {"$set": {"status": "completed"}}
    )
    _register(experiment_db, registry, expires_at=_future(20))

    doc = registry.find_one({"_id": "exp_demo_topic"})
    assert doc["status"] == "completed"
    assert _as_utc(doc["expires_at"]) > datetime.now(timezone.utc) + timedelta(days=15)


def test_different_owner_requires_explicit_takeover(experiment_db, registry):
    _register(experiment_db, registry, owner="quant-factor-research")
    with pytest.raises(ValueError, match="owned by"):
        _register(experiment_db, registry, owner="quant-portfolio-research")


def test_promoted_experiment_requires_reopen(experiment_db, registry):
    _register(experiment_db, registry)
    registry.update_one({"_id": "exp_demo_topic"}, {"$set": {"status": "promoted"}})
    with pytest.raises(ValueError, match="promoted"):
        _register(experiment_db, registry)


def test_source_collections_are_validated(experiment_db, registry):
    with pytest.raises(ValueError, match="database"):
        _register(experiment_db, registry, source_collections=["bad_source"])

    _register(
        experiment_db,
        registry,
        source_collections=["quant_data.top_list", "quant_data.volume_price"],
    )
    doc = registry.find_one({"_id": "exp_demo_topic"})
    assert doc["source_collections"] == [
        "quant_data.top_list",
        "quant_data.volume_price",
    ]


def test_normalize_expires_at_accepts_date_and_string():
    parsed_date = normalize_expires_at(date(2027, 1, 1))
    assert parsed_date.tzinfo is not None
    assert parsed_date.hour == 0

    parsed_string = normalize_expires_at("2027-01-01T12:00:00Z")
    assert parsed_string.hour == 12


def test_normalize_owner():
    assert normalize_owner("quant-scorer") == {"repo": "quant-scorer"}
    assert normalize_owner({"repo": "quant-scorer", "task": "x.py"}) == {
        "repo": "quant-scorer",
        "task": "x.py",
    }
    with pytest.raises(ValueError):
        normalize_owner({"task": "x.py"})
