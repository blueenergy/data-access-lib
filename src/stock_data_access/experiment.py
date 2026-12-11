"""Experiment data guardrails.

All ad-hoc / exploratory writes must go to ``quant_experiment``
(``EXPERIMENT_DB_NAME``), never to production databases. This module makes the
convention enforceable instead of relying on memory:

* collection names must start with ``exp_`` and use snake_case;
* every experiment needs an owner, a purpose and an expiry date;
* expiry must be in the future and no more than ``MAX_TTL_DAYS`` out;
* a registry entry is upserted into ``finance.experiment_registry`` so expired
  experiments can be found without scanning the data itself.

The registry lives in the operational ``finance`` database (not in
``quant_experiment``) so dropping an experiment collection does not erase its
audit trail.
"""
from __future__ import annotations

import os
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, Mapping, Optional, Union

from pymongo import ASCENDING

from .mongo_context import get_db

EXPERIMENT_DB_ENV_VAR = "EXPERIMENT_DB_NAME"
DEFAULT_EXPERIMENT_DB = "quant_experiment"
EXPERIMENT_COLLECTION_PREFIX = "exp_"
EXPERIMENT_COLLECTION_RE = re.compile(r"^exp_[a-z0-9]+(?:_[a-z0-9]+)*$")

REGISTRY_DB_ENV_VAR = "EXPERIMENT_REGISTRY_DB"
DEFAULT_REGISTRY_DB = "finance"
REGISTRY_COLLECTION = "experiment_registry"

DEFAULT_TTL_DAYS = 30
MAX_TTL_DAYS = 180
_MIN_PURPOSE_LENGTH = 10

_SOURCE_KEY_RE = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")


def get_experiment_db(db_name: Optional[str] = None):
    """Return the experiment database handle (default: ``quant_experiment``)."""
    name = (
        db_name
        or os.getenv(EXPERIMENT_DB_ENV_VAR)
        or DEFAULT_EXPERIMENT_DB
    ).strip()
    return get_db(db_name=name)


def get_experiment_registry_collection(db_name: Optional[str] = None):
    """Return the experiment registry collection (default: ``finance``)."""
    name = (
        db_name
        or os.getenv(REGISTRY_DB_ENV_VAR)
        or DEFAULT_REGISTRY_DB
    ).strip()
    return get_db(db_name=name)[REGISTRY_COLLECTION]


def normalize_owner(owner: Union[str, Mapping[str, Any]]) -> Dict[str, str]:
    """Normalize an owner string/mapping to ``{"repo": ...}``."""
    if isinstance(owner, str):
        text = owner.strip()
        if not text:
            raise ValueError("owner is required")
        return {"repo": text}
    if isinstance(owner, Mapping):
        doc = {
            str(key).strip(): str(value).strip()
            for key, value in owner.items()
            if value is not None and str(value).strip()
        }
        if not doc.get("repo"):
            raise ValueError("owner.repo is required")
        return doc
    raise ValueError("owner must be a repo string or a mapping with repo")


def normalize_expires_at(
    value: Union[str, date, datetime],
    *,
    now: Optional[datetime] = None,
    max_ttl_days: int = MAX_TTL_DAYS,
) -> datetime:
    """Parse an expiry value and return an aware UTC datetime.

    Accepted forms: ``date``, ``datetime``, ``YYYY-MM-DD``, or ISO-8601.
    Naive datetimes are treated as UTC (the platform's metadata convention).
    """
    moment = now or datetime.now(timezone.utc)
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    else:
        text = str(value or "").strip()
        if not text:
            raise ValueError("expires_at is required")
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(
                "expires_at must be a date/datetime or ISO-8601 string"
            ) from exc

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)

    if parsed <= moment:
        raise ValueError("expires_at must be in the future")
    if parsed > moment + timedelta(days=max_ttl_days):
        raise ValueError(
            f"expires_at must be within {max_ttl_days} days; "
            "extend the experiment explicitly if more time is needed"
        )
    return parsed


def ensure_experiment_registry_indexes(registry: Any) -> None:
    """Create the registry indexes used by the expiry/governance views."""
    create_index = getattr(registry, "create_index", None)
    if create_index is None:  # pragma: no cover - custom test double
        return
    create_index([("expires_at", ASCENDING)])
    create_index([("status", ASCENDING), ("expires_at", ASCENDING)])
    create_index([("owner.repo", ASCENDING)])


def experiment_collection(
    name: str,
    *,
    owner: Union[str, Mapping[str, Any]],
    purpose: str,
    expires_at: Union[str, date, datetime],
    hypothesis: Optional[str] = None,
    source_collections: Optional[Iterable[str]] = None,
    expected_docs: Optional[int] = None,
    promotion_target: Optional[str] = None,
    notes: Optional[str] = None,
    db: Any = None,
    registry: Any = None,
    max_ttl_days: int = MAX_TTL_DAYS,
    allow_takeover: bool = False,
    allow_reopen: bool = False,
) -> Any:
    """Return the ``quant_experiment.exp_*`` collection after registering it.

    Raises ``ValueError`` when the name/owner/purpose/expiry violates the
    convention. Calling it again with the same owner refreshes ``expires_at``
    and the descriptive fields without changing the lifecycle ``status``.
    """
    collection_name = str(name or "").strip()
    if not EXPERIMENT_COLLECTION_RE.match(collection_name):
        raise ValueError(
            "experiment collection must match exp_<snake_case_topic> "
            f"(got {collection_name!r})"
        )

    normalized_owner = normalize_owner(owner)
    purpose_text = str(purpose or "").strip()
    if len(purpose_text) < _MIN_PURPOSE_LENGTH:
        raise ValueError(
            f"purpose must be at least {_MIN_PURPOSE_LENGTH} characters"
        )

    sources: list[str] = []
    for item in source_collections or []:
        source_key = str(item or "").strip()
        if not source_key:
            continue
        if not _SOURCE_KEY_RE.match(source_key):
            raise ValueError(
                f"source_collections entries must be '<database>.<collection>' "
                f"(got {source_key!r})"
            )
        sources.append(source_key)

    if expected_docs is not None:
        expected_docs = int(expected_docs)
        if expected_docs < 0:
            raise ValueError("expected_docs must be >= 0")

    now = datetime.now(timezone.utc)
    expiry = normalize_expires_at(expires_at, now=now, max_ttl_days=max_ttl_days)

    target_db = db if db is not None else get_experiment_db()
    registry_coll = (
        registry if registry is not None else get_experiment_registry_collection()
    )
    ensure_experiment_registry_indexes(registry_coll)

    existing = registry_coll.find_one({"_id": collection_name})
    if existing:
        existing_owner = existing.get("owner") or {}
        existing_repo = str(existing_owner.get("repo") or "").strip()
        if existing_repo and existing_repo != normalized_owner["repo"]:
            if not allow_takeover:
                raise ValueError(
                    f"{collection_name!r} is owned by {existing_repo!r}; "
                    "pass allow_takeover=True only after an explicit handover"
                )
        if existing.get("status") in {"promoted", "abandoned"} and not allow_reopen:
            raise ValueError(
                f"{collection_name!r} is already {existing.get('status')!r}; "
                "pass allow_reopen=True to reuse the name"
            )

    update = {
        "$set": {
            "collection": collection_name,
            "owner": normalized_owner,
            "purpose": purpose_text,
            "hypothesis": str(hypothesis).strip() if hypothesis else None,
            "source_collections": sources,
            "expires_at": expiry,
            "expected_docs": expected_docs,
            "promotion_target": promotion_target,
            "notes": str(notes).strip() if notes else None,
            "updated_at": now,
        },
        "$setOnInsert": {
            "created_at": now,
            "started_at": now,
            "status": "running",
            "cleanup_policy": "manual_after_expiry",
        },
    }
    registry_coll.update_one({"_id": collection_name}, update, upsert=True)
    return target_db[collection_name]


__all__ = [
    "EXPERIMENT_DB_ENV_VAR",
    "DEFAULT_EXPERIMENT_DB",
    "EXPERIMENT_COLLECTION_PREFIX",
    "EXPERIMENT_COLLECTION_RE",
    "REGISTRY_DB_ENV_VAR",
    "DEFAULT_REGISTRY_DB",
    "REGISTRY_COLLECTION",
    "DEFAULT_TTL_DAYS",
    "MAX_TTL_DAYS",
    "get_experiment_db",
    "get_experiment_registry_collection",
    "normalize_owner",
    "normalize_expires_at",
    "ensure_experiment_registry_indexes",
    "experiment_collection",
]
