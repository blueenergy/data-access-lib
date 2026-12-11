"""Shared data-collection (asset) catalog.

This module is the single source of truth for ``catalogs/collections_catalog.yaml``:
the declarative inventory of Mongo collections — what each collection is for,
who owns/produces/consumes it, its grain and key fields, retention, sensitivity,
and review state.

It is deliberately separate from the other two catalogs:

* ``data_pipelines_catalog.yaml`` answers "did the data arrive?"
  (source/storage/completeness/SLA).
* ``trading_metrics.yaml`` answers "how is the metric computed?"
  (definition/denominator/dimensions/constraints).
* ``collections_catalog.yaml`` answers "what is this collection, who owns it,
  who reads it, how long should it live?"

Resolution order (so local overrides still work):
  1. ``COLLECTIONS_CATALOG`` env var, if set and the file exists.
  2. The packaged ``catalogs/collections_catalog.yaml``.

Consumers should import ``load_collections_catalog`` /
``collections_catalog_path`` instead of reading a hard-coded path.
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

try:
    from importlib.resources import files as _ir_files  # Python 3.9+
except Exception:  # pragma: no cover - very old runtimes
    _ir_files = None  # type: ignore

COLLECTIONS_CATALOG_ENV_VAR = "COLLECTIONS_CATALOG"
_PACKAGE_RESOURCE = ("stock_data_access.catalogs", "collections_catalog.yaml")

_ALLOWED_DOMAINS = {
    "market",
    "financial",
    "index",
    "etf",
    "sector",
    "fund",
    "ownership",
    "nlp",
    "ml",
    "ops",
    "reference",
    "other",
}
_ALLOWED_LAYERS = {"raw", "derived", "feature", "reference", "ops", "experiment", "ml"}
_ALLOWED_STATUSES = {
    "active",
    "frozen",
    "deprecated",
    "experiment",
    "cleanup_candidate",
    "unreviewed",
}
_ALLOWED_RETENTION_KINDS = {
    "permanent",
    "rolling",
    "ttl",
    "one_off",
    "latest_only",
    "undecided",
}
_ALLOWED_SENSITIVITIES = {"internal", "admin_only"}
_ALLOWED_DATE_KINDS = {"date_string", "bson_date", "period_end", "none"}
_ALLOWED_REVIEWERS = {"human", "agent"}

_KEY_RE = re.compile(r"^([a-z][a-z0-9_]*)\.([a-z][a-z0-9_]*)$")
_REQUIRED_COLLECTION_KEYS = (
    "key",
    "title",
    "description",
    "used_for",
    "domain",
    "layer",
    "status",
    "owner",
    "grain",
    "date_field",
    "date_kind",
    "retention",
    "sensitivity",
    "reviewed",
)


def _packaged_path() -> Optional[Path]:
    """Filesystem path to the packaged catalog, or None if unavailable."""
    if _ir_files is not None:
        try:
            res = _ir_files(_PACKAGE_RESOURCE[0]).joinpath(_PACKAGE_RESOURCE[1])
            p = Path(str(res))
            if p.is_file():
                return p
        except Exception:
            pass
    # Fallback for editable/source layouts where importlib.resources misses.
    local = Path(__file__).resolve().parent / "catalogs" / _PACKAGE_RESOURCE[1]
    return local if local.is_file() else None


def collections_catalog_path(override: Optional[str] = None) -> Path:
    """Return the resolved catalog path (env override > packaged copy).

    Raises FileNotFoundError when neither an override nor the packaged file is
    available.
    """
    if override:
        p = Path(override)
        if p.is_file():
            return p
        raise FileNotFoundError(f"collections catalog override not found: {override}")

    env_path = os.getenv(COLLECTIONS_CATALOG_ENV_VAR, "").strip()
    if env_path:
        p = Path(env_path)
        if p.is_file():
            return p

    packaged = _packaged_path()
    if packaged is not None:
        return packaged
    raise FileNotFoundError(
        "collections_catalog.yaml not found (no env override and no packaged copy)"
    )


def load_collections_registry(override: Optional[str] = None) -> Dict[str, Any]:
    """Return the whole registry document (databases + collections)."""
    import yaml  # local import so path-only importers do not need PyYAML

    p = collections_catalog_path(override)
    with open(p, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(
            f"collections catalog must be a mapping, got {type(data).__name__}"
        )
    return data


def load_collections_catalog(override: Optional[str] = None) -> List[Dict[str, Any]]:
    """Return collection entries, normalized to a list of dicts.

    ``database`` and ``collection`` are derived from the canonical
    ``<database>.<collection>`` key when not explicitly authored.
    """
    registry = load_collections_registry(override)
    raw = registry.get("collections")
    if isinstance(raw, Mapping):
        raw = list(raw.values())
    entries: List[Dict[str, Any]] = []
    for item in raw or []:
        if not isinstance(item, Mapping):
            continue
        key = str(item.get("key") or "").strip()
        if not key:
            continue
        entry = dict(item)
        db_name, _, collection = key.partition(".")
        entry.setdefault("database", db_name)
        entry.setdefault("collection", collection)
        entries.append(entry)
    return entries


def collections_catalog_index(override: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Return ``{database.collection: entry}`` for the registry."""
    return {str(entry["key"]): entry for entry in load_collections_catalog(override)}


def find_collection(
    key_or_name: str, *, override: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """Find a collection by full key (``db.collection``) or unique bare name.

    Returns ``None`` when the name is unknown or ambiguous across databases.
    """
    needle = str(key_or_name or "").strip()
    if not needle:
        return None
    index = collections_catalog_index(override)
    if needle in index:
        return index[needle]
    matches = [entry for entry in index.values() if entry.get("collection") == needle]
    return matches[0] if len(matches) == 1 else None


def resolve_collection(
    key_or_name: str, *, override: Optional[str] = None
) -> Dict[str, Any]:
    """Resolve a collection or raise a descriptive ``KeyError``."""
    needle = str(key_or_name or "").strip()
    entry = find_collection(needle, override=override)
    if entry is not None:
        return entry
    index = collections_catalog_index(override)
    matches = [item for item in index.values() if item.get("collection") == needle]
    if len(matches) > 1:
        keys = sorted(str(item["key"]) for item in matches)
        raise KeyError(
            f"ambiguous collection name {needle!r}; use a full key: {', '.join(keys)}"
        )
    raise KeyError(f"unknown collection: {needle!r}")


def validate_collections_registry(registry: Mapping[str, Any]) -> List[str]:
    """Return a list of human-readable validation errors (empty = valid).

    The registry is a plain YAML data contract, not a pydantic model; consumers
    may layer stricter typing on top.
    """
    errors: List[str] = []
    if not isinstance(registry, Mapping):
        return [f"catalog must be a mapping, got {type(registry).__name__}"]

    if registry.get("schema_version") != 1:
        errors.append("schema_version must be 1")
    if not str(registry.get("updated") or "").strip():
        errors.append("updated date is required")

    databases = registry.get("databases")
    if not isinstance(databases, list) or not databases:
        errors.append("databases must be a non-empty list")
        databases = []
    db_keys: set[str] = set()
    for index, database in enumerate(databases):
        where = f"databases[{index}]"
        if not isinstance(database, Mapping):
            errors.append(f"{where}: must be a mapping")
            continue
        key = str(database.get("key") or "").strip()
        if not key:
            errors.append(f"{where}: key is required")
            continue
        if key in db_keys:
            errors.append(f"{where}: duplicate database key {key!r}")
        db_keys.add(key)
        if not str(database.get("title") or "").strip():
            errors.append(f"{where}: title is required")
        if not str(database.get("purpose") or "").strip():
            errors.append(f"{where}: purpose is required")
        sensitivity = database.get("sensitivity")
        if sensitivity is not None and sensitivity not in _ALLOWED_SENSITIVITIES:
            errors.append(
                f"{where}: sensitivity must be one of {sorted(_ALLOWED_SENSITIVITIES)}"
            )

    experiment_db = registry.get("experiment_database")
    if experiment_db is not None:
        if not isinstance(experiment_db, Mapping):
            errors.append("experiment_database must be a mapping")
        else:
            exp_key = str(experiment_db.get("key") or "").strip()
            if not exp_key:
                errors.append("experiment_database: key is required")
            elif exp_key in db_keys:
                errors.append(
                    "experiment_database: must not also be listed in databases"
                )

    raw_collections = registry.get("collections")
    if isinstance(raw_collections, Mapping):
        raw_collections = list(raw_collections.values())
    if not isinstance(raw_collections, list) or not raw_collections:
        errors.append("collections must be a non-empty list")
        return errors

    seen_keys: Dict[str, str] = {}
    for index, collection in enumerate(raw_collections):
        where = f"collections[{index}]"
        if not isinstance(collection, Mapping):
            errors.append(f"{where}: must be a mapping")
            continue

        key = str(collection.get("key") or "").strip()
        if not key:
            errors.append(f"{where}: key is required")
            continue
        where = f"collection '{key}'"
        match = _KEY_RE.match(key)
        if not match:
            errors.append(
                f"{where}: key must be '<database>.<collection>' using snake_case"
            )
            continue
        db_name = match.group(1)
        if db_name not in db_keys:
            errors.append(f"{where}: database {db_name!r} is not declared in databases")
        if key in seen_keys:
            errors.append(f"{where}: duplicate collection key")
        seen_keys[key] = key

        for required_key in _REQUIRED_COLLECTION_KEYS:
            if required_key not in collection:
                errors.append(f"{where}: missing required key {required_key!r}")

        title = str(collection.get("title") or "").strip()
        if not title:
            errors.append(f"{where}: title is required")
        description = str(collection.get("description") or "").strip()
        if len(description) < 12:
            errors.append(f"{where}: description must be at least 12 characters")
        if not str(collection.get("used_for") or "").strip():
            errors.append(f"{where}: used_for is required")

        domain = collection.get("domain")
        if domain not in _ALLOWED_DOMAINS:
            errors.append(f"{where}: domain must be one of {sorted(_ALLOWED_DOMAINS)}")
        layer = collection.get("layer")
        if layer not in _ALLOWED_LAYERS:
            errors.append(f"{where}: layer must be one of {sorted(_ALLOWED_LAYERS)}")
        status = collection.get("status")
        if status not in _ALLOWED_STATUSES:
            errors.append(f"{where}: status must be one of {sorted(_ALLOWED_STATUSES)}")

        owner = collection.get("owner")
        if not isinstance(owner, Mapping):
            errors.append(f"{where}: owner must be a mapping")
        elif not str(owner.get("repo") or "").strip():
            errors.append(f"{where}: owner.repo is required")
        else:
            owner_kind = owner.get("kind")
            if owner_kind is not None and owner_kind not in {
                "repo",
                "script",
                "manual",
                "unknown",
            }:
                errors.append(
                    f"{where}: owner.kind must be repo/script/manual/unknown"
                )

        if not str(collection.get("grain") or "").strip():
            errors.append(f"{where}: grain is required")
        date_kind = collection.get("date_kind")
        if date_kind not in _ALLOWED_DATE_KINDS:
            errors.append(f"{where}: date_kind must be one of {sorted(_ALLOWED_DATE_KINDS)}")
        if "date_field" not in collection:
            errors.append(f"{where}: date_field is required (use null for snapshots)")

        retention = collection.get("retention")
        if not isinstance(retention, Mapping):
            errors.append(f"{where}: retention must be a mapping")
        else:
            retention_kind = retention.get("kind")
            if retention_kind not in _ALLOWED_RETENTION_KINDS:
                errors.append(
                    f"{where}: retention.kind must be one of "
                    f"{sorted(_ALLOWED_RETENTION_KINDS)}"
                )

        sensitivity = collection.get("sensitivity")
        if sensitivity not in _ALLOWED_SENSITIVITIES:
            errors.append(
                f"{where}: sensitivity must be one of {sorted(_ALLOWED_SENSITIVITIES)}"
            )

        reviewed = collection.get("reviewed")
        if not isinstance(reviewed, Mapping):
            errors.append(f"{where}: reviewed must be a mapping")
        else:
            reviewer = reviewed.get("by")
            if reviewer not in _ALLOWED_REVIEWERS:
                errors.append(f"{where}: reviewed.by must be human or agent")
            if not str(reviewed.get("at") or "").strip():
                errors.append(f"{where}: reviewed.at is required")

        if status == "experiment":
            experiment = collection.get("experiment")
            if not isinstance(experiment, Mapping) or not str(
                experiment.get("expires_at") or ""
            ).strip():
                errors.append(
                    f"{where}: status=experiment requires experiment.expires_at"
                )

        fields = collection.get("fields")
        if fields is not None:
            if not isinstance(fields, list):
                errors.append(f"{where}: fields must be a list")
            else:
                for field_index, field in enumerate(fields):
                    field_where = f"{where} fields[{field_index}]"
                    if not isinstance(field, Mapping):
                        errors.append(f"{field_where}: must be a mapping")
                        continue
                    if not str(field.get("name") or "").strip():
                        errors.append(f"{field_where}: name is required")
                    if not str(field.get("meaning") or "").strip():
                        errors.append(f"{field_where}: meaning is required")

        indexes = collection.get("indexes")
        if indexes is not None:
            if not isinstance(indexes, list):
                errors.append(f"{where}: indexes must be a list")
            else:
                for index_entry, expected in enumerate(indexes):
                    if not isinstance(expected, Mapping):
                        errors.append(
                            f"{where} indexes[{index_entry}]: must be a mapping"
                        )
                    elif not isinstance(expected.get("fields"), list):
                        errors.append(
                            f"{where} indexes[{index_entry}]: fields must be a list"
                        )

        for section in ("producer", "consumers", "links"):
            value = collection.get(section)
            if value is not None and not isinstance(value, Mapping):
                errors.append(f"{where}: {section} must be a mapping")

    return errors


def validate_collections_catalog(
    registry: Optional[Mapping[str, Any]] = None,
    *,
    override: Optional[str] = None,
) -> List[str]:
    """Convenience wrapper: validate a registry or the packaged catalog."""
    data = registry if registry is not None else load_collections_registry(override)
    return validate_collections_registry(data)


__all__ = [
    "COLLECTIONS_CATALOG_ENV_VAR",
    "collections_catalog_path",
    "load_collections_registry",
    "load_collections_catalog",
    "collections_catalog_index",
    "find_collection",
    "resolve_collection",
    "validate_collections_registry",
    "validate_collections_catalog",
]
