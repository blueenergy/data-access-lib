"""Shared trading-metric caliber registry.

This module is the single source of truth for ``catalogs/trading_metrics.yaml``:
the declarative spec of how each trading/research metric is defined — facts,
dimensions, denominators, additivity constraints, quality checks, standards,
and the MCP/code path that owns the implementation.

It is deliberately separate from :mod:`stock_data_access.pipeline_catalog`:

* ``data_pipelines_catalog.yaml`` answers "did the data arrive?"
  (source/storage/completeness/SLA).
* ``trading_metrics.yaml`` answers "how is the metric computed?"
  (definition/denominator/dimensions/constraints).

Resolution order (so local overrides still work):
  1. ``TRADING_METRICS_CATALOG`` env var, if set and the file exists.
  2. The packaged ``catalogs/trading_metrics.yaml``.

Consumers should import :func:`load_metrics_catalog` / :func:`find_metric`
instead of reading a hard-coded path.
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

REGISTRY_ENV_VAR = "TRADING_METRICS_CATALOG"
_PACKAGE_RESOURCE = ("stock_data_access.catalogs", "trading_metrics.yaml")

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_ALLOWED_STATUSES = {
    "active",
    "research",
    "frozen",
    "unavailable",
    "deprecated",
}
_ALLOWED_CATEGORIES = {
    "index",
    "breadth",
    "turnover",
    "northbound",
    "margin",
    "valuation",
    "scoring",
    "research",
    "portfolio",
}
_REQUIRED_METRIC_KEYS = (
    "name",
    "display_name",
    "category",
    "status",
    "unit",
    "definition",
    "facts",
    "dimensions",
    "constraints",
    "source_of_truth",
    "aliases",
    "deprecated_aliases",
)
_FACT_KINDS_REQUIRING_FIELDS = {
    "mongo_collection",
    "external_api",
    "computed_panel",
}


def _packaged_path() -> Optional[Path]:
    """Filesystem path to the packaged registry, or None if unavailable."""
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


def registry_path(override: Optional[str] = None) -> Path:
    """Return the resolved registry path (env override > packaged copy).

    Raises FileNotFoundError when neither an override nor the packaged file is
    available.
    """
    if override:
        p = Path(override)
        if p.is_file():
            return p
        raise FileNotFoundError(f"metrics registry override not found: {override}")

    env_path = os.getenv(REGISTRY_ENV_VAR, "").strip()
    if env_path:
        p = Path(env_path)
        if p.is_file():
            return p

    packaged = _packaged_path()
    if packaged is not None:
        return packaged
    raise FileNotFoundError(
        "trading_metrics.yaml not found (no env override and no packaged copy)"
    )


def load_metrics_registry(override: Optional[str] = None) -> Dict[str, Any]:
    """Return the whole registry document (conventions + metrics)."""
    import yaml  # local import so path-only importers do not need PyYAML

    p = registry_path(override)
    with open(p, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"metrics registry must be a mapping, got {type(data).__name__}")
    return data


def load_metrics_catalog(override: Optional[str] = None) -> List[Dict[str, Any]]:
    """Return only the metric entries, normalized to a list of dicts."""
    data = load_metrics_registry(override)
    metrics = data.get("metrics")
    if isinstance(metrics, dict):
        metrics = list(metrics.values())
    return [m for m in (metrics or []) if isinstance(m, dict) and m.get("name")]


def validate_metrics_registry(registry: Mapping[str, Any]) -> List[str]:
    """Return a list of human-readable validation errors (empty = valid).

    This is intentionally dependency-free: the registry is a plain YAML data
    contract, not a pydantic model. Consumers may layer stricter typing on top.
    """
    errors: List[str] = []
    if not isinstance(registry, Mapping):
        return [f"registry must be a mapping, got {type(registry).__name__}"]

    if registry.get("schema_version") != 1:
        errors.append("schema_version must be 1")
    if not str(registry.get("registry") or "").strip():
        errors.append("registry name is required")
    if not str(registry.get("updated") or "").strip():
        errors.append("updated date is required")

    raw_metrics = registry.get("metrics")
    if isinstance(raw_metrics, dict):
        raw_metrics = list(raw_metrics.values())
    if not isinstance(raw_metrics, list) or not raw_metrics:
        errors.append("metrics must be a non-empty list")
        return errors

    seen_names: Dict[str, str] = {}
    seen_aliases: Dict[str, str] = {}

    for index, metric in enumerate(raw_metrics):
        where = f"metrics[{index}]"
        if not isinstance(metric, Mapping):
            errors.append(f"{where}: must be a mapping")
            continue

        name = str(metric.get("name") or "").strip()
        if name:
            where = f"metric '{name}'"
        else:
            errors.append(f"{where}: name is required")
            continue

        if not _NAME_RE.match(name):
            errors.append(f"{where}: name must be snake_case (got {name!r})")
        if name in seen_names:
            errors.append(f"{where}: duplicate metric name")
        seen_names[name] = name

        for key in _REQUIRED_METRIC_KEYS:
            if key not in metric:
                errors.append(f"{where}: missing required key {key!r}")

        category = metric.get("category")
        if category not in _ALLOWED_CATEGORIES:
            errors.append(f"{where}: category must be one of {sorted(_ALLOWED_CATEGORIES)}")

        status = metric.get("status")
        if status not in _ALLOWED_STATUSES:
            errors.append(f"{where}: status must be one of {sorted(_ALLOWED_STATUSES)}")

        unit = str(metric.get("unit") or "").strip()
        if not unit:
            errors.append(f"{where}: unit is required")

        definition = str(metric.get("definition") or "").strip()
        if len(definition) < 20:
            errors.append(f"{where}: definition must be at least 20 characters")

        aliases = metric.get("aliases")
        if aliases is None:
            aliases = []
        if not isinstance(aliases, list):
            errors.append(f"{where}: aliases must be a list")
            aliases = []
        for alias in aliases:
            alias_text = str(alias or "").strip()
            if not alias_text:
                errors.append(f"{where}: aliases contains an empty value")
                continue
            if alias_text == name:
                errors.append(f"{where}: alias equals metric name {alias_text!r}")
                continue
            if alias_text in seen_names:
                errors.append(f"{where}: alias {alias_text!r} collides with metric name")
                continue
            if alias_text in seen_aliases:
                errors.append(
                    f"{where}: alias {alias_text!r} already used by {seen_aliases[alias_text]!r}"
                )
                continue
            seen_aliases[alias_text] = name

        deprecated_aliases = metric.get("deprecated_aliases")
        if deprecated_aliases is None:
            deprecated_aliases = []
        if not isinstance(deprecated_aliases, list):
            errors.append(f"{where}: deprecated_aliases must be a list")
            deprecated_aliases = []
        for alias in deprecated_aliases:
            alias_text = str(alias or "").strip()
            if not alias_text:
                errors.append(f"{where}: deprecated_aliases contains an empty value")
                continue

        facts = metric.get("facts")
        if facts is None:
            facts = []
        if not isinstance(facts, list):
            errors.append(f"{where}: facts must be a list")
            facts = []
        if status not in {"unavailable", "deprecated"} and not facts:
            errors.append(f"{where}: facts must be non-empty unless status is unavailable/deprecated")
        for fact in facts:
            if not isinstance(fact, Mapping):
                errors.append(f"{where}: each fact must be a mapping")
                continue
            if not str(fact.get("source") or "").strip():
                errors.append(f"{where}: fact.source is required")
            kind = str(fact.get("kind") or "").strip()
            if not kind:
                errors.append(f"{where}: fact.kind is required")
            fields = fact.get("fields")
            if kind in _FACT_KINDS_REQUIRING_FIELDS and not isinstance(fields, list):
                errors.append(f"{where}: fact.fields must be a list for kind {kind!r}")

        dimensions = metric.get("dimensions")
        if not isinstance(dimensions, list):
            errors.append(f"{where}: dimensions must be a list")
            dimensions = []
        for dimension in dimensions:
            if not isinstance(dimension, Mapping) or not str(dimension.get("name") or "").strip():
                errors.append(f"{where}: each dimension must have a name")

        constraints = metric.get("constraints")
        if not isinstance(constraints, Mapping):
            errors.append(f"{where}: constraints must be a mapping")
        else:
            if not isinstance(constraints.get("additive"), bool):
                errors.append(f"{where}: constraints.additive must be a boolean")

        source_of_truth = metric.get("source_of_truth")
        if not isinstance(source_of_truth, Mapping):
            errors.append(f"{where}: source_of_truth must be a mapping")
        elif not any(
            str(source_of_truth.get(key) or "").strip()
            for key in ("mcp_tool", "code", "collection")
        ):
            errors.append(
                f"{where}: source_of_truth must name at least one of mcp_tool/code/collection"
            )

        standards = metric.get("standards")
        if standards is not None and not isinstance(standards, list):
            errors.append(f"{where}: standards must be a list")

    return errors


def validate_metrics_catalog(registry: Mapping[str, Any]) -> List[str]:
    """Alias for :func:`validate_metrics_registry` (kept for symmetry)."""
    return validate_metrics_registry(registry)


def metric_index(override: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Return ``{canonical_name: metric}`` for the registry."""
    return {str(metric["name"]): metric for metric in load_metrics_catalog(override)}


def find_metric(
    name_or_alias: str,
    *,
    override: Optional[str] = None,
    allow_deprecated_alias: bool = False,
) -> Optional[Dict[str, Any]]:
    """Resolve a canonical name or alias to a metric.

    Deprecated aliases are **not** resolved by default: a query for
    "北向净流入" must not silently return ``northbound_turnover`` (成交额).
    """
    needle = str(name_or_alias or "").strip()
    if not needle:
        return None
    for metric in load_metrics_catalog(override):
        if needle == str(metric.get("name")):
            return metric
        if needle in [str(alias) for alias in (metric.get("aliases") or [])]:
            return metric
    if allow_deprecated_alias:
        for metric in load_metrics_catalog(override):
            if needle in [str(alias) for alias in (metric.get("deprecated_aliases") or [])]:
                return metric
    return None


def resolve_metric(name_or_alias: str, *, override: Optional[str] = None) -> Dict[str, Any]:
    """Resolve a name/alias or raise a descriptive KeyError.

    A deprecated alias raises instead of resolving, with the canonical name in
    the message so callers can fix the reference.
    """
    metric = find_metric(name_or_alias, override=override)
    if metric is not None:
        return metric

    needle = str(name_or_alias or "").strip()
    for candidate in load_metrics_catalog(override):
        if needle in [str(alias) for alias in (candidate.get("deprecated_aliases") or [])]:
            raise KeyError(
                f"{needle!r} is a deprecated alias of {candidate['name']!r}; "
                f"use {candidate['name']!r} explicitly"
            )
    raise KeyError(f"unknown metric or alias: {needle!r}")


__all__ = [
    "REGISTRY_ENV_VAR",
    "registry_path",
    "load_metrics_registry",
    "load_metrics_catalog",
    "validate_metrics_registry",
    "validate_metrics_catalog",
    "metric_index",
    "find_metric",
    "resolve_metric",
]
