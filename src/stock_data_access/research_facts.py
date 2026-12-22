"""Research facts helpers shared by extraction, storage and diff.

The metric vocabulary lives in ``catalogs/research_fact_metrics.yaml``.  This
module is the single implementation for metric/unit/period normalization and
fact validation so ``quant-kb-ingest`` (writer) and ``quant-api`` (reader /
diff) agree on every rule.
"""
from __future__ import annotations

import hashlib
import os
import re
import unicodedata
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

try:
    from importlib.resources import files as _ir_files  # Python 3.9+
except Exception:  # pragma: no cover
    _ir_files = None  # type: ignore

RESEARCH_FACTS_COLLECTION = "research_facts"
RESEARCH_FACTS_METRICS_ENV_VAR = "RESEARCH_FACT_METRICS_CATALOG"
RESEARCH_FACTS_DB_DEFAULT = "quant_data"

SOURCE_TYPES = frozenset(
    {
        "annual_report",
        "interim_report",
        "quarterly_report",
        "research",
        "announcement",
        "forecast",
        "preliminary",
        "tushare",
        "other",
    }
)

PERIOD_BASES = frozenset(
    {
        "actual",
        "preliminary",
        "forecast",
        "guidance",
        "restated",
        "unknown",
    }
)

REVIEW_STATUSES = frozenset({"auto", "needs_review", "approved", "rejected"})

UNIT_MULTIPLIERS: Dict[str, Decimal] = {
    "元": Decimal("1"),
    "千元": Decimal("1000"),
    "万元": Decimal("10000"),
    "十万元": Decimal("100000"),
    "百万元": Decimal("1000000"),
    "千万元": Decimal("10000000"),
    "亿元": Decimal("100000000"),
    "cny": Decimal("1"),
    "rmb": Decimal("1"),
    "yuan": Decimal("1"),
    "thousand": Decimal("1000"),
    "mn": Decimal("1000000"),
    "million": Decimal("1000000"),
    "bn": Decimal("1000000000"),
    "billion": Decimal("1000000000"),
}

# Unit strings normalized to the short Chinese forms used by tables/tushare.
_UNIT_ALIASES = {
    "人民币元": "元",
    "人民币万元": "万元",
    "人民币亿元": "亿元",
    "rmb": "元",
    "cny": "元",
    "%": "%",
    "％": "%",
    "percentage": "%",
    "元/股": "元/股",
    "cny/share": "元/股",
}

_PACKAGE_RESOURCE = ("stock_data_access.catalogs", "research_fact_metrics.yaml")
_REQUIRED_METRIC_KEYS = ("display_name", "unit", "value_type", "comparable", "aliases")
_NUMERIC_UNITS = {"CNY", "CNY_PER_SHARE", "PERCENT", "TIMES"}


class ResearchFactError(ValueError):
    """Raised when a fact or metric registry entry is invalid."""


def fact_metrics_path(override: Optional[str] = None) -> Path:
    if override:
        p = Path(override)
        if p.is_file():
            return p
        raise FileNotFoundError(f"research fact metrics override not found: {override}")
    env_path = os.getenv(RESEARCH_FACTS_METRICS_ENV_VAR, "").strip()
    if env_path:
        p = Path(env_path)
        if p.is_file():
            return p
    if _ir_files is not None:
        try:
            res = _ir_files(_PACKAGE_RESOURCE[0]).joinpath(_PACKAGE_RESOURCE[1])
            p = Path(str(res))
            if p.is_file():
                return p
        except Exception:
            pass
    local = Path(__file__).resolve().parent / "catalogs" / _PACKAGE_RESOURCE[1]
    if local.is_file():
        return local
    raise FileNotFoundError("research_fact_metrics.yaml not found")


def _normalize_lookup(text: str) -> str:
    text = unicodedata.normalize("NFKC", str(text or "")).strip().lower()
    text = re.sub(r"\s+", "", text)
    return text


def load_fact_metrics(override: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    import yaml

    with open(fact_metrics_path(override), "r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, Mapping):
        raise ResearchFactError("research_fact_metrics must be a mapping")
    raw = data.get("metrics")
    if not isinstance(raw, Mapping):
        raise ResearchFactError("research_fact_metrics.metrics must be a mapping")
    metrics: Dict[str, Dict[str, Any]] = {}
    seen_aliases: Dict[str, str] = {}
    for name, spec in raw.items():
        if not re.match(r"^[a-z][a-z0-9_]*$", str(name)):
            raise ResearchFactError(f"invalid metric name: {name}")
        if not isinstance(spec, Mapping):
            raise ResearchFactError(f"metric {name} must be a mapping")
        missing = [k for k in _REQUIRED_METRIC_KEYS if k not in spec]
        if missing:
            raise ResearchFactError(f"metric {name} missing keys: {missing}")
        unit = str(spec["unit"])
        if unit not in _NUMERIC_UNITS and unit != "TEXT":
            raise ResearchFactError(f"metric {name} has invalid unit {unit}")
        if unit == "TEXT" and str(spec["value_type"]) != "text":
            raise ResearchFactError(f"metric {name} TEXT unit requires value_type=text")
        if unit in _NUMERIC_UNITS and str(spec["value_type"]) != "numeric":
            raise ResearchFactError(f"metric {name} requires value_type=numeric")
        aliases = [str(a) for a in (spec.get("aliases") or [])]
        if not aliases:
            raise ResearchFactError(f"metric {name} has no aliases")
        for alias in [name] + aliases:
            key = _normalize_lookup(alias)
            if key in seen_aliases and seen_aliases[key] != name:
                raise ResearchFactError(
                    f"alias {alias!r} maps to both {seen_aliases[key]} and {name}"
                )
            seen_aliases[key] = name
        entry = dict(spec)
        entry["metric"] = name
        entry["aliases"] = aliases
        metrics[name] = entry
    return metrics


def metric_spec(metric: str, *, registry: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
    metrics = registry if registry is not None else load_fact_metrics()
    if metric not in metrics:
        raise ResearchFactError(f"unknown metric: {metric}")
    return dict(metrics[metric])


def metric_aliases(
    *, registry: Optional[Mapping[str, Any]] = None
) -> List[Tuple[str, str]]:
    """Return ``(alias, metric)`` pairs sorted longest-first for matching."""
    metrics = registry if registry is not None else load_fact_metrics()
    pairs: List[Tuple[str, str]] = []
    for name, spec in metrics.items():
        pairs.append((str(name), name))
        for alias in spec.get("aliases") or []:
            pairs.append((str(alias), name))
    # Longest first avoids matching 净利润 inside 归母净利润.
    pairs.sort(key=lambda p: (-len(p[0]), p[1]))
    return pairs


def normalize_metric(
    text: str, *, registry: Optional[Mapping[str, Any]] = None
) -> Optional[str]:
    metrics = registry if registry is not None else load_fact_metrics()
    key = _normalize_lookup(text)
    if not key:
        return None
    for name, spec in metrics.items():
        if key == _normalize_lookup(name):
            return name
        for alias in spec.get("aliases") or []:
            if key == _normalize_lookup(alias):
                return name
    return None


def normalize_ts_code(value: Any) -> str:
    """Canonical Tushare-style ts_code (e.g. ``600519.SH``)."""
    text = str(value or "").strip().upper()
    if not text:
        return ""
    text = text.replace(" ", "")
    if "." in text:
        code, suffix = text.split(".", 1)
        code = re.sub(r"^[A-Z]+", "", code)
        if suffix in ("SH", "SZ", "BJ", "HK") and code:
            return f"{code}.{suffix}"
        return f"{code}.{suffix}" if code else text
    prefixed = re.match(r"^(SH|SZ|BJ)(\d{6})$", text)
    if prefixed:
        return f"{prefixed.group(2)}.{prefixed.group(1)}"
    code = re.sub(r"^(SH|SZ|BJ)\.?", "", text)
    if re.match(r"^\d{6}$", code):
        if code.startswith(("6", "9")):
            return f"{code}.SH"
        if code.startswith(("0", "2", "3")):
            return f"{code}.SZ"
        if code.startswith(("4", "8")):
            return f"{code}.BJ"
        return f"{code}.SH"
    return text


def normalize_period(value: Any) -> str:
    """Canonical report period ``YYYYMMDD`` (empty when unparseable)."""
    if value is None:
        return ""
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%Y%m%d")
        except Exception:  # pragma: no cover
            pass
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return ""
    m = re.match(r"^((?:19|20)\d{2})[-/.年]?(\d{1,2})[-/.月]?(\d{1,2})日?$", text)
    if m:
        y, mo, d = (int(m.group(i)) for i in (1, 2, 3))
        if 1 <= mo <= 12 and 1 <= d <= 31:
            return f"{y:04d}{mo:02d}{d:02d}"
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) == 8:
        return digits
    if len(digits) == 6:
        # YYYYQn / YYYYMM (quarter or month end handled by caller rarely).
        return digits + "00"
    return ""


def normalize_unit(unit: Any) -> Optional[str]:
    if unit is None:
        return None
    text = unicodedata.normalize("NFKC", str(unit)).strip()
    if not text:
        return None
    low = text.lower()
    if low in _UNIT_ALIASES:
        return _UNIT_ALIASES[low]
    if text in _UNIT_ALIASES:
        return _UNIT_ALIASES[text]
    if text in ("元", "千元", "万元", "十万元", "百万元", "千万元", "亿元", "元/股", "%"):
        return text
    return text


def convert_amount_to_cny(value: Decimal, unit: Optional[str]) -> Decimal:
    """Convert an amount to yuan; unknown units raise."""
    if value is None:
        raise ResearchFactError("value is required")
    norm = normalize_unit(unit)
    if norm is None or norm == "元":
        return Decimal(value)
    if norm == "元/股":
        return Decimal(value)
    key = norm.lower() if norm.lower() in UNIT_MULTIPLIERS else norm
    if key not in UNIT_MULTIPLIERS:
        raise ResearchFactError(f"unsupported amount unit: {unit!r}")
    return Decimal(value) * UNIT_MULTIPLIERS[key]


def _to_decimal(value: Any, field: str) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    if isinstance(value, Decimal):
        out = value
    else:
        text = str(value).strip().replace(",", "")
        try:
            out = Decimal(text)
        except InvalidOperation as exc:
            raise ResearchFactError(f"{field} is not decimal: {value!r}") from exc
    if not out.is_finite():
        raise ResearchFactError(f"{field} must be finite")
    return out


def decimal_str(value: Optional[Decimal]) -> Optional[str]:
    """Canonical Decimal string stored in Mongo (avoids float drift)."""
    if value is None:
        return None
    out = value.normalize()
    if out == out.to_integral_value():
        return format(out.quantize(Decimal("1")), "f")
    return format(out, "f")


def build_fact_id(
    *,
    doc_id: str,
    ts_code: str,
    period: str,
    period_basis: str,
    metric: str,
    caliber: str = "reported",
    company: str = "",
    extra: str = "",
) -> str:
    payload = "|".join(
        [
            str(doc_id),
            normalize_ts_code(ts_code),
            normalize_period(period),
            str(period_basis),
            str(metric),
            str(caliber),
            str(company),
            str(extra),
        ]
    )
    return "fact_" + hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]


def validate_fact(
    fact: Mapping[str, Any],
    *,
    registry: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Validate and normalize a research fact into its canonical shape.

    Numeric values are stored as canonical decimal strings; ``value_cny`` is
    populated for CNY metrics and ``value_pct`` for PERCENT metrics.
    """
    metrics = registry if registry is not None else load_fact_metrics()
    row = dict(fact)
    metric = str(row.get("metric") or "")
    spec = metric_spec(metric, registry=metrics)
    source_type = str(row.get("source_type") or "other")
    if source_type not in SOURCE_TYPES:
        raise ResearchFactError(f"invalid source_type: {source_type}")
    period_basis = str(row.get("period_basis") or "actual")
    if period_basis not in PERIOD_BASES:
        raise ResearchFactError(f"invalid period_basis: {period_basis}")
    ts_code = normalize_ts_code(row.get("ts_code"))
    period = normalize_period(row.get("period"))
    if not ts_code:
        raise ResearchFactError("ts_code is required")
    if not period:
        raise ResearchFactError("period is required (YYYYMMDD)")
    page = row.get("page")
    if page is None or int(page) < 1:
        raise ResearchFactError("page is required and must be >= 1")
    quote = str(row.get("quote") or "").strip()
    if not quote:
        raise ResearchFactError("quote is required")
    confidence = row.get("confidence")
    if confidence is not None:
        confidence = float(confidence)
        if not (0.0 <= confidence <= 1.0):
            raise ResearchFactError("confidence must be within [0, 1]")
    review_status = str(row.get("review_status") or "auto")
    if review_status not in REVIEW_STATUSES:
        raise ResearchFactError(f"invalid review_status: {review_status}")
    caliber = str(row.get("caliber") or "reported")

    unit = spec["unit"]
    value_type = spec["value_type"]
    row["unit"] = unit
    row["currency"] = str(row.get("currency") or ("CNY" if unit in ("CNY", "CNY_PER_SHARE") else ""))
    row["ts_code"] = ts_code
    row["period"] = period
    row["period_basis"] = period_basis
    row["source_type"] = source_type
    row["caliber"] = caliber
    row["page"] = int(page)
    row["quote"] = quote
    row["confidence"] = confidence
    row["review_status"] = review_status
    if not row.get("fact_id"):
        row["fact_id"] = build_fact_id(
            doc_id=str(row.get("doc_id") or ""),
            ts_code=ts_code,
            period=period,
            period_basis=period_basis,
            metric=metric,
            caliber=caliber,
            company=str(row.get("company") or ""),
            extra=str(row.get("model") or ""),
        )

    if value_type == "text":
        text = str(row.get("value_text") or row.get("value_raw") or "").strip()
        if not text:
            raise ResearchFactError("value_text is required for text metrics")
        row["value_text"] = text
        row["value_raw"] = str(row.get("value_raw") or text)
        row["unit_raw"] = str(row.get("unit_raw") or "")
        row["value_num"] = None
        row["value_cny"] = None
        row["value_pct"] = None
        row["value_low"] = None
        row["value_high"] = None
        return row

    raw_unit = row.get("unit_raw") or row.get("unit") or _default_raw_unit(unit)
    row["unit_raw"] = str(raw_unit)
    low_raw = row.get("value_low")
    high_raw = row.get("value_high")
    if low_raw is not None or high_raw is not None:
        low = _to_decimal(low_raw, "value_low")
        high = _to_decimal(high_raw, "value_high")
        if low is None or high is None:
            raise ResearchFactError("range facts require both value_low and value_high")
        if low > high:
            raise ResearchFactError("value_low must be <= value_high")
        norm_low = _normalize_numeric(value=low, unit=unit, raw_unit=row.get("unit_raw"))
        norm_high = _normalize_numeric(value=high, unit=unit, raw_unit=row.get("unit_raw"))
        row["value_low"] = decimal_str(norm_low)
        row["value_high"] = decimal_str(norm_high)
        row["value_num"] = None
        row["value_cny"] = decimal_str(norm_low) if unit == "CNY" else None
        row["value_pct"] = decimal_str(norm_low) if unit == "PERCENT" else None
        row["value_raw"] = str(row.get("value_raw") or f"{low}~{high}")
        return row

    value = _to_decimal(row.get("value_raw") if row.get("value_raw") is not None else row.get("value_num"), "value")
    if value is None:
        raise ResearchFactError("numeric value is required")
    norm = _normalize_numeric(value=value, unit=unit, raw_unit=row.get("unit_raw"))
    row["value_num"] = decimal_str(norm)
    row["value_cny"] = decimal_str(norm) if unit == "CNY" else None
    row["value_pct"] = decimal_str(norm) if unit == "PERCENT" else None
    row["value_low"] = None
    row["value_high"] = None
    row["value_raw"] = str(row.get("value_raw") if row.get("value_raw") is not None else value)
    return row


def _default_raw_unit(unit: str) -> str:
    return {"CNY": "元", "CNY_PER_SHARE": "元/股", "PERCENT": "%", "TIMES": "倍"}.get(
        unit, ""
    )


def _normalize_numeric(*, value: Decimal, unit: str, raw_unit: Any) -> Decimal:
    norm_raw = normalize_unit(raw_unit)
    if unit == "CNY":
        if norm_raw in (None, "%", "元/股"):
            # Unit missing: assume source's canonical default (yuan).
            return Decimal(value)
        return convert_amount_to_cny(value, norm_raw)
    if unit == "PERCENT":
        return Decimal(value)
    if unit == "CNY_PER_SHARE":
        return Decimal(value)
    if unit == "TIMES":
        return Decimal(value)
    return Decimal(value)


def fact_effective_decimal(fact: Mapping[str, Any]) -> Optional[Decimal]:
    """Return the single comparable numeric value (range facts return None)."""
    if fact.get("value_low") is not None or fact.get("value_high") is not None:
        return None
    if fact.get("value_num") is not None:
        return Decimal(str(fact["value_num"]))
    return None


def fact_alignment_key(fact: Mapping[str, Any]) -> Tuple[str, ...]:
    return (
        str(fact.get("ts_code") or ""),
        str(fact.get("period") or ""),
        str(fact.get("period_basis") or ""),
        str(fact.get("metric") or ""),
        str(fact.get("caliber") or ""),
        str(fact.get("currency") or ""),
    )


def ensure_research_fact_indexes(collection) -> None:
    from pymongo import ASCENDING

    collection.create_index([("fact_id", ASCENDING)], unique=True)
    collection.create_index(
        [
            ("ts_code", ASCENDING),
            ("period", ASCENDING),
            ("metric", ASCENDING),
        ]
    )
    collection.create_index([("doc_id", ASCENDING), ("page", ASCENDING)])
    collection.create_index([("review_status", ASCENDING)])
