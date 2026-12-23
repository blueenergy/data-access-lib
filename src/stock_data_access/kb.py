"""Knowledge-base metadata helpers shared by the KB adapter and ingest worker.

Source of truth for document metadata is the ``kb_documents`` collection
(default database: ``finance``).  The adapter must never trust caller-supplied
``knowledge_ids``: callers pass *metadata filters*, and this module resolves
them deterministically to an allow-list of documents / WeKnora knowledge ids.
"""
from __future__ import annotations

import os
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from .mongo_context import get_db

KB_DATABASE_ENV_VAR = "KB_DB_NAME"
DEFAULT_KB_DATABASE = "finance"

KB_DOCUMENTS_COLLECTION = "kb_documents"
KB_INGEST_JOBS_COLLECTION = "kb_ingest_jobs"
KB_AUDIT_COLLECTION = "kb_audit"
KB_TABLES_COLLECTION = "kb_tables"
KB_COMPARE_REPORTS_COLLECTION = "kb_compare_reports"

# WeKnora SearchParams.knowledge_ids is capped at 20 by the API contract.
MAX_KNOWLEDGE_IDS_PER_SEARCH = 20

ALLOWED_FILTER_FIELDS = frozenset(
    {
        "ticker",
        "doc_type",
        "report_period",
        "published_at_lte",
        "industry_name",
        "source",
        "doc_id",
    }
)


class InvalidFilterError(ValueError):
    """Raised when a caller passes a filter field outside the allow-list."""


def get_kb_db(db_name: Optional[str] = None):
    """Return the KB application database handle (default: ``finance``)."""
    name = (db_name or os.getenv(KB_DATABASE_ENV_VAR) or DEFAULT_KB_DATABASE).strip()
    return get_db(db_name=name)


def get_kb_documents_collection(db_name: Optional[str] = None):
    return get_kb_db(db_name)[KB_DOCUMENTS_COLLECTION]


def get_kb_ingest_jobs_collection(db_name: Optional[str] = None):
    return get_kb_db(db_name)[KB_INGEST_JOBS_COLLECTION]


def get_kb_audit_collection(db_name: Optional[str] = None):
    return get_kb_db(db_name)[KB_AUDIT_COLLECTION]


def get_kb_tables_collection(db_name: Optional[str] = None):
    return get_kb_db(db_name)[KB_TABLES_COLLECTION]


def get_kb_compare_reports_collection(db_name: Optional[str] = None):
    return get_kb_db(db_name)[KB_COMPARE_REPORTS_COLLECTION]


def normalize_code(value: Any) -> str:
    """Normalize a ticker / ts_code for comparison (strip exchange suffix)."""
    text = str(value or "").strip().upper()
    if "." in text:
        text = text.split(".", 1)[0]
    return text


def normalize_date_key(value: Any) -> str:
    """Canonical ``YYYY-MM-DD`` for date strings/dates; empty when unparseable."""
    if value is None:
        return ""
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%Y-%m-%d")
        except Exception:  # pragma: no cover - defensive
            pass
    text = str(value).strip()
    if not text:
        return ""
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return text


def validate_filters(filters: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """Validate filter keys and drop empty values."""
    raw = dict(filters or {})
    unknown = sorted(set(raw) - ALLOWED_FILTER_FIELDS)
    if unknown:
        raise InvalidFilterError(f"unsupported filters: {', '.join(unknown)}")
    cleaned: Dict[str, Any] = {}
    for key, value in raw.items():
        if value is None:
            continue
        if isinstance(value, str):
            value = value.strip()
            if not value:
                continue
        elif isinstance(value, (list, tuple, set)):
            items = [str(v).strip() for v in value if str(v).strip()]
            if not items:
                continue
            value = items
        cleaned[key] = value
    return cleaned


def _doc_tickers(doc: Mapping[str, Any]) -> set:
    tickers = set()
    for key in ("ticker", "ts_code", "symbol"):
        value = doc.get(key)
        if value:
            tickers.add(normalize_code(value))
    for key in ("tickers",):
        values = doc.get(key) or []
        if isinstance(values, str):
            values = [values]
        for value in values:
            if value:
                tickers.add(normalize_code(value))
    return tickers


def _industry_haystack(doc: Mapping[str, Any]) -> str:
    return " ".join(
        str(doc.get(key) or "")
        for key in ("industry_name", "industry", "title", "company")
    )


def match_document_metadata(doc: Mapping[str, Any], filters: Optional[Mapping[str, Any]]) -> bool:
    """Return True when a document metadata row satisfies every filter."""
    cleaned = validate_filters(filters)
    if not cleaned:
        return True
    for key, expected in cleaned.items():
        if key == "ticker":
            wanted = normalize_code(expected)
            if wanted not in _doc_tickers(doc):
                return False
        elif key == "doc_type":
            if str(doc.get("doc_type") or "").strip() != str(expected).strip():
                return False
        elif key == "report_period":
            got = normalize_date_key(doc.get("report_period"))
            if not got or got != normalize_date_key(expected):
                return False
        elif key == "published_at_lte":
            cutoff = normalize_date_key(expected)
            published = normalize_date_key(doc.get("published_at"))
            if not published or not cutoff or published > cutoff:
                return False
        elif key == "industry_name":
            needle = str(expected).strip()
            trimmed = needle.rstrip("ⅡⅢ").strip()
            hay = _industry_haystack(doc)
            if needle not in hay and (not trimmed or trimmed not in hay):
                return False
        elif key == "source":
            if str(doc.get("source") or "").strip() != str(expected).strip():
                return False
        elif key == "doc_id":
            wanted_ids = expected if isinstance(expected, list) else [expected]
            if str(doc.get("doc_id") or "") not in {str(x) for x in wanted_ids}:
                return False
    return True


def filter_documents(
    docs: Iterable[Mapping[str, Any]],
    filters: Optional[Mapping[str, Any]],
) -> List[Mapping[str, Any]]:
    cleaned = validate_filters(filters)
    return [doc for doc in docs if match_document_metadata(doc, cleaned)]


def get_document_knowledge_ids(doc: Mapping[str, Any]) -> List[str]:
    """All WeKnora knowledge ids attached to a document (body + table companions)."""
    out: List[str] = []
    seen = set()
    raw_list = doc.get("knowledge_ids")
    if isinstance(raw_list, str):
        raw_list = [raw_list]
    for value in raw_list or []:
        text = str(value or "").strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    legacy = str(doc.get("knowledge_id") or "").strip()
    if legacy and legacy not in seen:
        out.append(legacy)
    return out


def knowledge_id_batches(
    knowledge_ids: Iterable[str],
    batch_size: int = MAX_KNOWLEDGE_IDS_PER_SEARCH,
) -> List[List[str]]:
    """Split knowledge ids into batches accepted by WeKnora hybrid-search."""
    size = max(1, int(batch_size))
    ids: List[str] = []
    seen = set()
    for value in knowledge_ids:
        text = str(value or "").strip()
        if text and text not in seen:
            seen.add(text)
            ids.append(text)
    return [ids[i : i + size] for i in range(0, len(ids), size)]


def build_knowledge_id_lookup(docs: Iterable[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Map every knowledge id to its owning document metadata row."""
    lookup: Dict[str, Dict[str, Any]] = {}
    for doc in docs:
        for kid in get_document_knowledge_ids(doc):
            lookup[kid] = dict(doc)
    return lookup


def public_document(doc: Mapping[str, Any]) -> Dict[str, Any]:
    """Strip internal fields for API/MCP responses."""
    fields = (
        "doc_id",
        "title",
        "filename",
        "ticker",
        "ts_code",
        "company",
        "doc_type",
        "report_period",
        "published_at",
        "industry_name",
        "industry",
        "source",
        "source_url",
        "license",
        "page_count",
        "is_scanned",
        "status",
        "parse_status",
        "summary_status",
        "preprocessing",
        "chunk_kind_counts",
        "created_at",
        "updated_at",
    )
    out = {key: doc.get(key) for key in fields if doc.get(key) is not None}
    out["knowledge_id_count"] = len(get_document_knowledge_ids(doc))
    return out


def ensure_kb_document_indexes(collection) -> None:
    """Create indexes used by the KB adapter (idempotent)."""
    try:
        collection.create_index("doc_id", unique=True)
        collection.create_index([("ticker", 1), ("doc_type", 1), ("report_period", 1)])
        collection.create_index([("published_at", 1)])
        collection.create_index([("status", 1), ("kb_id", 1)])
        collection.create_index([("knowledge_ids", 1)])
    except Exception:  # pragma: no cover - best effort during bootstrap
        pass
