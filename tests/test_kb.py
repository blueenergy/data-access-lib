"""Tests for KB metadata filter helpers."""

import pytest

from stock_data_access.kb import (
    InvalidFilterError,
    build_knowledge_id_lookup,
    filter_documents,
    get_document_knowledge_ids,
    knowledge_id_batches,
    match_document_metadata,
    normalize_code,
    normalize_date_key,
    public_document,
    validate_filters,
)

DOC_A = {
    "doc_id": "A01",
    "doc_type": "annual_report",
    "ticker": "600519",
    "ts_code": "600519.SH",
    "company": "贵州茅台",
    "industry": "食品饮料",
    "report_period": "2024-12-31",
    "published_at": "2025-04-03",
    "source": "cninfo",
    "knowledge_ids": ["k-a01"],
}

DOC_A2 = {
    "doc_id": "A02",
    "doc_type": "annual_report",
    "ticker": "600519",
    "report_period": "2025-12-31",
    "published_at": "2026-04-17",
    "knowledge_ids": ["k-a02-body", "k-a02-table"],
}

DOC_B = {
    "doc_id": "B12",
    "doc_type": "industry_research_report",
    "ticker": "",
    "title": "银行业行业研究周报",
    "industry_name": "银行",
    "published_at": "2026-07-01",
    "knowledge_id": "k-b12",
}

DOCS = [DOC_A, DOC_A2, DOC_B]


def test_normalize_helpers():
    assert normalize_code("600519.SH") == "600519"
    assert normalize_code(" 300750.sz ") == "300750"
    assert normalize_date_key("2024-12-31") == "2024-12-31"
    assert normalize_date_key("20241231") == "2024-12-31"
    assert normalize_date_key("") == ""


def test_reject_unknown_filter_field():
    with pytest.raises(InvalidFilterError):
        validate_filters({"knowledge_ids": ["k-1"]})
    with pytest.raises(InvalidFilterError):
        match_document_metadata(DOC_A, {"ticker": "600519", "foo": "bar"})


def test_filter_ticker_doc_type_period():
    rows = filter_documents(DOCS, {"ticker": "600519.SH", "doc_type": "annual_report"})
    assert [d["doc_id"] for d in rows] == ["A01", "A02"]

    rows = filter_documents(DOCS, {"ticker": "600519", "report_period": "20251231"})
    assert [d["doc_id"] for d in rows] == ["A02"]

    rows = filter_documents(DOCS, {"doc_id": ["A01", "B12"]})
    assert [d["doc_id"] for d in rows] == ["A01", "B12"]


def test_asof_published_at_lte_boundary():
    # inclusive boundary
    rows = filter_documents(DOCS, {"ticker": "600519", "published_at_lte": "2025-04-03"})
    assert [d["doc_id"] for d in rows] == ["A01"]
    # one day before excludes A01
    assert filter_documents(DOCS, {"ticker": "600519", "published_at_lte": "2025-04-02"}) == []
    # missing published_at never satisfies as-of filter
    assert not match_document_metadata(
        {"doc_id": "X", "ticker": "600519"}, {"published_at_lte": "2030-01-01"}
    )


def test_industry_alias_and_partial():
    assert match_document_metadata(DOC_B, {"industry_name": "银行"})
    assert match_document_metadata(
        {"doc_id": "B13", "industry_name": "银行Ⅱ"}, {"industry_name": "银行"}
    )
    assert not match_document_metadata(DOC_B, {"industry_name": "非银金融"})


def test_knowledge_ids_legacy_and_batches():
    assert get_document_knowledge_ids(DOC_B) == ["k-b12"]
    assert get_document_knowledge_ids(DOC_A2) == ["k-a02-body", "k-a02-table"]

    ids = [f"k{i}" for i in range(45)]
    batches = knowledge_id_batches(ids, batch_size=20)
    assert [len(b) for b in batches] == [20, 20, 5]
    assert batches[0][0] == "k0"
    assert len(knowledge_id_batches(["a", "a", "b"], batch_size=1)) == 2


def test_knowledge_id_lookup_handles_multiple_ids_per_doc():
    lookup = build_knowledge_id_lookup(DOCS)
    assert lookup["k-a02-table"]["doc_id"] == "A02"
    assert lookup["k-b12"]["doc_id"] == "B12"


def test_public_document_exposes_status_without_internal_fields():
    doc = dict(DOC_A, status="active", kb_id="internal-kb", acl="public")
    out = public_document(doc)
    assert out["status"] == "active"
    assert out["doc_id"] == "A01"
    assert "kb_id" not in out
    assert "acl" not in out
