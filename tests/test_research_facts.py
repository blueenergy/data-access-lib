"""Tests for the shared research fact registry and validation helpers."""

from decimal import Decimal

import pytest

from stock_data_access.research_facts import (
    ResearchFactError,
    build_fact_id,
    convert_amount_to_cny,
    decimal_str,
    fact_effective_decimal,
    load_fact_metrics,
    metric_aliases,
    normalize_metric,
    normalize_period,
    normalize_ts_code,
    normalize_unit,
    validate_fact,
)


def _fact(**overrides):
    base = {
        "doc_id": "A02",
        "knowledge_id": "k-a02",
        "chunk_id": "c1",
        "page": 6,
        "source_type": "annual_report",
        "ts_code": "600519.SH",
        "company": "贵州茅台",
        "period": "2025-12-31",
        "period_basis": "actual",
        "metric": "revenue",
        "caliber": "reported",
        "value_raw": "168,838,102,514.79",
        "unit_raw": "元",
        "quote": "营业收入 168,838,102,514.79 元",
        "confidence": 0.99,
        "extractor_version": "p1.0.0",
    }
    base.update(overrides)
    return base


def test_registry_loads_and_aliases_are_unique():
    metrics = load_fact_metrics()
    assert "revenue" in metrics
    assert metrics["revenue"]["tushare_field"] == "revenue"
    assert metrics["net_profit_attr_p"]["tushare_field"] == "n_income_attr_p"
    pairs = metric_aliases()
    assert pairs, "aliases expected"
    # Longest first so 归母净利润 beats 净利润.
    assert pairs[0][0].__len__() >= pairs[-1][0].__len__()


def test_normalize_metric_aliases_and_punctuation():
    assert normalize_metric("营业收入") == "revenue"
    assert normalize_metric(" 归母净利润 ") == "net_profit_attr_p"
    assert normalize_metric("归属于上市公司股东的净利润") == "net_profit_attr_p"
    assert normalize_metric("归属母公司净利润") == "net_profit_attr_p"
    assert normalize_metric("归属于母公司净利润") == "net_profit_attr_p"
    assert normalize_metric("EPS") == "basic_eps"
    assert normalize_metric("净利息收益率") == "net_interest_margin"
    assert normalize_metric("unknown_metric") is None


def test_normalize_ts_code_and_period():
    assert normalize_ts_code("600519") == "600519.SH"
    assert normalize_ts_code("300750") == "300750.SZ"
    assert normalize_ts_code("sz000001") == "000001.SZ"
    assert normalize_ts_code("600519.SH") == "600519.SH"
    assert normalize_period("20251231") == "20251231"
    assert normalize_period("2025-12-31") == "20251231"
    assert normalize_period("2025年12月31日") == "20251231"
    assert normalize_period("") == ""


def test_unit_conversion():
    assert convert_amount_to_cny(Decimal("1234.5"), "万元") == Decimal("12345000.0")
    assert convert_amount_to_cny(Decimal("12.3"), "亿元") == Decimal("1230000000.0")
    assert normalize_unit("人民币万元") == "万元"


def test_validate_fact_normalizes_amount_to_cny():
    row = validate_fact(_fact(value_raw="1,234.56", unit_raw="万元"))
    assert row["value_num"] == "12345600"
    assert row["value_cny"] == "12345600"
    assert row["period"] == "20251231"
    assert row["fact_id"].startswith("fact_")
    assert row["review_status"] == "auto"


def test_validate_percent_and_eps_and_text():
    pct = validate_fact(
        _fact(metric="net_interest_margin", value_raw="1.87", unit_raw="%", quote="净息差1.87%")
    )
    assert pct["value_pct"] == "1.87"
    assert pct["value_cny"] is None
    eps = validate_fact(_fact(metric="basic_eps", value_raw="65.66", unit_raw="元/股"))
    assert eps["value_num"] == "65.66"
    assert eps["value_cny"] is None
    rating = validate_fact(
        _fact(metric="rating", value_text="增持", value_raw="", quote="评级：增持")
    )
    assert rating["value_text"] == "增持"
    assert rating["value_num"] is None


def test_validate_range_fact():
    row = validate_fact(
        _fact(
            metric="revenue",
            period_basis="guidance",
            source_type="forecast",
            value_raw="3560~3660亿元",
            value_low="35600000",
            value_high="36600000",
            unit_raw="万元",
            quote="预计营业收入3560.00–3660.00万元",
        )
    )
    assert row["value_low"] == "356000000000"
    assert row["value_high"] == "366000000000"
    assert row["value_num"] is None
    assert fact_effective_decimal(row) is None


def test_validate_fact_rejects_missing_evidence_and_unknown_metric():
    with pytest.raises(ResearchFactError, match="quote"):
        validate_fact(_fact(quote=""))
    with pytest.raises(ResearchFactError, match="page"):
        validate_fact(_fact(page=0))
    with pytest.raises(ResearchFactError, match="unknown metric"):
        validate_fact(_fact(metric="not_a_metric"))
    with pytest.raises(ResearchFactError, match="unit"):
        validate_fact(_fact(unit_raw="比特币"))


def test_fact_id_is_deterministic_and_decimal_str_canonical():
    a = build_fact_id(
        doc_id="A02", ts_code="600519", period="20251231",
        period_basis="actual", metric="revenue", caliber="reported",
    )
    b = build_fact_id(
        doc_id="A02", ts_code="600519.SH", period="2025-12-31",
        period_basis="actual", metric="revenue", caliber="reported",
    )
    assert a == b
    assert decimal_str(Decimal("12345600.00")) == "12345600"
    assert decimal_str(Decimal("12.50")) == "12.5"
