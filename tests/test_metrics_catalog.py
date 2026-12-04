"""Tests for the shared trading-metric caliber registry."""

import pytest

from stock_data_access.metrics_catalog import (
    find_metric,
    load_metrics_catalog,
    load_metrics_registry,
    metric_index,
    resolve_metric,
    validate_metrics_registry,
)


def test_registry_is_valid():
    registry = load_metrics_registry()
    assert validate_metrics_registry(registry) == []
    assert registry["schema_version"] == 1


def test_expected_coverage():
    metrics = load_metrics_catalog()
    assert 10 <= len(metrics) <= 20
    categories = {metric["category"] for metric in metrics}
    assert {
        "index",
        "breadth",
        "turnover",
        "northbound",
        "margin",
        "valuation",
        "scoring",
        "research",
        "portfolio",
    } <= categories


def test_names_and_aliases_are_unique():
    metrics = load_metrics_catalog()
    names = [metric["name"] for metric in metrics]
    assert len(names) == len(set(names))

    aliases = [
        alias
        for metric in metrics
        for alias in (metric.get("aliases") or [])
    ]
    assert len(aliases) == len(set(aliases))
    assert not set(aliases) & set(names)


def test_northbound_turnover_is_not_net_flow():
    metric = find_metric("northbound_turnover")
    assert metric is not None
    assert "成交额" in metric["definition"]
    assert "2024-08-19" in metric["definition"]
    assert "北向净流入" in metric["deprecated_aliases"]

    # 关键防污染断言：deprecated alias 不得静默解析为成交额。
    assert find_metric("北向净流入") is None
    with pytest.raises(KeyError, match="deprecated alias"):
        resolve_metric("北向净流入")
    with pytest.raises(KeyError, match="deprecated alias"):
        resolve_metric("north_money")

    # 但显式要求时可以拿到，用于告警/迁移。
    assert find_metric("北向净流入", allow_deprecated_alias=True)["name"] == "northbound_turnover"


def test_northbound_net_flow_is_unavailable():
    metric = find_metric("northbound_net_flow")
    assert metric is not None
    assert metric["status"] == "unavailable"
    assert metric["facts"] == []
    assert "2024-08-19" in metric["definition"]


def test_margin_scope_includes_bse():
    metric = find_metric("margin_balance")
    assert metric is not None
    assert "北交所" in metric["definition"]
    assert "BSE" in metric["definition"]
    assert metric["constraints"]["additive"] is True


def test_market_pe_excludes_bse():
    metric = find_metric("market_pe_all_a")
    assert metric is not None
    assert "不含北交所" in metric["definition"]
    assert metric["constraints"]["positive_only"] is True
    assert any(item["name"] == "min_coverage" for item in metric["standards"])


def test_breadth_denominator_is_documented():
    metric = find_metric("market_advance_decline")
    assert metric is not None
    assert "250" in metric["definition"]
    assert metric["constraints"]["denominator"] == "total_normal"


def test_score_scope_is_csi1000():
    metric = find_metric("stock_composite_score")
    assert metric is not None
    assert "csi1000" in metric["definition"]
    assert "2026-11-23" in metric["definition"]
    assert "index_code" in [item["name"] for item in metric["dimensions"]]


def test_portfolio_weight_has_two_denominators():
    metric = find_metric("portfolio_position_weight")
    assert metric is not None
    assert "两个分母" in metric["definition"]
    assert "weight_of_total_asset" in metric["definition"]
    assert "Σ mv_j" in metric["formula"] or "Σ mv_j" in metric["definition"]


def test_rank_ic_requires_explicit_horizon():
    metric = find_metric("rank_ic")
    assert metric is not None
    assert metric["constraints"]["requires_horizon"] is True
    assert metric["constraints"]["min_sample"] == 30
    assert "horizon" in metric["definition"].lower()


def test_metric_index_and_resolve():
    index = metric_index()
    assert "index_close" in index
    assert resolve_metric("指数收盘")["name"] == "index_close"
    assert resolve_metric("综合评分")["name"] == "stock_composite_score"
