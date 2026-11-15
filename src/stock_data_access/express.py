"""Map earnings express (业绩快报) rows into financial-record component stubs.

Tushare ``yoy_net_profit`` on express is last year's net profit (absolute), not a YoY %.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Set

SOURCE_EXPRESS = "express"
SOURCE_REPORT = "report"
EXPRESS_GROWTH_WEIGHT = 0.9


def normalize_yyyymmdd(value: Any) -> Optional[str]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if value != value:  # NaN
            return None
        text = str(int(value))
    else:
        text = str(value).replace("-", "").replace("/", "")
    text = text[:8]
    return text if len(text) == 8 and text.isdigit() else None


def compute_netprofit_yoy(n_income: Any, yoy_net_profit: Any) -> Optional[float]:
    """Compute net profit YoY % from current income and last year's absolute profit."""
    try:
        current = float(n_income)
        base = float(yoy_net_profit)
    except (TypeError, ValueError):
        return None
    if base <= 0:
        return None
    return (current - base) / abs(base) * 100.0


def map_express_to_component_docs(express: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Map one express document into inc/bs/cf/indicator stubs for build_financial_record."""
    revenue = express.get("revenue")
    n_income = express.get("n_income")
    netprofit_yoy = compute_netprofit_yoy(n_income, express.get("yoy_net_profit"))

    inc: Dict[str, Any] = {}
    if revenue is not None:
        inc["total_revenue"] = revenue
        inc["revenue"] = revenue
    if n_income is not None:
        inc["n_income"] = n_income
        inc["n_income_attr_p"] = n_income

    bs: Dict[str, Any] = {}
    if express.get("total_assets") is not None:
        bs["total_assets"] = express.get("total_assets")
    if express.get("total_hldr_eqy_exc_min_int") is not None:
        bs["total_hldr_eqy_exc_min_int"] = express.get("total_hldr_eqy_exc_min_int")

    indicator: Dict[str, Any] = {}
    if express.get("diluted_roe") is not None:
        indicator["roe"] = express.get("diluted_roe")
    if express.get("yoy_sales") is not None:
        indicator["tr_yoy"] = express.get("yoy_sales")
    if netprofit_yoy is not None:
        indicator["netprofit_yoy"] = netprofit_yoy
    if express.get("ann_date") is not None:
        indicator["ann_date"] = express.get("ann_date")
    if express.get("end_date") is not None:
        indicator["end_date"] = express.get("end_date")

    return {"inc": inc, "bs": bs, "cf": {}, "indicator": indicator}


def filter_express_disclosed(express_docs: List[Dict[str, Any]], as_of: str) -> List[Dict[str, Any]]:
    """Keep express rows whose ann_date is on or before as_of."""
    as_of_norm = normalize_yyyymmdd(as_of)
    if not as_of_norm:
        return list(express_docs or [])
    kept: List[Dict[str, Any]] = []
    for doc in express_docs or []:
        ann = normalize_yyyymmdd(doc.get("ann_date"))
        if ann and ann <= as_of_norm:
            kept.append(doc)
    return kept


def select_express_by_period(express_docs: List[Dict[str, Any]], as_of: str) -> Dict[str, Dict[str, Any]]:
    """Dedupe express by end_date, keeping the row with the latest ann_date <= as_of."""
    selected: Dict[str, Dict[str, Any]] = {}
    for doc in filter_express_disclosed(express_docs, as_of):
        end = normalize_yyyymmdd(doc.get("end_date"))
        ann = normalize_yyyymmdd(doc.get("ann_date"))
        if not end or not ann:
            continue
        prev = selected.get(end)
        if prev is None or ann > normalize_yyyymmdd(prev.get("ann_date")):
            selected[end] = doc
    return selected


def formal_income_end_dates(income_docs: List[Dict[str, Any]]) -> Set[str]:
    """Report periods already covered by formal income disclosures."""
    dates: Set[str] = set()
    for doc in income_docs or []:
        end = normalize_yyyymmdd(doc.get("end_date"))
        if end:
            dates.add(end)
    return dates


def express_docs_for_fallback(
    express_docs: List[Dict[str, Any]],
    income_docs: List[Dict[str, Any]],
    as_of: str,
) -> List[Dict[str, Any]]:
    """Express rows to use when formal income is missing for the same end_date."""
    formal_dates = formal_income_end_dates(income_docs)
    selected = select_express_by_period(express_docs, as_of)
    return [doc for end, doc in sorted(selected.items()) if end not in formal_dates]
