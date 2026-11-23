from __future__ import annotations
import logging
import numbers
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from .express import (
    SOURCE_EXPRESS,
    SOURCE_REPORT,
    express_docs_for_fallback,
    map_express_to_component_docs,
)

ANNUAL_FALLBACK_PERIODS = 6

log = logging.getLogger(__name__)


def to_ts_code(symbol: Any) -> str:
    """Tushare ts_code from a bare or suffixed symbol (stock-scoring convention)."""
    text = str(symbol or "").strip()
    if not text:
        return ""
    if "." in text:
        return text
    if text.startswith(("60", "68", "51")):
        return f"{text}.SH"
    if text.startswith(("00", "30")):
        return f"{text}.SZ"
    if text.startswith(("8", "4")):
        return f"{text}.BJ"
    return f"{text}.SZ"


def _coalesce_report_end_date(inc, bs, cf, indicator):
    """合并单期时取报告期；四张表任一有 end_date 即可。"""
    for doc in (inc or {}), (bs or {}), (cf or {}), (indicator or {}):
        value = doc.get("end_date")
        if value is None or value == "":
            continue
        if isinstance(value, float) and value != value:
            continue
        try:
            if pd.isna(value):
                continue
        except (TypeError, ValueError, ImportError):
            pass
        return value
    return None


class FinancialDataAccess:
    def __init__(self, db):
        self.db = db
        self.batch_quiet = False
        self.cash_flow = db["financial_cashflow"]
        self.income = db["financial_income"]
        self.balancesheet = db["financial_balance"]
        self.fina_indicator = db["financial_indicator"]
        self.daily_basic = db["financial_daily_basic"]
        self.index_constituents = db["index_constituents"]
        self.earnings_express = db["earnings_express"]

    def fetch_docs(self, coll, query: dict, periods: Optional[int], sort_field: str = "end_date") -> List[dict]:
        try:
            raw = coll.find(query)
            try:
                if hasattr(raw, "sort") and hasattr(raw, "limit") and periods is not None:
                    raw = raw.sort(sort_field, -1).limit(int(periods))
                    docs = list(raw)
                else:
                    docs = list(raw)
            except Exception:
                docs = list(raw)
        except Exception:
            return []
        try:
            docs = sorted(docs, key=lambda d: d.get(sort_field) or "", reverse=True)
        except Exception:
            pass
        return docs[: int(periods)] if periods else docs

    def _default_financial_record(self, symbol):
        # 统一默认值结构
        return {
            "symbol": symbol,
            "report_date": None,
            "roe": None,
            "roe_dt": None,
            "q_dtprofit": None,
            "q_profit_dt_hybrid": None,
            "roa": None,
            "gross_margin": None,
            "net_margin": None,
            "debt_to_asset": None,
            "current_ratio": None,
            "quick_ratio": None,
            "ebitda": None,
            "ebit": None,
            "rd_exp": None,
            "fcff": None,
            "fcfe": None,
            "netprofit_yoy": None,
            "tr_yoy": None,
            "grossprofit_yoy": None,
            "q_sales_yoy": None,
            "q_sales_qoq": None,
            "q_netprofit_yoy": None,
            "q_netprofit_qoq": None,
            "total_revenue": None,
            "net_profit": None,
            "operating_cash_flow": None,
            "capex": None,
            # ...其他字段...
        }

    def _calc_ttm(self, data_list):
        """
        计算 TTM 指标(经营现金流、CapEx、自由现金流)用于财务数据列表。
        仅取前4期,遇到缺失自动跳过。
        """
        import numbers

        latest_block = data_list[:4]
        ocf_vals = [d.get("operating_cash_flow") for d in latest_block if isinstance(d.get("operating_cash_flow"), numbers.Number)]
        capex_vals = [d.get("capex") for d in latest_block if isinstance(d.get("capex"), numbers.Number)]
        ocf_ttm = sum(ocf_vals) if ocf_vals else None
        capex_ttm = sum(capex_vals) if capex_vals else None
        fcf_ttm = (ocf_ttm - capex_ttm) if (ocf_ttm is not None and capex_ttm is not None) else None
        return ocf_ttm, capex_ttm, fcf_ttm

    def _fill_valuation(self, data, ts_symbol, latest_basic):
        """
        填充估值相关字段到财务数据(API/DB均可用)
        """
        try:
            data.update(
                {
                    "pe_ratio": latest_basic["pe"],
                    "pe_ttm": latest_basic["pe_ttm"],
                    "pb_ratio": latest_basic["pb"],
                    "ps_ratio": latest_basic["ps"],
                    "ps_ttm": latest_basic["ps_ttm"],
                    "total_mv": latest_basic["total_mv"] * 10000 if pd.notna(latest_basic["total_mv"]) else None,
                    "circ_mv": latest_basic["circ_mv"] * 10000 if pd.notna(latest_basic["circ_mv"]) else None,
                    "turnover_rate": latest_basic["turnover_rate"] / 100 if pd.notna(latest_basic["turnover_rate"]) else None,
                }
            )
        except Exception as e:
            log.warning(f"⚠️ 获取估值数据失败: {e}", exc_info=True)

    @staticmethod
    def _index_docs_by_end_date(docs):
        """end_date -> doc。输入按 end_date 倒序，同期重复时保留最新的一条。"""
        indexed = {}
        for doc in docs or []:
            key = str((doc or {}).get("end_date") or "")
            if key and key not in indexed:
                indexed[key] = doc
        return indexed

    def _build_financial_record_db(self, symbol, ts_symbol, anchor_doc, income_idx, bs_idx, cf_idx, indicator_idx):
        """构造单期财务数据(DB模式)，用于 get_financial_data_db 简化主流程。

        四张表按 end_date 对齐。income / cash_flow 只取 report_type=2，
        balancesheet / fina_indicator 不过滤，行数天然不齐；按下标拼会把相邻
        报告期错位塞进同一条记录。
        """
        end_date = str((anchor_doc or {}).get("end_date") or "")
        return self.build_financial_record(
            symbol,
            ts_symbol,
            income_idx.get(end_date) or {},
            bs_idx.get(end_date) or {},
            cf_idx.get(end_date) or {},
            indicator_idx.get(end_date) or {},
        )

    def _fetch_express_docs(
        self,
        ts_symbol: str,
        start_date: str,
        end_date: str,
        express_docs: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        if express_docs is not None:
            return express_docs
        query = {
            "ts_code": ts_symbol,
            "end_date": {"$gte": start_date, "$lte": end_date},
        }
        try:
            return list(self.earnings_express.find(query, {"_id": 0}))
        except Exception as exc:
            if not self.batch_quiet:
                log.warning(f"⚠️ 读取 earnings_express 失败 {ts_symbol}: {exc}", exc_info=True)
            return []

    def _build_express_financial_records(
        self,
        symbol: str,
        ts_symbol: str,
        income_docs: List[Dict[str, Any]],
        start_date: str,
        end_date: str,
        express_docs: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        express_docs = self._fetch_express_docs(ts_symbol, start_date, end_date, express_docs)
        fallback_docs = express_docs_for_fallback(express_docs, income_docs, end_date)
        records: List[Dict[str, Any]] = []
        for express in fallback_docs:
            components = map_express_to_component_docs(express)
            rec = self.build_financial_record(
                symbol,
                ts_symbol,
                components["inc"],
                components["bs"],
                components["cf"],
                components["indicator"],
            )
            rec["source"] = SOURCE_EXPRESS
            ann = express.get("ann_date")
            if ann is not None:
                rec["ann_date"] = ann
            records.append(rec)
        return records

    @staticmethod
    def _sort_financial_records_desc(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        def sort_key(row: Dict[str, Any]) -> str:
            end = row.get("end_date") or row.get("report_date") or ""
            return str(end)

        return sorted(records, key=sort_key, reverse=True)

    def _merge_express_financial_records(
        self,
        symbol: str,
        ts_symbol: str,
        financial_data: List[Dict[str, Any]],
        income_docs: List[Dict[str, Any]],
        start_date: str,
        end_date: str,
        express_docs: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        express_records = self._build_express_financial_records(
            symbol, ts_symbol, income_docs, start_date, end_date, express_docs
        )
        if not express_records:
            return financial_data
        merged = list(financial_data) + express_records
        return self._sort_financial_records_desc(merged)

    def build_financial_record(self, symbol, ts_symbol, inc, bs, cf, indicator):
        pur_fix = cf.get("c_pay_acq_const_fiolta", None)
        disp_fix = cf.get("n_recp_disp_fiolta", None)
        capex = None
        if pur_fix is not None or disp_fix is not None:
            pur_v = pur_fix or 0
            disp_v = disp_fix or 0
            capex = pur_v - disp_v

        operating_cf = cf.get("n_cashflow_act", None) if cf else None
        free_cash_flow = None

        if isinstance(operating_cf, numbers.Number) and isinstance(capex, numbers.Number):
            free_cash_flow = operating_cf - capex

        # 扣非归母净利润 hybrid：单季扣非优先、缺失回落单季归母；
        # 累计行(年报兜底 report_type=1)优先累计扣非 profit_dedt，避免把 Q4 单季扣非当全年利润
        def _num(v):
            if isinstance(v, bool):
                return None
            if isinstance(v, numbers.Number) and v == v:
                return v
            return None

        q_dtprofit = indicator.get("q_dtprofit") if indicator else None
        roe_dt = indicator.get("roe_dt") if indicator else None
        profit_dedt = indicator.get("profit_dedt") if indicator else None
        is_annual = _num(inc.get("report_type")) == 1 if inc else False
        dt_source = _num(profit_dedt) if is_annual else _num(q_dtprofit)
        attr_p = _num(inc.get("n_income_attr_p")) if inc else None
        hybrid_profit = dt_source if dt_source is not None else attr_p

        # ``fina_indicator.rd_exp`` is cumulative/YTD (Q2 = H1, Q4 = full year)
        # and is null for Q1/Q3; ``financial_income.rd_exp`` is the single
        # quarter the growth factor sums over four quarters. Prefer the income
        # statement and only fall back to the indicator when it is absent --
        # summing cumulative values would overstate the TTM.
        rd_exp = (inc.get("rd_exp") if inc else None) or (indicator.get("rd_exp") if indicator else None)

        end_date = _coalesce_report_end_date(inc, bs, cf, indicator)
        record = {
            "symbol": symbol,
            "ts_code": ts_symbol,
            "report_date": end_date,
            "end_date": end_date,
            # 财务指标
            "roe": indicator.get("roe") if indicator else None,
            "roe_dt": roe_dt,
            "q_dtprofit": q_dtprofit,
            "profit_dedt": profit_dedt,
            # 扣非归母口径（单季扣非优先、缺失回落单季归母；累计行优先累计扣非）
            "q_profit_dt_hybrid": hybrid_profit,
            "roa": indicator.get("roa") if indicator else None,
            "gross_margin": indicator.get("grossprofit_margin") if indicator else None,
            "net_margin": indicator.get("netprofit_margin") if indicator else None,
            "debt_to_asset": indicator.get("debt_to_assets") if indicator else None,
            "current_ratio": indicator.get("current_ratio") if indicator else None,
            "quick_ratio": indicator.get("quick_ratio") if indicator else None,
            "ebitda": indicator.get("ebitda") if indicator else None,
            "ebit": indicator.get("ebit") if indicator else None,
            "rd_exp": rd_exp,
            "rd_expense": rd_exp,  # growth_scorer alias
            "fcff": indicator.get("fcff") if indicator else None,
            "fcfe": indicator.get("fcfe") if indicator else None,
            # YoY / QoQ 增速（累计报告期同比）
            "netprofit_yoy": indicator.get("netprofit_yoy") if indicator else None,
            "tr_yoy": indicator.get("tr_yoy") if indicator else None,
            "grossprofit_yoy": indicator.get("grossprofit_yoy") if indicator else None,
            # 单季同比 / 环比（fina_indicator 预计算）
            "q_sales_yoy": indicator.get("q_sales_yoy") if indicator else None,
            "q_sales_qoq": indicator.get("q_sales_qoq") if indicator else None,
            "q_netprofit_yoy": indicator.get("q_netprofit_yoy") if indicator else None,
            "q_netprofit_qoq": indicator.get("q_netprofit_qoq") if indicator else None,
            # 利润表
            "total_revenue": inc.get("total_revenue") if inc else None,
            "revenue": inc.get("revenue") if inc else None,
            "net_profit": inc.get("n_income") if inc else None,
            "net_profit_attr_p": inc.get("n_income_attr_p") if inc else None,
            "net_after_nr_lp_correct": inc.get("net_after_nr_lp_correct") if inc else None,
            # 资产负债表
            "total_assets": bs.get("total_assets") if bs else None,
            "total_liabilities": bs.get("total_liab") if bs else None,
            "total_equity": bs.get("total_hldr_eqy_exc_min_int") if bs else None,
            # 现金流
            "operating_cash_flow": operating_cf,
            "capex": capex,
            "capex_purchase": pur_fix,
            "capex_disposal_cash_in": disp_fix,
            "free_cash_flow": free_cash_flow,
            # 估值（默认空，后续填充）
            "pe_ratio": None,
            "pe_ttm": None,
            "pb_ratio": None,
            "ps_ratio": None,
            "ps_ttm": None,
            "total_mv": None,
            "circ_mv": None,
            "turnover_rate": None,
        }
        return record

    def _postprocess_financial_data(self, financial_data, ts_symbol, latest_basic=None):
        """
        对财务数据列表做 TTM 计算和估值填充
        """
        if financial_data:
            ocf_ttm, capex_ttm, fcf_ttm = self._calc_ttm(financial_data)
            financial_data[0]["operating_cash_flow_ttm"] = ocf_ttm
            financial_data[0]["capex_ttm"] = capex_ttm
            financial_data[0]["free_cash_flow_ttm"] = fcf_ttm
            if latest_basic is not None:
                self._fill_valuation(financial_data[0], ts_symbol, latest_basic)

    def _get_financial_data_db(self, symbol, periods):
        try:
            ts_symbol = to_ts_code(symbol)

            # 1. 批量获取各表数据
            income_docs = self.fetch_docs(self.income, {"ts_code": ts_symbol, "report_type": 2}, periods)
            bs_docs = self.fetch_docs(self.balancesheet, {"ts_code": ts_symbol}, periods)
            cf_docs = self.fetch_docs(self.cash_flow, {"ts_code": ts_symbol, "report_type": 2}, periods)
            indicator_docs = self.fetch_docs(self.fina_indicator, {"ts_code": ts_symbol}, periods)
            db_basic_docs = self.fetch_docs(self.daily_basic, {"ts_code": ts_symbol}, 1, sort_field="trade_date")

            # 2. 主序列锚定
            anchor = income_docs or bs_docs or cf_docs or db_basic_docs
            if not anchor:
                return self._default_financial_record(symbol) if periods == 1 else [self._default_financial_record(symbol)]

            # 3. 构造财务数据列表
            income_idx = self._index_docs_by_end_date(income_docs)
            bs_idx = self._index_docs_by_end_date(bs_docs)
            cf_idx = self._index_docs_by_end_date(cf_docs)
            indicator_idx = self._index_docs_by_end_date(indicator_docs)
            financial_data = []
            for anchor_doc in anchor[: int(periods)]:
                rec = self._build_financial_record_db(symbol, ts_symbol, anchor_doc, income_idx, bs_idx, cf_idx, indicator_idx)
                financial_data.append(rec)
            # 4. TTM计算和估值填充
            if db_basic_docs and financial_data:
                latest_basic = db_basic_docs[0]
            else:
                latest_basic = None
            self._postprocess_financial_data(financial_data, ts_symbol, latest_basic)

            return financial_data[0] if periods == 1 else financial_data
        except Exception as e:
            log.warning(f"❌ 本地读取DB失败 {symbol}: {e}", exc_info=True)
            raise

    def _get_financial_data_db_by_date(
        self,
        symbol,
        start_date,
        end_date,
        periods=None,
        *,
        preloaded=None,
        preloaded_express=None,
    ):
        ts_symbol = to_ts_code(symbol)
        if preloaded is not None:
            income_docs, bs_docs, cf_docs, indicator_docs, db_basic_docs = preloaded
        else:
            query = {"ts_code": ts_symbol, "report_type": 2, "end_date": {"$gte": start_date, "$lte": end_date}}
            income_docs = self._filter_disclosed_docs(self.fetch_docs(self.income, query, None), end_date)
            bs_docs = self._filter_disclosed_docs(
                self.fetch_docs(self.balancesheet, {"ts_code": ts_symbol, "end_date": {"$gte": start_date, "$lte": end_date}}, None),
                end_date,
            )
            cf_docs = self._filter_disclosed_docs(self.fetch_docs(self.cash_flow, query, None), end_date)
            indicator_docs = self._filter_disclosed_docs(
                self.fetch_docs(self.fina_indicator, {"ts_code": ts_symbol, "end_date": {"$gte": start_date, "$lte": end_date}}, None),
                end_date,
            )
            db_basic_docs = self.fetch_docs(
                self.daily_basic,
                {"ts_code": ts_symbol, "trade_date": {"$lte": end_date}},
                1,
                sort_field="trade_date",
            )

        # Anchor by income_docs, fallback to others
        anchor = income_docs or bs_docs or cf_docs or db_basic_docs
        if not anchor:
            express_only = self._build_express_financial_records(
                symbol, ts_symbol, [], start_date, end_date, preloaded_express
            )
            if not express_only:
                return []
            financial_data = express_only
            if periods is not None:
                financial_data = financial_data[: int(periods)]
            latest_basic = db_basic_docs[0] if db_basic_docs else None
            self._postprocess_financial_data(financial_data, ts_symbol, latest_basic)
            return financial_data

        income_idx = self._index_docs_by_end_date(income_docs)
        bs_idx = self._index_docs_by_end_date(bs_docs)
        cf_idx = self._index_docs_by_end_date(cf_docs)
        indicator_idx = self._index_docs_by_end_date(indicator_docs)
        financial_data = []
        for anchor_doc in anchor:
            rec = self._build_financial_record_db(symbol, ts_symbol, anchor_doc, income_idx, bs_idx, cf_idx, indicator_idx)
            rec["source"] = SOURCE_REPORT
            financial_data.append(rec)
        financial_data = self._merge_express_financial_records(
            symbol, ts_symbol, financial_data, income_docs, start_date, end_date, preloaded_express
        )
        if periods is not None:
            financial_data = financial_data[: int(periods)]
        # TTM/valuation
        latest_basic = db_basic_docs[0] if db_basic_docs else None
        self._postprocess_financial_data(financial_data, ts_symbol, latest_basic)
        return financial_data

    def _filter_disclosed_docs(self, docs, as_of_date):
        """Keep records available as of as_of_date, using ann_date/f_ann_date when present."""
        as_of = self._normalize_yyyymmdd(as_of_date)
        if not as_of:
            return docs
        filtered = []
        for doc in docs or []:
            disclosure = self._normalize_yyyymmdd(doc.get("ann_date") or doc.get("f_ann_date"))
            report_end = self._normalize_yyyymmdd(doc.get("end_date") or doc.get("report_date"))
            if disclosure:
                if disclosure <= as_of:
                    filtered.append(doc)
            elif report_end and report_end <= as_of:
                filtered.append(doc)
        return filtered

    @staticmethod
    def _normalize_yyyymmdd(value):
        if value is None or value == "":
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if isinstance(value, datetime):
            return value.strftime("%Y%m%d")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if value != value:
                return None
            text = str(int(value))
        else:
            text = str(value).replace("-", "").replace("/", "")
        text = text[:8]
        return text if len(text) == 8 and text.isdigit() else None

    def get_annual_financial_data(self, symbol, as_of_date, periods=ANNUAL_FALLBACK_PERIODS):
        """Cumulative annual reports disclosed on or before as_of_date, newest first.

        Growth needs two comparable periods to produce a year-on-year figure. It
        normally builds them from single-quarter rows (report_type 2), which for
        a recent IPO reach back only as far as the exchange required quarterly
        filings -- 603014.SH listed 2025-05-19 and has them from 20241231 only,
        so no trailing year can be formed and the score falls back to the
        neutral 50. The cumulative rows (report_type 1, period ending 1231) go
        back further: four annual reports for that same name.

        Returns [] when fewer than two annual periods survive, because one point
        cannot produce a growth rate and the caller should keep the neutral
        score rather than invent one.
        """
        ts_symbol = to_ts_code(symbol)
        as_of = self._normalize_yyyymmdd(as_of_date)
        if not as_of:
            return []

        def annual_docs(coll, query):
            docs = self._filter_disclosed_docs(self.fetch_docs(coll, query, None), as_of)
            # report_type 1 also carries H1 and Q3 cumulative periods; only the
            # December ones are full years and therefore comparable to each other.
            return [d for d in docs or [] if str(self._normalize_yyyymmdd(d.get("end_date")) or "").endswith("1231")]

        period_window = {"$lte": as_of}
        income_docs = annual_docs(self.income, {"ts_code": ts_symbol, "report_type": 1, "end_date": period_window})
        if len(self._index_docs_by_end_date(income_docs)) < 2:
            return []
        cf_docs = annual_docs(self.cash_flow, {"ts_code": ts_symbol, "report_type": 1, "end_date": period_window})
        bs_docs = annual_docs(self.balancesheet, {"ts_code": ts_symbol, "end_date": period_window})
        indicator_docs = annual_docs(self.fina_indicator, {"ts_code": ts_symbol, "end_date": period_window})

        income_idx = self._index_docs_by_end_date(income_docs)
        bs_idx = self._index_docs_by_end_date(bs_docs)
        cf_idx = self._index_docs_by_end_date(cf_docs)
        indicator_idx = self._index_docs_by_end_date(indicator_docs)

        records = []
        for end_date in sorted(income_idx, reverse=True)[: int(periods)]:
            record = self.build_financial_record(
                symbol,
                ts_symbol,
                income_idx.get(end_date) or {},
                bs_idx.get(end_date) or {},
                cf_idx.get(end_date) or {},
                indicator_idx.get(end_date) or {},
            )
            record["end_date"] = end_date
            record["source"] = SOURCE_REPORT
            records.append(record)
        return records
    def get_financial_data(
        self,
        symbol,
        periods=1,
        start_date=None,
        end_date=None,
        *,
        preloaded=None,
        preloaded_express=None,
    ):
        """DB-only financial records (dict for periods==1, else a list)."""
        if start_date or end_date:
            rows = self._get_financial_data_db_by_date(
                symbol,
                start_date or "00000000",
                end_date or "99991231",
                periods,
                preloaded=preloaded,
                preloaded_express=preloaded_express,
            )
            if periods == 1:
                return rows[0] if rows else self._default_financial_record(symbol)
            return rows
        return self._get_financial_data_db(symbol, periods)

    def get_valuation_data(self, symbol, date=None):
        """DB-only valuation from ``financial_daily_basic``; ``{}`` when missing.

        The old Tushare API path returned fabricated defaults (PE 15 / PB 1.8)
        on failure; that is deliberately gone. Values use the same units the
        API path used: total/circ market cap in 元, turnover in ratio.
        """
        ts_symbol = to_ts_code(symbol)
        query = {"ts_code": ts_symbol}
        normalized = self._normalize_yyyymmdd(date)
        if normalized:
            query["trade_date"] = {"$lte": normalized}
        doc = self.daily_basic.find_one(
            query, {"_id": 0}, sort=[("trade_date", -1)]
        )
        if not doc:
            return {}

        def _num(value):
            try:
                if value is None:
                    return None
                number = float(value)
                return None if number != number else number
            except (TypeError, ValueError):
                return None

        def _scaled(value, factor):
            number = _num(value)
            return None if number is None else number * factor

        return {
            "symbol": symbol,
            "ts_code": doc.get("ts_code") or ts_symbol,
            "trade_date": doc.get("trade_date"),
            "pe_ratio": _num(doc.get("pe")),
            "pe_ttm": _num(doc.get("pe_ttm")),
            "pb_ratio": _num(doc.get("pb")),
            "ps_ratio": _num(doc.get("ps")),
            "ps_ttm": _num(doc.get("ps_ttm")),
            "total_mv": _scaled(doc.get("total_mv"), 10000.0),
            "circ_mv": _scaled(doc.get("circ_mv"), 10000.0),
            "turnover_rate": _scaled(doc.get("turnover_rate"), 0.01),
            "volume_ratio": _num(doc.get("volume_ratio")),
        }



__all__ = ["FinancialDataAccess", "to_ts_code"]
