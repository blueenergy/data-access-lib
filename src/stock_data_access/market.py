"""Shared read-only market data access.

This owns the DB-only reads that used to live in
``stock-scoring-system/data_manager.py``: volume price (hfq/qfq), daily basic,
stock metadata, data-readiness checks. It deliberately does not know about
``stock_scores``, scoring windows, or caches; callers layer those on top.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence

import pandas as pd

from .mongo_context import get_db
from .prices import apply_adjustment

_PRICE_COLUMNS = ("open", "high", "low", "close", "pre_close")


class MarketDataAccess:
    """Read-only access to quant_data market collections."""

    def __init__(self, db=None):
        self.db = db if db is not None else get_db()
        self.volume_price = self.db["volume_price"]
        self.stock_adj_factor = self.db["stock_adj_factor"]
        self.daily_basic = self.db["financial_daily_basic"]
        self.stock_info = self.db["stock_info"]

    # ------------------------------------------------------------------ rows
    def load_raw_price_rows(
        self,
        symbol: str,
        *,
        days: Optional[int] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        projection: Optional[Mapping[str, int]] = None,
    ) -> List[Dict[str, Any]]:
        """Raw ``volume_price`` rows, undjusted, deduped by trade_date.

        Explicit date ranges win over ``days``; without either, the latest 30
        rows are returned (mirrors the old ``DatabaseManager`` contract).
        """
        proj = dict(projection) if projection else None
        if proj is not None:
            proj.setdefault("trade_date", 1)
        if start_date and end_date:
            rows = list(
                self.volume_price.find(
                    {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}},
                    proj,
                ).sort("trade_date", 1)
            )
            return self._dedupe_volume_price_rows(rows)
        if days is not None:
            days = int(days)
            rows = list(
                self.volume_price.find({"symbol": symbol}, proj)
                .sort("trade_date", -1)
                .limit(max(days * 3, days + 20))
            )
            rows = self._dedupe_volume_price_rows(rows)
            return sorted(rows[:days], key=lambda row: row.get("trade_date", ""))
        rows = list(
            self.volume_price.find({"symbol": symbol}, proj)
            .sort("trade_date", -1)
            .limit(90)
        )
        rows = self._dedupe_volume_price_rows(rows)
        return sorted(rows[:30], key=lambda row: row.get("trade_date", ""))

    def load_adj_factor_rows(
        self, symbol: str, start_date: str, end_date: str
    ) -> List[Dict[str, Any]]:
        rows = list(
            self.stock_adj_factor.find(
                {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}},
                {"_id": 0, "trade_date": 1, "adj_factor": 1},
            )
        )
        deduped: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            trade_date = row.get("trade_date")
            if trade_date:
                deduped[str(trade_date)] = {
                    "trade_date": str(trade_date),
                    "adj_factor": row.get("adj_factor"),
                }
        return [deduped[key] for key in sorted(deduped)]

    def latest_adj_factor(self, symbol: str, as_of_date: str) -> Optional[float]:
        row = self.stock_adj_factor.find_one(
            {"symbol": symbol, "trade_date": {"$lte": as_of_date}},
            {"_id": 0, "adj_factor": 1},
            sort=[("trade_date", -1)],
        )
        if not row:
            return None
        try:
            return float(row["adj_factor"])
        except (TypeError, ValueError, KeyError):
            return None

    def adjust_price_rows(
        self,
        symbol: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        adjust: str = "hfq",
        factor_rows: Optional[Sequence[Mapping[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        """Apply hfq/qfq to raw rows; non-positive prices become ``None``."""
        if not rows or adjust == "none":
            return list(rows)
        if adjust not in ("hfq", "qfq"):
            raise ValueError(f"Unsupported price adjust mode: {adjust}")
        start = min(str(row.get("trade_date", "")) for row in rows if row.get("trade_date"))
        end = max(str(row.get("trade_date", "")) for row in rows if row.get("trade_date"))
        if not start or not end:
            return list(rows)

        if factor_rows is None:
            factor_rows = self.load_adj_factor_rows(symbol, start, end)
        frame = pd.DataFrame(rows).drop_duplicates(subset=["trade_date"], keep="first")
        if factor_rows:
            factor_frame = pd.DataFrame(factor_rows).drop_duplicates(
                subset=["trade_date"], keep="last"
            )
            frame = frame.merge(factor_frame, on="trade_date", how="left")
            # A leading factor gap is backfilled with the first known factor,
            # matching stock-scoring's historical convention.
            frame["adj_factor"] = frame["adj_factor"].ffill().bfill()
        else:
            frame["adj_factor"] = pd.NA

        latest = self.latest_adj_factor(symbol, end) if adjust == "qfq" else None
        adjusted = apply_adjustment(frame, adjust=adjust, latest_factor=latest)
        for column in _PRICE_COLUMNS:
            if column in adjusted.columns:
                adjusted.loc[
                    pd.to_numeric(adjusted[column], errors="coerce") <= 0, column
                ] = pd.NA
        return [
            self._normalise_missing_values(record)
            for record in adjusted.to_dict("records")
        ]

    def get_volume_price_data(
        self,
        symbol: str,
        days: Optional[int] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        adjust: str = "hfq",
        projection: Optional[Mapping[str, int]] = None,
    ) -> List[Dict[str, Any]]:
        rows = self.load_raw_price_rows(
            symbol,
            days=days,
            start_date=start_date,
            end_date=end_date,
            projection=projection,
        )
        if not rows:
            return []
        start = min(str(row.get("trade_date", "")) for row in rows if row.get("trade_date"))
        end = max(str(row.get("trade_date", "")) for row in rows if row.get("trade_date"))
        factors = self.load_adj_factor_rows(symbol, start, end)
        return self.adjust_price_rows(
            symbol, rows, adjust=adjust, factor_rows=factors
        )

    # ------------------------------------------------------------- metadata
    def get_daily_basic_data(
        self,
        symbol: str,
        days: Optional[int] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        try:
            coll = self.daily_basic
            if days is not None:
                days = int(days)
                return list(
                    coll.find({"symbol": symbol}).sort("trade_date", 1).limit(days)
                )
            if start_date and end_date:
                return list(
                    coll.find(
                        {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}}
                    ).sort("trade_date", 1)
                )
            return list(coll.find({"symbol": symbol}).sort("trade_date", 1).limit(30))
        except Exception:
            return []

    def get_stock_info(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.stock_info.find_one({"symbol": symbol})

    def get_industry_data(self, symbol: str) -> Dict[str, Any]:
        try:
            info = self.get_stock_info(symbol)
            if not info:
                return {}
            return {
                "industry": info.get("industry", ""),
                "concept": info.get("concept", ""),
                "area": info.get("area", ""),
                "market": info.get("market", ""),
                "list_date": info.get("list_date", ""),
            }
        except Exception:
            return {}

    # ---------------------------------------------------------- readiness
    def is_data_ready(self, date_str: str, min_stocks: int = 4000) -> bool:
        try:
            count = len(self.volume_price.distinct("symbol", {"trade_date": date_str}))
            return count >= min_stocks
        except Exception:
            return False

    def dates_with_min_volume_price(
        self, dates: Sequence[str], min_stocks: int = 4000
    ) -> set:
        if not dates:
            return set()
        try:
            pipeline = [
                {"$match": {"trade_date": {"$in": list(dates)}}},
                {"$group": {"_id": "$trade_date", "symbols": {"$addToSet": "$symbol"}}},
                {"$project": {"n": {"$size": "$symbols"}}},
                {"$match": {"n": {"$gte": int(min_stocks)}}},
            ]
            return {
                row["_id"]
                for row in self.volume_price.aggregate(pipeline, allowDiskUse=True)
            }
        except Exception:
            return set()

    # -------------------------------------------------------------- helpers
    @staticmethod
    def _dedupe_volume_price_rows(
        rows: Sequence[Mapping[str, Any]],
    ) -> List[Dict[str, Any]]:
        deduped: List[Dict[str, Any]] = []
        seen = set()
        for row in rows:
            key = (row.get("symbol"), row.get("trade_date"))
            if key in seen:
                continue
            seen.add(key)
            deduped.append(dict(row))
        return deduped

    @staticmethod
    def _is_missing_value(value: Any) -> bool:
        if value is None:
            return True
        if isinstance(value, float):
            return bool(value != value)
        if isinstance(value, str):
            return False
        try:
            return bool(pd.isna(value))
        except (TypeError, ValueError):
            return False

    @classmethod
    def _normalise_missing_values(cls, record: Mapping[str, Any]) -> Dict[str, Any]:
        return {
            key: (None if cls._is_missing_value(value) else value)
            for key, value in record.items()
        }


__all__ = ["MarketDataAccess"]
