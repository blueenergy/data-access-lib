"""Shared read-only Shenwan industry membership and index prices."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .mongo_context import get_db
from .prices import symbol_variants


class SwDataAccess:
    SW_LEVEL_FIELDS = ("l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name")

    def __init__(self, db=None):
        self.db = db if db is not None else get_db()
        self.sw_index_member = self.db["sw_index_member"]
        self.sw_daily = self.db["sw_daily"]
        self.sw_weekly = self.db["sw_weekly"]
        self.sw_monthly = self.db["sw_monthly"]

    def get_sw_codes_for_symbol(self, symbol: str) -> Dict[str, str]:
        """Current SW2021 L1/L2/L3 code+name for a symbol (empty if unmapped)."""
        if not symbol:
            return {}
        projection = {"_id": 0, **{field: 1 for field in self.SW_LEVEL_FIELDS}}
        for ts_code in symbol_variants(str(symbol)):
            doc = self.sw_index_member.find_one(
                {"src": "SW2021", "is_new": "Y", "con_code": ts_code},
                projection,
            )
            if doc:
                return {
                    field: doc[field]
                    for field in self.SW_LEVEL_FIELDS
                    if doc.get(field)
                }
        return {}

    def get_sw_index_prices(
        self,
        sw_code: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        freq: str = "daily",
    ) -> List[Dict[str, Any]]:
        """SW index bars, ascending by trade_date."""
        if not sw_code:
            return []
        coll = {
            "daily": self.sw_daily,
            "weekly": self.sw_weekly,
            "monthly": self.sw_monthly,
        }.get(freq, self.sw_daily)
        query: Dict[str, Any] = {"ts_code": sw_code}
        if start_date and end_date:
            query["trade_date"] = {"$gte": start_date, "$lte": end_date}
        try:
            cursor = coll.find(query)
            if not isinstance(cursor, list) and hasattr(cursor, "sort"):
                cursor = cursor.sort("trade_date", 1)
            rows = list(cursor)
        except Exception:
            rows = []
        return sorted(rows, key=lambda row: row.get("trade_date", ""))


__all__ = ["SwDataAccess"]
