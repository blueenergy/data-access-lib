"""Tests for the shared global-market symbol metadata."""

from stock_data_access.global_symbols import (
    CATEGORY_LABELS,
    GLOBAL_SYMBOLS,
    all_symbols,
    get_related_meta,
    get_symbol_meta,
)

_ALLOWED_VALUE_KINDS = {"price", "yield", "volatility", "fx", "crypto"}
_REQUIRED = (
    "symbol",
    "name_cn",
    "name_en",
    "category",
    "category_label",
    "exchange",
    "currency",
    "session",
    "description",
    "a_share_link",
    "related",
    "value_kind",
    "unit",
    "data_source",
)


def test_all_entries_have_required_fields():
    assert GLOBAL_SYMBOLS
    for symbol, meta in GLOBAL_SYMBOLS.items():
        for field in _REQUIRED:
            assert field in meta, f"{symbol} missing {field}"
            if field not in ("unit", "direction_note"):
                assert meta[field] != "", f"{symbol} has empty {field}"
        assert meta["symbol"] == symbol
        assert meta["category"] in CATEGORY_LABELS
        assert meta["value_kind"] in _ALLOWED_VALUE_KINDS


def test_related_symbols_exist_and_are_not_self():
    for symbol, meta in GLOBAL_SYMBOLS.items():
        for related in meta["related"]:
            assert related != symbol, f"{symbol} relates to itself"
            assert related in GLOBAL_SYMBOLS, f"{symbol} -> unknown {related}"


def test_get_symbol_meta_returns_a_copy():
    meta = get_symbol_meta("^IXIC")
    meta["name_cn"] = "mutated"
    assert GLOBAL_SYMBOLS["^IXIC"]["name_cn"] == "纳斯达克综合指数"


def test_unknown_symbol_falls_back_gracefully():
    meta = get_symbol_meta("UNKNOWN")
    assert meta["symbol"] == "UNKNOWN"
    assert meta["name_cn"] == "UNKNOWN"
    assert meta["category"] == "other"
    assert meta["related"] == []


def test_related_meta_expands_names():
    related = get_related_meta("^IXIC")
    by_symbol = {item["symbol"]: item["name_cn"] for item in related}
    assert by_symbol["NQ=F"] == "纳指100期货"
    assert by_symbol["QQQ"] == "纳斯达克100 ETF"


def test_all_symbols_is_sorted_and_complete():
    symbols = all_symbols()
    assert symbols == sorted(GLOBAL_SYMBOLS)
    assert "^IXIC" in symbols
    assert "HSTECH.HK" in symbols


def test_direction_notes_for_inverted_symbols():
    # These are the symbols where "up" does not mean "price up".
    assert get_symbol_meta("USDCNH=X")["direction_note"].startswith("数值上升 = 人民币贬值")
    assert "收益率" in get_symbol_meta("^TNX")["direction_note"]
    assert "美元走强" in get_symbol_meta("DX-Y.NYB")["direction_note"]
