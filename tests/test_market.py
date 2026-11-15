import mongomock

from stock_data_access.market import MarketDataAccess


def _db(price_rows=None, factor_rows=None, basic_rows=None, info_rows=None):
    db = mongomock.MongoClient()["quant_data"]
    if price_rows:
        db["volume_price"].insert_many(price_rows)
    if factor_rows:
        db["stock_adj_factor"].insert_many(factor_rows)
    if basic_rows:
        db["financial_daily_basic"].insert_many(basic_rows)
    if info_rows:
        db["stock_info"].insert_many(info_rows)
    return db


def _bar(symbol, date, close, **extra):
    row = {
        "symbol": symbol,
        "trade_date": date,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000,
    }
    row.update(extra)
    return row


def test_volume_price_hfq_and_qfq():
    db = _db(
        [_bar("000001.SZ", "20260101", 10.0), _bar("000001.SZ", "20260102", 11.0)],
        [
            {"symbol": "000001.SZ", "trade_date": "20260101", "adj_factor": 2.0},
            {"symbol": "000001.SZ", "trade_date": "20260102", "adj_factor": 3.0},
        ],
    )
    access = MarketDataAccess(db=db)
    hfq = access.get_volume_price_data("000001.SZ", start_date="20260101", end_date="20260102")
    assert [row["close"] for row in hfq] == [20.0, 33.0]

    qfq = access.get_volume_price_data(
        "000001.SZ", start_date="20260101", end_date="20260102", adjust="qfq"
    )
    assert [round(row["close"], 10) for row in qfq] == [round(20.0 / 3.0, 10), 11.0]


def test_volume_price_bfills_leading_factor_gap():
    db = _db(
        [_bar("000001.SZ", "20260101", 10.0), _bar("000001.SZ", "20260102", 10.0)],
        [{"symbol": "000001.SZ", "trade_date": "20260102", "adj_factor": 3.0}],
    )
    rows = MarketDataAccess(db=db).get_volume_price_data(
        "000001.SZ", start_date="20260101", end_date="20260102"
    )
    assert [row["close"] for row in rows] == [30.0, 30.0]


def test_volume_price_without_factors_keeps_raw_prices():
    db = _db([_bar("000001.SZ", "20260101", 10.0)])
    rows = MarketDataAccess(db=db).get_volume_price_data(
        "000001.SZ", start_date="20260101", end_date="20260101"
    )
    assert rows[0]["close"] == 10.0


def test_volume_price_days_returns_latest_window_ascending():
    rows = [_bar("000001.SZ", f"202601{i:02d}", float(i)) for i in range(1, 11)]
    db = _db(rows, [{"symbol": "000001.SZ", "trade_date": f"202601{i:02d}", "adj_factor": 1.0} for i in range(1, 11)])
    out = MarketDataAccess(db=db).get_volume_price_data("000001.SZ", days=3)
    assert [row["trade_date"] for row in out] == ["20260108", "20260109", "20260110"]


def test_adjust_price_rows_accepts_window_factors_without_querying():
    db = _db([_bar("000001.SZ", "20260101", 10.0)], [])
    access = MarketDataAccess(db=db)
    out = access.adjust_price_rows(
        "000001.SZ",
        [_bar("000001.SZ", "20260101", 10.0)],
        factor_rows=[{"trade_date": "20260101", "adj_factor": 2.0}],
    )
    assert out[0]["close"] == 20.0


def test_daily_basic_date_range_and_stock_info():
    db = _db(
        basic_rows=[
            {"symbol": "000001.SZ", "trade_date": "20260101", "pe": 10.0},
            {"symbol": "000001.SZ", "trade_date": "20260102", "pe": 11.0},
        ],
        info_rows=[
            {"symbol": "000001.SZ", "name": "平安银行", "industry": "银行", "area": "深圳", "market": "主板", "list_date": "19910403"}
        ],
    )
    access = MarketDataAccess(db=db)
    rows = access.get_daily_basic_data("000001.SZ", start_date="20260101", end_date="20260102")
    assert [row["pe"] for row in rows] == [10.0, 11.0]
    info = access.get_stock_info("000001.SZ")
    assert info["name"] == "平安银行"
    assert access.get_industry_data("000001.SZ")["industry"] == "银行"


def test_data_ready_helpers():
    db = _db(
        [
            _bar("000001.SZ", "20260101", 10.0),
            _bar("000002.SZ", "20260101", 10.0),
            _bar("000001.SZ", "20260102", 10.0),
        ]
    )
    access = MarketDataAccess(db=db)
    assert access.is_data_ready("20260101", min_stocks=2) is True
    assert access.is_data_ready("20260102", min_stocks=2) is False
    assert access.dates_with_min_volume_price(["20260101", "20260102"], min_stocks=2) == {"20260101"}
