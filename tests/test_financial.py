import mongomock

from stock_data_access.financial import FinancialDataAccess


def _db():
    return mongomock.MongoClient()["quant_data"]


def _seed_period(db, end_date, ann_date, ocf, capex_purchase, capex_disposal, revenue=1000.0):
    db["financial_income"].insert_one(
        {
            "ts_code": "000001.SZ",
            "report_type": 2,
            "end_date": end_date,
            "ann_date": ann_date,
            "total_revenue": revenue,
            "revenue": revenue,
            "n_income": revenue / 10,
            "n_income_attr_p": revenue / 12,
        }
    )
    db["financial_balance"].insert_one(
        {
            "ts_code": "000001.SZ",
            "end_date": end_date,
            "ann_date": ann_date,
            "total_assets": 5000.0,
            "total_liab": 2000.0,
            "total_hldr_eqy_exc_min_int": 3000.0,
        }
    )
    db["financial_cashflow"].insert_one(
        {
            "ts_code": "000001.SZ",
            "report_type": 2,
            "end_date": end_date,
            "ann_date": ann_date,
            "n_cashflow_act": ocf,
            "c_pay_acq_const_fiolta": capex_purchase,
            "n_recp_disp_fiolta": capex_disposal,
        }
    )
    db["financial_indicator"].insert_one(
        {
            "ts_code": "000001.SZ",
            "end_date": end_date,
            "ann_date": ann_date,
            "roe": 0.12,
            "roa": 0.04,
            "netprofit_yoy": 25.0,
        }
    )


def test_financial_records_join_on_end_date_and_fill_valuation():
    db = _db()
    _seed_period(db, "20250630", "20250820", 1000.0, 300.0, 50.0)
    db["financial_daily_basic"].insert_one(
        {
            "ts_code": "000001.SZ",
            "trade_date": "20250630",
            "pe": 15,
            "pe_ttm": 16,
            "pb": 1.8,
            "ps": 2.2,
            "ps_ttm": 2.3,
            "total_mv": 123456,
            "circ_mv": 100000,
            "turnover_rate": 1.5,
            "volume_ratio": 1.1,
        }
    )

    record = FinancialDataAccess(db).get_financial_data("000001", periods=1)

    assert record["report_date"] == "20250630"
    assert record["total_revenue"] == 1000.0
    assert record["operating_cash_flow"] == 1000.0
    assert record["capex"] == 250.0
    assert record["free_cash_flow"] == 750.0
    assert record["netprofit_yoy"] == 25.0
    assert record["pe_ratio"] == 15
    assert record["total_mv"] == 123456 * 10000
    assert record["turnover_rate"] == 1.5 / 100


def test_financial_records_respect_disclosure_date_and_period_cap():
    db = _db()
    _seed_period(db, "20250630", "20250820", 1000.0, 300.0, 50.0)  # not yet disclosed
    _seed_period(db, "20250331", "20250428", 900.0, 250.0, 40.0)
    _seed_period(db, "20241231", "20250325", 800.0, 200.0, 30.0)

    rows = FinancialDataAccess(db).get_financial_data(
        "000001", periods=8, start_date="20240101", end_date="20250601"
    )

    assert [row["end_date"] for row in rows] == ["20250331", "20241231"]


def test_financial_periods_cap_applies_after_express_merge():
    db = _db()
    _seed_period(db, "20250331", "20250428", 900.0, 250.0, 40.0)
    db["earnings_express"].insert_one(
        {
            "ts_code": "000001.SZ",
            "end_date": "20250630",
            "ann_date": "20250715",
            "revenue": 1100.0,
            "n_income": 120.0,
            "yoy_net_profit": 100.0,
        }
    )

    rows = FinancialDataAccess(db).get_financial_data(
        "000001", periods=2, start_date="20240101", end_date="20250720"
    )

    assert [row["end_date"] for row in rows] == ["20250630", "20250331"]
    assert rows[0]["source"] == "express"
    assert rows[1]["source"] == "report"


def test_preloaded_docs_skip_collection_reads():
    db = _db()  # deliberately empty
    access = FinancialDataAccess(db)
    preloaded = (
        [
            {
                "ts_code": "000001.SZ",
                "report_type": 2,
                "end_date": "20250331",
                "ann_date": "20250428",
                "total_revenue": 900.0,
            }
        ],
        [],
        [],
        [],
        [],
    )

    record = access.get_financial_data(
        "000001",
        periods=1,
        start_date="00000000",
        end_date="20250601",
        preloaded=preloaded,
        preloaded_express=[],
    )

    assert record["end_date"] == "20250331"
    assert record["total_revenue"] == 900.0


def test_default_record_is_returned_for_single_period_miss():
    record = FinancialDataAccess(_db()).get_financial_data(
        "000001", periods=1, start_date="20240101", end_date="20250601"
    )
    assert record["symbol"] == "000001"
    assert record["report_date"] is None


def test_valuation_data_uses_latest_trade_date_as_of():
    db = _db()
    db["financial_daily_basic"].insert_many(
        [
            {"ts_code": "000001.SZ", "trade_date": "20250630", "pe": 10, "pb": 1.1, "total_mv": 100, "circ_mv": 90, "turnover_rate": 1.0},
            {"ts_code": "000001.SZ", "trade_date": "20250531", "pe": 12, "pb": 1.2, "total_mv": 110, "circ_mv": 95, "turnover_rate": 1.1},
        ]
    )

    valuation = FinancialDataAccess(db).get_valuation_data("000001", date="20250531")

    assert valuation["trade_date"] == "20250531"
    assert valuation["pe_ratio"] == 12
    assert valuation["total_mv"] == 110 * 10000


def test_valuation_data_missing_returns_empty_dict():
    assert FinancialDataAccess(_db()).get_valuation_data("000001") == {}


def test_rd_exp_falls_back_to_income_statement():
    db = _db()
    _seed_period(db, "20250630", "20250820", 1000.0, 300.0, 50.0)
    db["financial_income"].update_one(
        {"end_date": "20250630"}, {"$set": {"rd_exp": 10.0}}
    )

    record = FinancialDataAccess(db).get_financial_data("000001", periods=1)

    assert record["rd_exp"] == 10.0
    assert record["rd_expense"] == 10.0


def test_rd_exp_prefers_income_statement_over_cumulative_indicator():
    db = _db()
    _seed_period(db, "20250630", "20250820", 1000.0, 300.0, 50.0)
    db["financial_income"].update_one(
        {"end_date": "20250630"}, {"$set": {"rd_exp": 10.0}}
    )
    db["financial_indicator"].update_one(
        {"end_date": "20250630"}, {"$set": {"rd_exp": 20.0}}
    )

    record = FinancialDataAccess(db).get_financial_data("000001", periods=1)

    # the indicator value is cumulative/YTD; the income value is the quarter
    assert record["rd_exp"] == 10.0
    assert record["rd_expense"] == 10.0


def test_rd_exp_falls_back_to_indicator_when_income_missing():
    db = _db()
    _seed_period(db, "20250630", "20250820", 1000.0, 300.0, 50.0)
    db["financial_indicator"].update_one(
        {"end_date": "20250630"}, {"$set": {"rd_exp": 20.0}}
    )

    record = FinancialDataAccess(db).get_financial_data("000001", periods=1)

    assert record["rd_exp"] == 20.0
