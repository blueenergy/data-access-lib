import mongomock

from stock_data_access.sw import SwDataAccess


def test_sw_codes_and_index_prices():
    db = mongomock.MongoClient()["quant_data"]
    db["sw_index_member"].insert_one(
        {
            "src": "SW2021",
            "is_new": "Y",
            "con_code": "000001.SZ",
            "l1_code": "801780.SI",
            "l1_name": "银行",
            "l2_code": "801781.SI",
            "l2_name": "银行II",
        }
    )
    db["sw_daily"].insert_many(
        [
            {"ts_code": "801780.SI", "trade_date": "20260101", "close": 100.0},
            {"ts_code": "801780.SI", "trade_date": "20260102", "close": 101.0},
        ]
    )
    sw = SwDataAccess(db=db)
    codes = sw.get_sw_codes_for_symbol("000001.SZ")
    assert codes["l1_code"] == "801780.SI"
    assert codes["l1_name"] == "银行"
    # Without a suffix, symbol_variants still resolves the suffixed con_code.
    assert sw.get_sw_codes_for_symbol("000001")["l2_name"] == "银行II"

    rows = sw.get_sw_index_prices("801780.SI", "20260101", "20260102")
    assert [row["close"] for row in rows] == [100.0, 101.0]
