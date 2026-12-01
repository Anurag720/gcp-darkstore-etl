import pytest
from inventory_validation import COLUMNS, validate


def good_row(**overrides):
    row = {
        "store_id": "GNR-INFOCITY",
        "product_id": "P001",
        "category": "dairy",
        "stock_qty": "12",
        "reorder_level": "20",
        "expiry_date": "2026-12-01",
        "snapshot_ts": "2026-11-29 16:24:01",
    }
    row.update(overrides)
    return row


def test_columns_match_the_agreed_file_layout():
    assert COLUMNS == ["store_id", "product_id", "category", "stock_qty",
                       "reorder_level", "expiry_date", "snapshot_ts"]


def test_good_row_passes():
    assert validate(good_row()) is None


def test_zero_stock_is_valid():
    assert validate(good_row(stock_qty="0")) is None


def test_empty_expiry_is_valid_for_non_perishables():
    assert validate(good_row(expiry_date="")) is None


@pytest.mark.parametrize("overrides, reason", [
    ({"store_id": ""}, "missing store_id"),
    ({"product_id": ""}, "missing product_id"),
    ({"stock_qty": "abc"}, "stock_qty is not a number"),
    ({"stock_qty": "3.5"}, "stock_qty is not a number"),
    ({"stock_qty": "-4"}, "negative stock_qty"),
    ({"reorder_level": "xyz"}, "reorder_level is not a number"),
    ({"reorder_level": "-1"}, "negative reorder_level"),
    ({"expiry_date": "31-02-2026"}, "invalid expiry_date"),
    ({"expiry_date": "2026-13-40"}, "invalid expiry_date"),
    ({"snapshot_ts": "yesterday"}, "invalid snapshot_ts"),
    ({"snapshot_ts": ""}, "invalid snapshot_ts"),
])
def test_bad_rows_are_rejected_with_a_reason(overrides, reason):
    assert validate(good_row(**overrides)) == reason