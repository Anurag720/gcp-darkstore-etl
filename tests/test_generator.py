import random
from datetime import datetime

import generate_inventory as gen
from inventory_validation import COLUMNS, validate


def to_dict(row):
    """Turn a generated row (a list) into what the DAG sees after reading a CSV."""
    return dict(zip(COLUMNS, (str(v) for v in row)))


def test_generated_rows_pass_validation():
    random.seed(1)
    now = datetime(2026, 11, 29, 16, 24, 1)
    for product in gen.PRODUCTS:
        row = gen.make_row("TEST-STORE", product, now)
        assert validate(to_dict(row)) is None


def test_every_kind_of_damage_is_caught_by_validation():
    random.seed(2)
    now = datetime(2026, 11, 29, 16, 24, 1)
    for _ in range(200):
        row = gen.make_row("TEST-STORE", gen.PRODUCTS[0], now)
        broken = gen.break_row(row)
        assert validate(to_dict(broken)) is not None