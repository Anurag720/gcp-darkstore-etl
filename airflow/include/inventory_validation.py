"""Row-level data quality rules for inventory files."""
from datetime import datetime

COLUMNS = ["store_id", "product_id", "category", "stock_qty",
           "reorder_level", "expiry_date", "snapshot_ts"]


def validate(row):
    """Return a reject reason, or None if the row is fine."""
    if not row["store_id"]:
        return "missing store_id"
    if not row["product_id"]:
        return "missing product_id"
    for col in ("stock_qty", "reorder_level"):
        try:
            value = int(row[col])
        except ValueError:
            return f"{col} is not a number"
        if value < 0:
            return f"negative {col}"
    if row["expiry_date"]:
        try:
            datetime.strptime(row["expiry_date"], "%Y-%m-%d")
        except ValueError:
            return "invalid expiry_date"
    try:
        datetime.strptime(row["snapshot_ts"], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return "invalid snapshot_ts"
    return None