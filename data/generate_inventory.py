"""Generate simulated dark store inventory files (fake data for learning)."""
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

STORES = ["GNR-INFOCITY", "AMD-SGHIGHWAY", "AMD-NAVRANGPURA", "SRT-VESU", "VDR-ALKAPURI"]

# (product_id, category, shelf_life_days or None for non-perishable)
PRODUCTS = [
    ("P001", "dairy", 3), ("P002", "dairy", 5), ("P003", "dairy", 30),
    ("P004", "bakery", 3), ("P005", "bakery", 4),
    ("P006", "fruits_veg", 4), ("P007", "fruits_veg", 5), ("P008", "fruits_veg", 7),
    ("P009", "fruits_veg", 3), ("P010", "fruits_veg", 6),
    ("P011", "snacks", 120), ("P012", "snacks", 150), ("P013", "snacks", 90),
    ("P014", "beverages", 180), ("P015", "beverages", 200), ("P016", "beverages", 10),
    ("P017", "household", None), ("P018", "household", None), ("P019", "household", None),
    ("P020", "personal_care", 365), ("P021", "personal_care", 400),
    ("P022", "electronics", None), ("P023", "electronics", None), ("P024", "electronics", None),
    ("P025", "staples", 240), ("P026", "staples", 300), ("P027", "staples", 365),
    ("P028", "frozen", 60), ("P029", "frozen", 45), ("P030", "eggs_meat", 6),
]


def make_row(store, product, now):
    product_id, category, shelf_life = product
    stock = random.choice([0, 0, random.randint(1, 15), random.randint(10, 120)])
    reorder = random.randint(10, 40)
    if shelf_life:
        expiry = (now + timedelta(days=random.randint(1, shelf_life))).strftime("%Y-%m-%d")
    else:
        expiry = ""
    return [store, product_id, category, stock, reorder, expiry, now.strftime("%Y-%m-%d %H:%M:%S")]


def break_row(row):
    """Damage a row on purpose so we can test data quality checks."""
    fault = random.choice(["negative_stock", "missing_product", "text_stock", "bad_date"])
    if fault == "negative_stock":
        row[3] = -random.randint(1, 20)
    elif fault == "missing_product":
        row[1] = ""
    elif fault == "text_stock":
        row[3] = "abc"
    else:
        row[5] = "31-02-2026"
    return row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/sample", help="output folder")
    parser.add_argument("--seed", type=int, default=None, help="fixed seed for repeatable data")
    parser.add_argument("--bad", type=float, default=0.05, help="share of bad rows (0 to 1)")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    now = datetime.now().replace(microsecond=0)
    stamp = now.strftime("%Y%m%d%H%M%S")

    for store in STORES:
        rows = [make_row(store, p, now) for p in PRODUCTS]
        n_bad = max(1, int(len(rows) * args.bad))
        for i in random.sample(range(len(rows)), n_bad):
            rows[i] = break_row(rows[i])

        path = out / f"inventory_{store}_{stamp}.csv"
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["store_id", "product_id", "category", "stock_qty",
                             "reorder_level", "expiry_date", "snapshot_ts"])
            writer.writerows(rows)
        print(f"Wrote {path.name}: {len(rows)} rows ({n_bad} bad)")


if __name__ == "__main__":
    main()