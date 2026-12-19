"""Generate a week of synthetic partner order drops (no real customer data).

2026-12-01..04 are clean or nearly clean, 12-05 is never delivered, 12-06 carries a few
bad rows, and 12-07 arrives with a renamed column so the whole day must be held back.
"""
import csv
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

HEADER = ["order_id", "order_ts", "customer_id", "sku", "qty", "unit_price", "discount", "status"]
SKUS = {"tea-500g": 240.0, "coffee-250g": 410.0, "mug-std": 199.0, "kettle-1l": 1299.0, "filter-pk": 89.0}
STATUSES = ["placed", "shipped", "delivered", "delivered", "Completed", "cancelled", "returned", "dispatched"]


def day_rows(rng: random.Random, day: date, n: int) -> list[list[str]]:
    rows = []
    for i in range(n):
        sku, price = rng.choice(list(SKUS.items()))
        qty = rng.randint(1, 4)
        ts = datetime(day.year, day.month, day.day, rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59))
        disc = rng.choice([0, 0, 0, 10, 25, round(price * qty * 0.1, 2)])
        rows.append([f"OD{day:%m%d}{i:04d}", ts.isoformat(), f"C{rng.randint(1, 400):04d}", sku,
                     str(qty), f"{price:.2f}", str(disc), rng.choice(STATUSES)])
    return rows


def main(out: str = "drops") -> None:
    rng = random.Random(42)
    root = Path(out)
    root.mkdir(parents=True, exist_ok=True)
    start = date(2026, 12, 1)
    for k in range(7):
        day = start + timedelta(days=k)
        if day == date(2026, 12, 5):
            continue  # partner never delivered this day
        rows = day_rows(rng, day, rng.randint(60, 90))
        header = list(HEADER)
        if day == date(2026, 12, 6):
            rows[3][4] = "two"                      # bad qty
            rows[7][1] = "2026-12-05T23:10:00"      # belongs to another day
            rows[11][0] = rows[10][0]                # duplicate order id
            rows[15][6] = "99999"                    # discount bigger than the line
            rows[20][7] = "lost"                     # unknown status
        if day == date(2026, 12, 7):
            header[5] = "price"                      # partner renamed a column
        with open(root / f"orders_{day.isoformat()}.csv", "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(header)
            w.writerows(rows)
    print(f"wrote drops to {root}/")


if __name__ == "__main__":
    main(*sys.argv[1:])
