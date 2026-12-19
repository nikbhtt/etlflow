import csv
from datetime import date
from pathlib import Path

import pytest

HEADER = ["order_id", "order_ts", "customer_id", "sku", "qty", "unit_price", "discount", "status"]


def write_day(folder: Path, day: date, rows: list[list[str]], header: list[str] | None = None) -> Path:
    p = folder / f"orders_{day.isoformat()}.csv"
    with open(p, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header or HEADER)
        w.writerows(rows)
    return p


def good_rows(day: date, n: int = 5) -> list[list[str]]:
    return [[f"O{i}", f"{day.isoformat()}T10:0{i % 10}:00", f"C{i}", "tea-500g", "2", "240.00", "0", "delivered"]
            for i in range(n)]


@pytest.fixture
def drops(tmp_path):
    folder = tmp_path / "drops"
    folder.mkdir()
    return folder


@pytest.fixture(scope="session")
def prefect_harness():
    from prefect.testing.utilities import prefect_test_harness
    with prefect_test_harness():
        yield
