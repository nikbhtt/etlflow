"""Flow tests run against Prefect's temporary local API (prefect_test_harness)."""
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pytest

from etlflow import core
from etlflow.cli import main
from etlflow.flows import backfill_flow, daily_flow
from conftest import good_rows, write_day

pytestmark = pytest.mark.usefixtures("prefect_harness")
D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)


def counts(db):
    con = core.connect(db)
    return con.execute("SELECT business_date, COUNT(*) FROM orders GROUP BY 1 ORDER BY 1").fetchall()


def test_daily_flow_loads_then_skips_unchanged_file(drops, tmp_path):
    db = str(tmp_path / "o.db")
    write_day(drops, D1, good_rows(D1, 5))
    first = daily_flow(db, str(drops), D1, retry_delay=0)
    again = daily_flow(db, str(drops), D1, retry_delay=0)
    forced = daily_flow(db, str(drops), D1, force=True, retry_delay=0)
    assert first["status"] == "success" and first["rows_loaded"] == 5
    assert again["status"] == "skipped"
    assert forced["status"] == "success"
    assert counts(db) == [("2026-12-01", 5)]


def test_backfill_keeps_going_past_missing_and_broken_days(drops, tmp_path):
    db = str(tmp_path / "o.db")
    write_day(drops, D1, good_rows(D1, 4))
    header = ["order_id", "order_ts", "customer_id", "sku", "qty", "price", "discount", "status"]
    write_day(drops, D3, good_rows(D3, 4), header)          # D2 missing, D3 broken header
    res = backfill_flow(db, str(drops), D1, D3, retry_delay=0)
    assert [r["status"] for r in res] == ["success", "missing", "failed"]
    assert "missing columns unit_price" in res[2]["message"]
    assert counts(db) == [("2026-12-01", 4)]
    statuses = {r["business_date"]: r["status"] for r in core.status_table(core.connect(db))}
    assert statuses == {"2026-12-01": "success", "2026-12-02": "missing", "2026-12-03": "failed"}


def test_day_with_too_many_rejects_is_held_back(drops, tmp_path):
    db = str(tmp_path / "o.db")
    rows = good_rows(D1, 3) + [[f"X{i}", f"{D1}T10:00:00", "C1", "mug", "0", "10", "0", "placed"] for i in range(3)]
    write_day(drops, D1, rows)
    res = daily_flow(db, str(drops), D1, retry_delay=0)
    assert res["status"] == "failed" and "50%" in res["message"]
    assert counts(db) == []


@dataclass
class FlakySource:
    """Fails with a transient error a set number of times before serving the file."""
    inner: core.FolderSource
    failures: int
    calls: list = field(default_factory=list)

    def path_for(self, day):
        return self.inner.path_for(day)

    def read_bytes(self, day):
        self.calls.append(day)
        if len(self.calls) <= self.failures:
            raise ConnectionError("SFTP connection reset")
        return self.inner.read_bytes(day)


def test_transient_extract_errors_are_retried(drops, tmp_path):
    db = str(tmp_path / "o.db")
    write_day(drops, D1, good_rows(D1, 3))
    src = FlakySource(core.FolderSource(drops), failures=2)
    res = backfill_flow(db, None, D1, D1, retry_delay=0, source=src)
    assert res[0]["status"] == "success" and len(src.calls) == 3


def test_retries_exhausted_marks_day_failed(drops, tmp_path):
    db = str(tmp_path / "o.db")
    write_day(drops, D1, good_rows(D1, 3))
    src = FlakySource(core.FolderSource(drops), failures=10)
    res = backfill_flow(db, None, D1, D1, retry_delay=0, source=src)
    assert res[0]["status"] == "failed" and len(src.calls) == 4  # 1 try + 3 retries
    assert counts(db) == []


def test_cli_backfill_exit_code_and_status(drops, tmp_path, capsys):
    db = str(tmp_path / "o.db")
    write_day(drops, D1, good_rows(D1, 2))
    code = main(["backfill", "--db", db, "--src", str(drops), "--start", "2026-12-01", "--end", "2026-12-02", "--retry-delay", "0"])
    out = capsys.readouterr().out
    assert code == 1 and "2 day(s): 1 ok, 1 need attention" in out
    assert main(["status", "--db", db]) == 0
    assert "2026-12-02  missing" in capsys.readouterr().out
