from datetime import date
from decimal import Decimal

import pytest

from etlflow import core
from conftest import good_rows, write_day

D = date(2026, 12, 3)


def batch_for(drops, rows, header=None, day=D):
    p = write_day(drops, day, rows, header)
    return core.parse_and_validate(day, p.read_bytes())


def test_date_range_inclusive_and_rejects_reversed():
    assert core.date_range(date(2026, 12, 1), date(2026, 12, 3)) == [date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)]
    with pytest.raises(ValueError):
        core.date_range(date(2026, 12, 3), date(2026, 12, 1))


def test_missing_file_raises_missing_partition(drops):
    with pytest.raises(core.MissingPartition):
        core.FolderSource(drops).read_bytes(D)


def test_missing_required_column_is_a_schema_error(drops):
    header = ["order_id", "order_ts", "customer_id", "sku", "qty", "price", "discount", "status"]
    with pytest.raises(core.SchemaError, match="unit_price"):
        batch_for(drops, good_rows(D, 2), header)


def test_bad_rows_are_rejected_with_reasons(drops):
    rows = good_rows(D, 3) + [
        ["O0", f"{D}T11:00:00", "C9", "mug", "1", "10", "0", "placed"],          # duplicate id
        ["O7", "2026-12-02T11:00:00", "C9", "mug", "1", "10", "0", "placed"],    # wrong day
        ["O8", f"{D}T11:00:00", "C9", "mug", "x", "10", "0", "placed"],          # bad qty
        ["O9", f"{D}T11:00:00", "C9", "mug", "1", "10", "50", "placed"],         # discount too big
        ["O10", f"{D}T11:00:00", "C9", "mug", "1", "10", "0", "lost"],           # unknown status
    ]
    b = batch_for(drops, rows)
    assert b.rows_in == 8 and len(b.rows) == 3
    reasons = [r.reason for r in b.rejects]
    assert reasons[0] == "duplicate order_id in file"
    assert "outside the 2026-12-03 partition" in reasons[1]
    assert reasons[2].startswith("bad qty")
    assert reasons[3] == "discount is larger than the line value"
    assert reasons[4].startswith("unknown status")
    assert [r.line for r in b.rejects] == [5, 6, 7, 8, 9]


def test_transform_computes_net_gst_and_normalises_status(drops):
    rows = [["A1", f"{D}T09:00:00", "C1", "tea-500g", "3", "240.00", "20", "Completed"],
            ["A2", f"{D}T09:30:00", "C2", "mug-std", "1", "199", "0", "canceled"]]
    out = core.transform(batch_for(drops, rows))
    a1, a2 = out
    assert a1["sku"] == "TEA-500G" and a1["gross"] == "720.00" and a1["net"] == "700.00"
    assert Decimal(a1["gst"]) == Decimal("126.00")
    assert a1["status"] == "delivered" and a1["counts_as_revenue"] == 1
    assert a2["status"] == "cancelled" and a2["counts_as_revenue"] == 0


def test_load_replaces_partition_so_reruns_never_double(drops, tmp_path):
    con = core.connect(tmp_path / "o.db")
    b = batch_for(drops, good_rows(D, 4))
    core.load_partition(con, b, core.transform(b))
    core.load_partition(con, b, core.transform(b))
    assert con.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 4
    b2 = batch_for(drops, good_rows(D, 2))
    core.load_partition(con, b2, core.transform(b2))
    assert con.execute("SELECT COUNT(*) FROM orders WHERE business_date=?", (D.isoformat(),)).fetchone()[0] == 2


def test_manifest_detects_unchanged_and_changed_files(drops, tmp_path):
    con = core.connect(tmp_path / "o.db")
    b = batch_for(drops, good_rows(D, 3))
    assert not core.already_loaded(con, D, b.sha256)
    core.record_run(con, D, "success", sha256=b.sha256, rows_in=3, rows_loaded=3)
    assert core.already_loaded(con, D, b.sha256)
    assert not core.already_loaded(con, D, "different-hash")
    core.record_run(con, D, "failed", sha256="x", message="boom")
    # the latest *successful* run still decides
    assert core.already_loaded(con, D, b.sha256)


def test_status_table_shows_latest_run_per_day(tmp_path):
    con = core.connect(tmp_path / "o.db")
    core.record_run(con, date(2026, 12, 1), "failed", message="first try")
    core.record_run(con, date(2026, 12, 1), "success", rows_in=5, rows_loaded=5)
    core.record_run(con, date(2026, 12, 2), "missing", message="no file")
    rows = core.status_table(con)
    assert [(r["business_date"], r["status"]) for r in rows] == [("2026-12-01", "success"), ("2026-12-02", "missing")]
    assert core.status_table(con, [date(2026, 12, 2)])[0]["status"] == "missing"
