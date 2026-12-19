"""Plain-Python ETL steps. No Prefect imports here, so every step is easy to unit test.

The pipeline handles a common real-world feed: a partner drops one orders CSV per
business day into a folder (``orders_YYYY-MM-DD.csv``). Each file is validated,
cleaned and loaded into SQLite so that re-running any day is safe.
"""
from __future__ import annotations

import csv
import hashlib
import io
import sqlite3
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable, Protocol

REQUIRED_COLUMNS = ("order_id", "order_ts", "customer_id", "sku", "qty", "unit_price", "discount", "status")
VALID_STATUS = {"placed", "shipped", "delivered", "cancelled", "returned"}
STATUS_ALIASES = {"complete": "delivered", "completed": "delivered", "canceled": "cancelled", "dispatched": "shipped"}
FILE_PATTERN = "orders_{d}.csv"


class Source(Protocol):
    """Where a day's raw file comes from. Swappable so tests can simulate an unreliable feed."""

    def path_for(self, day: date) -> Path: ...

    def read_bytes(self, day: date) -> bytes: ...


@dataclass
class FolderSource:
    root: Path

    def path_for(self, day: date) -> Path:
        return Path(self.root) / FILE_PATTERN.format(d=day.isoformat())

    def read_bytes(self, day: date) -> bytes:
        p = self.path_for(day)
        if not p.exists():
            raise MissingPartition(f"no file for {day.isoformat()}: {p.name}")
        return p.read_bytes()


class MissingPartition(FileNotFoundError):
    """The partner has not delivered the file for this day."""


class SchemaError(ValueError):
    """The file is missing required columns, so no row can be trusted."""


@dataclass
class Reject:
    line: int
    order_id: str
    reason: str


@dataclass
class Batch:
    day: date
    sha256: str
    rows: list[dict] = field(default_factory=list)
    rejects: list[Reject] = field(default_factory=list)
    rows_in: int = 0


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError("end date is before start date")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _money(text: str) -> Decimal:
    value = Decimal(text.replace(",", "").strip())
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def parse_and_validate(day: date, data: bytes) -> Batch:
    """Parse one day's CSV. Bad rows are kept as rejects with a reason instead of failing the day."""
    text = data.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    header = [h.strip() for h in (reader.fieldnames or [])]
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise SchemaError(f"{day.isoformat()}: missing columns {', '.join(missing)}")

    batch = Batch(day=day, sha256=sha256_of(data))
    seen: set[str] = set()
    for line_no, raw in enumerate(reader, start=2):
        batch.rows_in += 1
        row = {k.strip(): (v or "").strip() for k, v in raw.items() if k}
        oid = row.get("order_id", "")
        reason = _row_problem(day, row, seen)
        if reason:
            batch.rejects.append(Reject(line_no, oid, reason))
            continue
        seen.add(oid)
        batch.rows.append(row)
    return batch


def _row_problem(day: date, row: dict, seen: set[str]) -> str | None:
    oid = row["order_id"]
    if not oid:
        return "missing order_id"
    if oid in seen:
        return "duplicate order_id in file"
    try:
        ts = datetime.fromisoformat(row["order_ts"].replace("Z", "+00:00"))
    except ValueError:
        return f"bad order_ts {row['order_ts']!r}"
    if ts.date() != day:
        return f"order_ts {ts.date().isoformat()} is outside the {day.isoformat()} partition"
    if not row["customer_id"]:
        return "missing customer_id"
    try:
        qty = int(row["qty"])
    except ValueError:
        return f"bad qty {row['qty']!r}"
    if qty <= 0:
        return "qty must be positive"
    try:
        price = _money(row["unit_price"])
        discount = _money(row["discount"] or "0")
    except InvalidOperation:
        return "bad unit_price or discount"
    if price < 0 or discount < 0:
        return "negative price or discount"
    if discount > price * qty:
        return "discount is larger than the line value"
    status = STATUS_ALIASES.get(row["status"].lower(), row["status"].lower())
    if status not in VALID_STATUS:
        return f"unknown status {row['status']!r}"
    return None


def transform(batch: Batch, gst_rate: Decimal = Decimal("0.18")) -> list[dict]:
    """Clean types, normalise status, and compute gross, net and GST for each valid row."""
    out = []
    for row in batch.rows:
        qty = int(row["qty"])
        price = _money(row["unit_price"])
        discount = _money(row["discount"] or "0")
        gross = (price * qty).quantize(Decimal("0.01"))
        net = gross - discount
        gst = (net * gst_rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        status = STATUS_ALIASES.get(row["status"].lower(), row["status"].lower())
        out.append({
            "order_id": row["order_id"],
            "business_date": batch.day.isoformat(),
            "order_ts": row["order_ts"],
            "customer_id": row["customer_id"],
            "sku": row["sku"].upper(),
            "qty": qty,
            "gross": str(gross),
            "discount": str(discount),
            "net": str(net),
            "gst": str(gst),
            "status": status,
            "counts_as_revenue": 0 if status in {"cancelled", "returned"} else 1,
        })
    return out


SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
  order_id TEXT NOT NULL, business_date TEXT NOT NULL, order_ts TEXT NOT NULL,
  customer_id TEXT NOT NULL, sku TEXT NOT NULL, qty INTEGER NOT NULL,
  gross TEXT NOT NULL, discount TEXT NOT NULL, net TEXT NOT NULL, gst TEXT NOT NULL,
  status TEXT NOT NULL, counts_as_revenue INTEGER NOT NULL,
  PRIMARY KEY (business_date, order_id)
);
CREATE TABLE IF NOT EXISTS rejects (
  business_date TEXT NOT NULL, line INTEGER NOT NULL, order_id TEXT, reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS etl_runs (
  run_id INTEGER PRIMARY KEY AUTOINCREMENT, business_date TEXT NOT NULL, sha256 TEXT,
  status TEXT NOT NULL, rows_in INTEGER, rows_loaded INTEGER, rows_rejected INTEGER,
  message TEXT, finished_at TEXT NOT NULL
);
"""


def connect(db_path: str | Path) -> sqlite3.Connection:
    con = sqlite3.connect(str(db_path))
    con.executescript(SCHEMA)
    return con


def already_loaded(con: sqlite3.Connection, day: date, sha256: str) -> bool:
    """True when the last successful load of this day used exactly the same file."""
    row = con.execute(
        "SELECT sha256 FROM etl_runs WHERE business_date=? AND status='success' ORDER BY run_id DESC LIMIT 1",
        (day.isoformat(),),
    ).fetchone()
    return bool(row and row[0] == sha256)


def load_partition(con: sqlite3.Connection, batch: Batch, rows: list[dict]) -> int:
    """Replace the whole day in one transaction, so a re-run never doubles rows."""
    d = batch.day.isoformat()
    with con:
        con.execute("DELETE FROM orders WHERE business_date=?", (d,))
        con.execute("DELETE FROM rejects WHERE business_date=?", (d,))
        con.executemany(
            "INSERT INTO orders VALUES (:order_id,:business_date,:order_ts,:customer_id,:sku,:qty,"
            ":gross,:discount,:net,:gst,:status,:counts_as_revenue)",
            rows,
        )
        con.executemany(
            "INSERT INTO rejects VALUES (?,?,?,?)",
            [(d, r.line, r.order_id, r.reason) for r in batch.rejects],
        )
    return len(rows)


def record_run(con: sqlite3.Connection, day: date, status: str, *, sha256: str | None = None,
               rows_in: int = 0, rows_loaded: int = 0, rows_rejected: int = 0, message: str = "") -> None:
    with con:
        con.execute(
            "INSERT INTO etl_runs (business_date, sha256, status, rows_in, rows_loaded, rows_rejected, message, finished_at)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (day.isoformat(), sha256, status, rows_in, rows_loaded, rows_rejected, message,
             datetime.now(timezone.utc).isoformat(timespec="seconds")),
        )


def status_table(con: sqlite3.Connection, days: Iterable[date] | None = None) -> list[dict]:
    """Latest run per business date (optionally limited to the given days)."""
    rows = con.execute(
        "SELECT business_date, status, rows_in, rows_loaded, rows_rejected, message FROM etl_runs r "
        "WHERE run_id = (SELECT MAX(run_id) FROM etl_runs WHERE business_date = r.business_date) "
        "ORDER BY business_date"
    ).fetchall()
    wanted = {d.isoformat() for d in days} if days is not None else None
    keys = ("business_date", "status", "rows_in", "rows_loaded", "rows_rejected", "message")
    return [dict(zip(keys, r)) for r in rows if wanted is None or r[0] in wanted]
