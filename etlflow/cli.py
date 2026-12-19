"""Command line: etlflow run | backfill | status."""
from __future__ import annotations

import argparse
import sys
from datetime import date


def _day(s: str) -> date:
    return date.fromisoformat(s)


def _print_results(results: list[dict]) -> int:
    width = max(len(r["status"]) for r in results) if results else 7
    for r in results:
        extra = f"loaded={r.get('rows_loaded', 0)} rejected={r.get('rows_rejected', 0)}" if r["status"] == "success" else r.get("message", "")
        print(f"{r['day']}  {r['status']:<{width}}  {extra}")
    bad = [r for r in results if r["status"] in {"failed", "missing"}]
    print(f"\n{len(results)} day(s): {len(results) - len(bad)} ok, {len(bad)} need attention")
    return 1 if bad else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="etlflow", description="Daily orders CSV ETL with retries, idempotent loads and backfills")
    sub = p.add_subparsers(dest="cmd", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", default="orders.db", help="SQLite database path")
    common.add_argument("--src", default="drops", help="folder with orders_YYYY-MM-DD.csv files")
    common.add_argument("--force", action="store_true", help="reload even if the file is unchanged")
    common.add_argument("--retry-delay", type=float, default=None, help="seconds between extract retries")

    r = sub.add_parser("run", parents=[common], help="load one business day")
    r.add_argument("--date", type=_day, required=True)
    b = sub.add_parser("backfill", parents=[common], help="load a range of days")
    b.add_argument("--start", type=_day, required=True)
    b.add_argument("--end", type=_day, required=True)
    s = sub.add_parser("status", help="show the latest run per day")
    s.add_argument("--db", default="orders.db")

    a = p.parse_args(argv)
    if a.cmd == "status":
        from .core import connect, status_table
        con = connect(a.db)
        for row in status_table(con):
            print(f"{row['business_date']}  {row['status']:<8} in={row['rows_in']} loaded={row['rows_loaded']} rejected={row['rows_rejected']}  {row['message'] or ''}")
        return 0

    from .flows import backfill_flow, daily_flow
    if a.cmd == "run":
        return _print_results([daily_flow(a.db, a.src, a.date, a.force, a.retry_delay)])
    return _print_results(backfill_flow(a.db, a.src, a.start, a.end, a.force, a.retry_delay))


if __name__ == "__main__":
    sys.exit(main())
