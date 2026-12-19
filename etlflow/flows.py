"""Prefect orchestration: tasks with retries, a daily flow and a backfill flow.

Idempotency lives in the database (a run manifest keyed by file hash), not in Prefect's
cache, so it survives restarts and works the same from the CLI, a deployment or a test.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from . import core

DEFAULT_RETRIES = 3
DEFAULT_RETRY_DELAY = 10  # seconds; the CLI and tests can lower it


def _is_transient(task, task_run, state) -> bool:
    """Retry network or disk hiccups, but not a missing file or a broken header."""
    try:
        state.result()
    except (core.MissingPartition, core.SchemaError):
        return False
    except Exception:  # noqa: BLE001 - anything else is worth another try
        return True
    return False


@task(retries=DEFAULT_RETRIES, retry_delay_seconds=DEFAULT_RETRY_DELAY,
      retry_condition_fn=_is_transient, cache_policy=NO_CACHE)
def extract(source: Any, day: date) -> bytes:
    return source.read_bytes(day)


@task(cache_policy=NO_CACHE)
def validate(day: date, data: bytes) -> core.Batch:
    return core.parse_and_validate(day, data)


@task(cache_policy=NO_CACHE)
def transform(batch: core.Batch) -> list[dict]:
    return core.transform(batch)


@task(cache_policy=NO_CACHE)
def load(db_path: str, batch: core.Batch, rows: list[dict]) -> int:
    con = core.connect(db_path)
    try:
        loaded = core.load_partition(con, batch, rows)
        core.record_run(con, batch.day, "success", sha256=batch.sha256, rows_in=batch.rows_in,
                        rows_loaded=loaded, rows_rejected=len(batch.rejects))
        return loaded
    finally:
        con.close()


def _record(db_path: str, day: date, status: str, message: str, sha256: str | None = None) -> None:
    con = core.connect(db_path)
    try:
        core.record_run(con, day, status, sha256=sha256, message=message)
    finally:
        con.close()


def process_day(db_path: str, source: Any, day: date, force: bool = False,
                retry_delay: float | None = None, max_reject_ratio: float = 0.2) -> dict:
    """Run one partition end to end and return a summary dict. Never raises for data problems."""
    log = get_run_logger()
    ext = extract if retry_delay is None else extract.with_options(retry_delay_seconds=retry_delay)
    try:
        data = ext(source, day)
    except core.MissingPartition as exc:
        _record(db_path, day, "missing", str(exc))
        log.warning("%s", exc)
        return {"day": day.isoformat(), "status": "missing", "message": str(exc)}
    except Exception as exc:  # retries exhausted
        _record(db_path, day, "failed", f"extract failed after retries: {exc}")
        return {"day": day.isoformat(), "status": "failed", "message": str(exc)}

    sha = core.sha256_of(data)
    con = core.connect(db_path)
    try:
        if not force and core.already_loaded(con, day, sha):
            log.info("%s unchanged since the last load, skipping", day)
            core.record_run(con, day, "skipped", sha256=sha, message="same file already loaded")
            return {"day": day.isoformat(), "status": "skipped", "message": "same file already loaded"}
    finally:
        con.close()

    try:
        batch = validate(day, data)
    except core.SchemaError as exc:
        _record(db_path, day, "failed", str(exc), sha)
        return {"day": day.isoformat(), "status": "failed", "message": str(exc)}

    ratio = len(batch.rejects) / batch.rows_in if batch.rows_in else 0.0
    if ratio > max_reject_ratio:
        msg = f"{len(batch.rejects)} of {batch.rows_in} rows rejected ({ratio:.0%}), above the {max_reject_ratio:.0%} limit; day not loaded"
        _record(db_path, day, "failed", msg, sha)
        return {"day": day.isoformat(), "status": "failed", "message": msg}

    rows = transform(batch)
    loaded = load(db_path, batch, rows)
    log.info("%s loaded %d rows, %d rejected", day, loaded, len(batch.rejects))
    return {"day": day.isoformat(), "status": "success", "rows_loaded": loaded,
            "rows_rejected": len(batch.rejects), "message": ""}


@flow(name="orders-daily")
def daily_flow(db_path: str, source_dir: str, day: date, force: bool = False,
               retry_delay: float | None = None) -> dict:
    return process_day(db_path, core.FolderSource(Path(source_dir)), day, force, retry_delay)


@flow(name="orders-backfill")
def backfill_flow(db_path: str, source_dir: str | None, start: date, end: date, force: bool = False,
                  retry_delay: float | None = None, source: Any = None) -> list[dict]:
    """Process every day in [start, end] in order. One bad day never stops the others."""
    src = source or core.FolderSource(Path(source_dir or "."))
    return [process_day(db_path, src, d, force, retry_delay) for d in core.date_range(start, end)]
