# etlflow

A daily ETL for a very common feed: a partner (marketplace, 3PL or payment gateway) drops one orders CSV per business day into a folder or SFTP share, and someone has to load it into a database every morning. Files arrive late, go missing, get re-sent with corrections, and sometimes change their columns without warning.

`etlflow` loads those drops with [Prefect](https://www.prefect.io/) for orchestration. It retries flaky reads, keeps bad rows as rejects with a reason instead of failing the day, makes every re-run safe, and backfills any date range from one command.

> Open-source demo project. The data in `examples/` is synthetic.

## What it does

| Problem | How etlflow handles it |
|---|---|
| The SFTP or network read fails now and then | `extract` is a Prefect task with 3 retries. Only transient errors are retried; a missing file or a broken header is not. |
| A day's file never arrives | The day is marked `missing` in the run log, and the backfill carries on with the next day. |
| A few rows are bad (wrong qty, duplicate ID, timestamp from another day, discount larger than the line, unknown status) | The rows are stored in a `rejects` table with the CSV line number and a reason. The rest of the day loads. |
| Half the file is bad | If more than 20% of rows are rejected, the day is held back and marked `failed`, so you don't publish wrong numbers. |
| The partner renames a column | Schema check fails the day with a clear message (`missing columns unit_price`). |
| Someone re-runs yesterday, or the partner re-sends a corrected file | Loads replace the whole partition in one transaction. An unchanged file (same SHA-256) is skipped; a changed file is reloaded. `--force` reloads anyway. |
| You need last month loaded | `etlflow backfill --start ... --end ...` runs each day in order, and one bad day never stops the rest. |

Cleaned rows get gross, discount, net and 18% GST amounts (computed with `Decimal`), a normalised status (`Completed` becomes `delivered`, `canceled` becomes `cancelled`) and a `counts_as_revenue` flag.

## Quick start

```bash
pip install -e ".[dev]"
python examples/make_data.py drops          # a synthetic week, with one missing day and two problem days
etlflow backfill --db orders.db --src drops --start 2026-12-01 --end 2026-12-07 --retry-delay 0
```

```
2026-12-01  success  loaded=80 rejected=0
2026-12-02  success  loaded=87 rejected=0
2026-12-03  success  loaded=74 rejected=0
2026-12-04  success  loaded=83 rejected=0
2026-12-05  missing  no file for 2026-12-05: orders_2026-12-05.csv
2026-12-06  success  loaded=84 rejected=5
2026-12-07  failed   2026-12-07: missing columns unit_price

7 day(s): 5 ok, 2 need attention
```

The exit code is 1 when any day is `missing` or `failed`, so a scheduler or CI job can alert on it. Run the same backfill again and every loaded day shows `skipped`, because the files did not change.

Other commands:

```bash
etlflow run --date 2026-12-06 --db orders.db --src drops    # one day
etlflow status --db orders.db                              # latest run per day
```

Prefect starts a temporary local API for each command, so no server is needed. To schedule it, serve `daily_flow` as a Prefect deployment or call `etlflow run` from cron. Set `PREFECT_SERVER_ANALYTICS_ENABLED=false` to turn off Prefect's telemetry.

## Tables

- `orders`: one row per order, primary key `(business_date, order_id)`
- `rejects`: `business_date`, CSV `line`, `order_id`, `reason`
- `etl_runs`: every attempt with status (`success`, `skipped`, `missing`, `failed`), file hash, row counts and message

## Design choices

- **Plain-Python core, thin Prefect layer.** `core.py` has no Prefect import, so parsing, validation, transforms and loads are unit-tested directly. `flows.py` only wires them into tasks and flows.
- **Idempotency in the database, not in Prefect's cache.** The run manifest stores the SHA-256 of each loaded file. That survives restarts and behaves the same from the CLI, a deployment or a test.
- **Partition replace instead of upsert.** Deleting and re-inserting the whole day in one transaction also removes orders the partner dropped from a corrected file, which an upsert would leave behind.
- **Retry only what can recover.** A `retry_condition_fn` stops retries for `MissingPartition` and `SchemaError`, so a missing file fails fast instead of waiting through every retry.
- **Reject threshold.** A small number of bad rows is normal. A large share usually means a broken export, so the whole day is held back.
- **Pluggable source.** Anything with `read_bytes(day)` works (folder, SFTP, S3). The tests use a flaky source that fails twice before succeeding.

## Tests

```bash
pytest -q     # 14 tests
```

Core tests cover date ranges, schema errors, each reject reason with line numbers, money and GST maths, status normalisation, partition replace, the run manifest and the status view. Flow tests run under `prefect_test_harness` and cover load, skip and force, a backfill with missing and broken days, the reject threshold, retries that recover, retries that run out, and the CLI exit code.

## License

MIT
