# airflow-cosmos

Runs a daily Airflow 3 DAG over the simulated days of a web shop's clickstream. Each run
lands the day's event file, audits it, publishes it, and then builds a small dbt v2 project on
DuckDB as of that day, rendered by Astronomer Cosmos in watcher mode. Airflow runs as
`airflow standalone` on the machine itself, with no Docker. The files come from
[clickstream-gen](https://github.com/jjabuk/clickstream-gen).

Read the notebook without running anything:
[A backfill, a broken delivery, and its recovery](https://jjabuk.github.io/airflow-cosmos/01_backfill_and_recovery.html),
run and exported to HTML by `make export`.

```bash
make setup         # Airflow, Cosmos, dbt v2, DuckDB, marimo and polars into .venv
make libduckdb     # Linux only: DuckDB 2.0.0 for dbt (macOS: brew install duckdb)
make check         # no Airflow server: DuckDB versions, ruff, dbt lint, pytest
make up            # airflow standalone in the background: http://127.0.0.1:8098, no login
make nb            # the notebook: every step, each claim an assert
make down          # stop Airflow
```

## The DAG

```
land_day >> audit_day >> publish_day >> dbt (Cosmos task group, watcher mode)
```

- **land_day** asks clickstream-gen for the day's event file and writes it to `data/landing/`.
- **audit_day** checks the file. A file cut short, sent twice, or with an event type it does
  not know fails here, and stays in `landing/`.
- **publish_day** moves the file to `data/clickstream/dt=<day>/`, where dbt reads it. It waits
  for the day before it to have been published (`depends_on_past`).
- **dbt** builds `stg_clickstream__events`, the incremental `fct_page_views` and
  `fct_traffic_daily`, with their tests, as of the run's day. Cosmos gives each model and test
  a task. One producer task runs `dbt build` once, and the other tasks follow their node's
  result.

The Variable `broken_deliveries` (`{"2026-01-27": "truncated"}`) makes the source break a
day's delivery on its first try. Running the day again is the source sending the file again.

## The notebook

**`01_backfill_and_recovery.py`** replays four days with a backfill and breaks the third.
- Unpausing the DAG makes no run for the wall-clock day.
- The broken day fails its audit. The next day passes its own audit, then waits at
  `publish_day`.
- The recovery clears the broken day and sends the waiting run back to the queue.
- The warehouse then equals, row for row, one `dbt build` outside Airflow.
- The task logs show a single dbt process per day.
- The deadline alerts fire for days that waited in the backfill's queue, although their own
  runs were quick.

The exercise runs the freshness test on the simulated clock, and its answer is in
`notebooks/solutions/`.

## Choices worth knowing

- **`airflow standalone`, no Docker.** One environment holds Airflow 3.4.1, Cosmos 1.16.0
  and dbt 2.0.20. The scheduler, API server, DAG processor and triggerer run as local
  processes, with the LocalExecutor and a SQLite metadata database in `.airflow/`. Importing
  `airflow_cosmos` points `AIRFLOW_HOME` there, so nothing touches `~/airflow`.
- **The DAG has an `end_date`.** The shop's days are January and February 2026. Without an end
  date, unpausing a daily DAG makes a run for the wall clock's latest day. With one, there is
  nothing to run, and a backfill replays the history.
- **The gate is on `publish_day`, not `land_day`.** `depends_on_past` looks at the same task of
  the previous run, and a broken day's `land_day` succeeds; its audit is what fails. With the
  gate on `land_day`, the next day was published and built. The incremental model, which takes
  what arrived after its newest arrival day, would then never read the broken day once fixed.
- **A broken day in a backfill deadlocks it.** The backfill runs one day at a time. After the
  broken day is cleared, the next day's run still holds that place, waiting for it. Sending
  that run back to the queue (`state: queued` over the REST API) lets the scheduler start the
  oldest queued run first.
- **Watcher mode.** DuckDB has one writer per file. A dbt process per task (Cosmos's default)
  would fight over it. A single `bash` task with `dbt build` would hide which model failed.
- **Two clocks.** Freshness is measured on the simulated clock: the dbt test `fresh_as_of`
  compares the newest traffic day with `as_of`. Speed is measured on the wall clock: a
  `DeadlineAlert` two minutes after a run is queued writes `data/alerts.jsonl`. A backfill
  queues every run at once, so there that deadline measures the queue.
- **dbt and Python run the same DuckDB, 2.0.0, and `make check` checks it.** It works as in
  [dbt-automation](https://github.com/jjabuk/dbt-automation): Homebrew's `duckdb` on macOS,
  `make libduckdb` on Linux.

## Running it locally

- **Port 8098** for the API server and UI, on localhost only. 8099 and 8100 are the log
  servers. trino-on-iceberg uses 8080 and 8095, so both can run side by side.
- **A day takes about 45 seconds** of Airflow tasks, and the notebook about five minutes.
  Each notebook run starts from nothing: it deletes the DAG's runs, its Variable, its logs and
  `data/`.
- The GitHub workflow runs only on demand (Actions → check → Run workflow).

`make clean` stops Airflow and deletes `.airflow/`, the data and dbt's target.

## Layout

```
dags/                 clickstream_daily.py
dbt/                  staging, two marts with contracts, the fresh_as_of test, profiles.yml
src/airflow_cosmos/   landing (land, audit, publish), local (standalone, REST, CLI, logs),
                      alerts (the deadline callback), settings, the versions check
notebooks/            a marimo notebook, a plain .py file; solutions/ answers the exercise
docs/                 the notebook run and exported to HTML (make export), served by GitHub Pages
tests/                the DAG's shape, and the audit against each broken delivery
scripts/              install_libduckdb.sh (make libduckdb)
.github/workflows/    make libduckdb check, then make notebooks
```
