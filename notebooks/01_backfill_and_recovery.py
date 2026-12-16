import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # A backfill, a broken delivery, and its recovery

    *airflow-cosmos · Airflow 3, Cosmos, dbt v2, DuckDB, polars*

    The DAG `clickstream_daily` handles one simulated day of the shop: it lands the day's
    event file, audits it, publishes it, and builds dbt as of that day, with Cosmos in watcher
    mode. This notebook replays four days with a backfill on the local `airflow standalone`,
    breaks the third day's delivery, and brings the history back. Each claim is an `assert`.

    **What it shows**

    1. **Only the simulated days:** unpausing the DAG makes no run for the wall-clock day.
    2. **A broken delivery stops the history:** the day after it waits at `publish_day`.
    3. **The recovery:** clear the broken day, and send the waiting day back to the queue.
    4. **One dbt process per day:** the producer runs `dbt build`; the node tasks follow it.
    5. **A deadline on the wall clock:** what it measures in a backfill.

    *Run it yourself:* `make setup`, `make up`, then `make nb`. It takes about five minutes:
    a day is about 45 seconds of Airflow tasks.
    """)


@app.cell
def _():
    import datetime as dt
    import json
    import shutil
    import time

    import duckdb
    import polars as pl

    from airflow_cosmos import local
    from airflow_cosmos.settings import DATA, WAREHOUSE

    local.up()
    local.reset()
    shutil.rmtree(DATA, ignore_errors=True)
    days = [dt.date(2026, 1, 25) + dt.timedelta(days=i) for i in range(4)]
    broken = days[2]
    return DATA, WAREHOUSE, broken, days, duckdb, json, local, pl, time


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · Only the simulated days

    The shop's days are January and February 2026. A daily DAG that is unpaused makes a run
    for the latest interval of the wall clock, which would generate a day of traffic for today
    into the history. The DAG's `end_date` is the last simulated day, so the scheduler has no
    interval to run: after unpausing, there are no runs at all.
    """)


@app.cell
def _(local, time):
    local.unpause()
    time.sleep(15)
    assert local.runs().is_empty()
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · A broken delivery stops the history

    The Variable `broken_deliveries` makes the source cut the third day's file short, on its
    first try. A backfill of the four days runs them one at a time. The broken day fails at
    `audit_day`, so its file is never published. The next day lands and passes its audit, but
    `publish_day` waits for the day before it (`depends_on_past`), and nothing reaches dbt.

    The gate is on `publish_day`, not `land_day`: `depends_on_past` looks at the same task of
    the previous run, and the broken day's `land_day` succeeded. With the gate on `land_day`,
    the next day would be published and built, and the incremental model, which takes what
    arrived after its newest arrival day, would never read the broken day once it is fixed.
    """)


@app.cell
def _(broken, days, local, pl):
    local.break_deliveries({broken: "truncated"})
    local.backfill(days[0], days[-1])

    def _held():
        _runs = local.runs()
        if _runs.filter(pl.col("day") == broken)["state"].to_list() != ["failed"]:
            return None
        _next = local.run_of(days[3])
        _tasks = local.task_states(_next["run_id"]) if _next else {}
        return _tasks if _tasks.get("audit_day") == "success" else None

    next_day_tasks = local.wait(_held, timeout=900)
    _states = local.runs().select("day", "state")
    assert _states["state"].to_list()[:3] == ["success", "success", "failed"]
    _broken_tasks = local.task_states(local.run_of(broken)["run_id"])
    assert _broken_tasks["audit_day"] == "failed"
    assert _broken_tasks["publish_day"] == "upstream_failed"
    assert next_day_tasks["land_day"] == "success"
    assert next_day_tasks["publish_day"] in (None, "scheduled")  # waiting for the day before
    _states
    return


@app.cell
def _(DATA, WAREHOUSE, broken, days, duckdb):
    assert sorted(p.name for p in (DATA / "clickstream").iterdir()) == [f"dt={d}" for d in days[:2]]
    assert (DATA / "landing" / str(broken)).exists()  # the broken file stays in landing/
    with duckdb.connect(str(WAREHOUSE), read_only=True) as _con:
        _arrived = _con.execute(
            "select distinct arrived_on from fct_page_views order by 1"
        ).fetchall()
    assert [r[0] for r in _arrived] == days[:2]
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · The recovery

    Clearing the broken day's tasks is the source sending the file again: the second try of
    `land_day` gets it whole. But the backfill runs one day at a time, and that place is taken:
    the next day's run is active, waiting for the broken one, which waits for the place. Neither
    moves. Sending the waiting run back to the queue frees the place; the scheduler starts the
    oldest queued run first, and the history goes on.
    """)


@app.cell
def _(broken, days, local):
    local.clear(broken)
    local.requeue(days[3])
    recovered = local.wait_for_runs(days, states=("success",), timeout=900)
    assert recovered["state"].to_list() == ["success"] * 4
    recovered.select("day", "state", "queued_at", "start_date", "end_date")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The warehouse now holds the four days, and it is the same, row for row, as one `dbt build`
    outside Airflow from the four published files.
    """)


@app.cell
def _(DATA, WAREHOUSE, days, duckdb, local):
    _reference = DATA / "reference.duckdb"
    _reference.unlink(missing_ok=True)
    _built = local.dbt("build", warehouse=_reference, as_of=days[-1])
    assert _built.returncode == 0, _built.stdout[-2000:]
    _con = duckdb.connect()
    _con.execute(f"attach '{WAREHOUSE}' as airflow (read_only)")
    _con.execute(f"attach '{_reference}' as reference (read_only)")
    for _table in ("fct_page_views", "fct_traffic_daily"):
        for _a, _b in (("airflow", "reference"), ("reference", "airflow")):
            _diff = _con.sql(
                f"select count(*) from (select * from {_a}.{_table} "
                f"except all select * from {_b}.{_table})"
            ).fetchall()[0][0]
            assert _diff == 0, (_table, _a, _diff)
    arrivals = _con.sql(
        "select arrived_on, count(*) as page_views "
        "from airflow.fct_page_views group by 1 order by 1"
    ).pl()
    assert arrivals["arrived_on"].to_list() == days
    arrivals
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4 · One dbt process per day

    Cosmos turns each dbt model and test into a task, so the graph shows which one failed. In
    watcher mode one producer task runs a single `dbt build`, and each node's task follows that
    node's result: DuckDB has one writer per file, and a dbt process per task would fight over
    it. The task logs say so: of all the tasks of a day, only the producer ran a command.
    """)


@app.cell
def _(days, local):
    _run_id = local.run_of(days[0])["run_id"]
    commands = {
        _task: [
            e["event"]
            for e in local.task_log(_run_id, _task)
            if str(e.get("event", "")).startswith("Running command")
        ]
        for _task in local.task_states(_run_id)
        if _task.startswith("dbt.")
    }
    _ran = {t: c for t, c in commands.items() if c}
    assert list(_ran) == ["dbt.dbt_producer_watcher"]
    assert len(_ran["dbt.dbt_producer_watcher"]) == 1
    assert "'build'" in _ran["dbt.dbt_producer_watcher"][0]
    assert len(commands) == 8  # the producer, its done marker, and a run and a test per model
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5 · A deadline on the wall clock

    The simulated days say nothing about whether the pipeline is slow: that is the wall clock's
    question. The DAG has a `DeadlineAlert`: a run that is not done two minutes after it was
    queued calls `airflow_cosmos.alerts.record_missed_deadline`, which writes a line to
    `data/alerts.jsonl`. A backfill queues all its runs at once, so the clock of a later day
    starts long before the day does: such a day is alerted although its own run took well
    under two minutes. In a backfill, this deadline measures the queue.
    """)


@app.cell
def _(DATA, json, local, pl):
    alerts = [json.loads(line) for line in (DATA / "alerts.jsonl").read_text().splitlines()]
    assert alerts
    _runs = local.runs().with_columns(
        took=(pl.col("end_date") - pl.col("start_date")).dt.total_seconds()
    )
    _alerted = _runs.filter(pl.col("run_id").is_in([a["run_id"] for a in alerts]))
    assert _alerted.height > 0
    assert (_alerted["took"] < 120).any()  # alerted, though the run itself was quick
    _alerted.select("day", "state", "took")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Exercise

    The answer, checked by `make notebooks`, is in
    `notebooks/solutions/01_backfill_and_recovery.py`.

    **Freshness on the simulated clock.** The dbt test `fresh_as_of` on
    `fct_traffic_daily.traffic_date` fails when the marts are behind `as_of`. Run it outside
    Airflow (`local.dbt("test", ...)`) as of the last day the backfill built, then as of two
    days later, as if the clock had moved on and no run had. What does each say?
    """)


if __name__ == "__main__":
    app.run()
