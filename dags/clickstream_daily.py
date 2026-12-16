"""clickstream_daily: one simulated day of the shop, from its delivery to the marts.

    land_day >> audit_day >> publish_day >> dbt (Cosmos, watcher mode)

- land_day asks clickstream-gen for the day's event file and puts it in data/landing/.
- audit_day checks the file; a broken delivery fails here and is never published.
- publish_day moves the file to where dbt reads it, and waits for the day before it to have
  been published (depends_on_past). The incremental model takes what arrived after the newest
  arrival day it has, so a day published after a later one would never be read. The gate is on
  publish_day, not land_day: depends_on_past looks at the same task of the previous run, and a
  broken day's land_day succeeds; it is its audit that fails.
- dbt is the dbt project rendered by Cosmos: one task per model and test, so the graph shows
  which failed. In watcher mode one producer task runs a single `dbt build`, and each node's
  task follows that node's result. DuckDB has one writer per file, and a dbt process per node
  would fight over it.

The days are simulated: January and February 2026, whatever the wall clock says. The DAG's
start_date and end_date are the first and last of them, so the scheduler never makes a run for
a wall-clock day, and a backfill replays the history (notebook 02).

A deadline is on the other clock, the wall clock: a run that is not done some minutes after it
was queued writes an alert (notebook 03).
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
import time

import pendulum
from airflow.sdk import DAG, Param, Variable, task
from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, InvocationMode, LoadMode

from airflow_cosmos import landing
from airflow_cosmos.alerts import record_missed_deadline
from airflow_cosmos.settings import DATA, DBT_PROJECT, FIRST_DAY, LAST_DAY, WAREHOUSE

# How long a run may take, from the moment it was queued, before it counts as late.
DEADLINE = dt.timedelta(seconds=int(os.environ.get("AIRFLOW_COSMOS_DEADLINE_SECONDS", "120")))


def _day(ds: str) -> dt.date:
    return dt.date.fromisoformat(ds)


with DAG(
    dag_id="clickstream_daily",
    description="One simulated day: land, audit, publish, then dbt build as of that day.",
    schedule="@daily",
    start_date=pendulum.datetime(FIRST_DAY.year, FIRST_DAY.month, FIRST_DAY.day, tz="UTC"),
    end_date=pendulum.datetime(LAST_DAY.year, LAST_DAY.month, LAST_DAY.day, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    params={
        # Make land_day take this much longer, to see the deadline go by (notebook 03).
        "delay_seconds": Param(0, type="integer", minimum=0),
    },
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=DEADLINE,
        callback=SyncCallback(record_missed_deadline, kwargs={"alert": "run not done in time"}),
    ),
    tags=["clickstream"],
) as dag:

    @task
    def land_day(ds: str, params: dict, ti=None) -> str:
        # The Variable broken_deliveries ({"2026-01-28": "truncated"}) breaks a day's delivery,
        # on its first try only: running the day again is the source sending it again, fixed.
        broken = Variable.get("broken_deliveries", default={}, deserialize_json=True)
        fault = broken.get(ds) if ti.try_number == 1 else None
        time.sleep(params["delay_seconds"])
        return str(landing.land(_day(ds), DATA, fault))

    @task
    def audit_day(ds: str) -> dict:
        return landing.audit(_day(ds), DATA)

    @task(depends_on_past=True)
    def publish_day(ds: str) -> str:
        return str(landing.publish(_day(ds), DATA))

    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(DBT_PROJECT),
        profile_config=ProfileConfig(
            profile_name="clickstream",
            target_name="dev",
            profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path=shutil.which("dbt") or "dbt",
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_LS),
        operator_args={
            "vars": {"as_of": "{{ ds }}", "data_dir": str(DATA)},
            "env": {"AIRFLOW_COSMOS_WAREHOUSE": str(WAREHOUSE), "PATH": os.environ["PATH"]},
            "append_env": True,
            "install_deps": False,
        },
    )

    land_day() >> audit_day() >> publish_day() >> dbt
