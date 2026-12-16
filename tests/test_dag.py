"""The DAG parses, and has the properties the notebook relies on."""

import datetime as dt

import pytest

import airflow_cosmos  # noqa: F401  (points Airflow at .airflow/ before it is imported)
from airflow_cosmos.settings import DAGS, FIRST_DAY, LAST_DAY


@pytest.fixture(scope="module")
def dag():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(str(DAGS))
    assert bag.import_errors == {}
    return bag.get_dag("clickstream_daily")


def test_the_dag_covers_the_simulated_days_only(dag):
    assert dag.start_date.date() == FIRST_DAY and dag.end_date.date() == LAST_DAY
    assert dag.catchup is False and dag.max_active_runs == 1


def test_only_publish_day_waits_for_the_day_before(dag):
    assert {t.task_id for t in dag.tasks if t.depends_on_past} == {"publish_day"}


def test_cosmos_renders_one_producer_and_a_task_per_dbt_node(dag):
    ids = {t.task_id for t in dag.tasks}
    assert "dbt.dbt_producer_watcher" in ids
    for model in ("stg_clickstream__events", "fct_page_views", "fct_traffic_daily"):
        assert f"dbt.{model}.run" in ids and f"dbt.{model}.test" in ids
    assert "dbt.dbt_producer_watcher" in dag.get_task("publish_day").downstream_task_ids


def test_a_run_has_a_deadline_on_the_wall_clock(dag):
    alerts = dag.deadline if isinstance(dag.deadline, list) else [dag.deadline]
    assert [a.interval for a in alerts] == [dt.timedelta(seconds=120)]
