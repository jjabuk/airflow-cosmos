"""What a missed deadline does: one JSON line in data/alerts.jsonl.

A real pipeline would page someone or post to a channel. Here the line is the evidence, and a
notebook reads it back. Airflow imports this function by its path and calls it, in a process of
its own, with the run's context.
"""

import datetime as dt
import json

from airflow_cosmos.settings import DATA


def record_missed_deadline(context: dict | None = None, **kwargs: object) -> None:
    context = context or {}
    dag_run = context.get("dag_run") or {}
    if not isinstance(dag_run, dict):
        dag_run = {k: getattr(dag_run, k, None) for k in ("dag_id", "run_id", "logical_date")}
    deadline = context.get("deadline")
    line = {
        "alert": kwargs.get("alert", "deadline missed"),
        "dag_id": dag_run.get("dag_id"),
        "run_id": dag_run.get("run_id") or dag_run.get("dag_run_id"),
        "logical_date": str(dag_run.get("logical_date")),
        "deadline": str(deadline.get("deadline_time") if isinstance(deadline, dict) else deadline),
        "recorded_at": dt.datetime.now(dt.UTC).isoformat(),
        "dag_run": {k: str(v) for k, v in dag_run.items()},
    }
    DATA.mkdir(parents=True, exist_ok=True)
    with (DATA / "alerts.jsonl").open("a") as out:
        out.write(json.dumps(line) + "\n")
