"""The local Airflow: `airflow standalone` in the background, and its CLI from Python.

`make up` starts the standalone (scheduler, API server, DAG processor and triggerer as local
processes, LocalExecutor, a SQLite metadata database in .airflow/) and `make down` stops it.
The notebooks drive it through the `airflow` CLI, as a person would from a terminal, and read
the CLI's JSON output into polars.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time
import urllib.parse
import urllib.request

import polars as pl

from airflow_cosmos.settings import AIRFLOW_HOME, DAGS, PORT, ROOT

DAG_ID = "clickstream_daily"
PID_FILE = AIRFLOW_HOME / "standalone.pid"
LOG_FILE = AIRFLOW_HOME / "standalone.log"
BIN = pathlib.Path(sys.executable).parent


def env(**extra: str) -> dict[str, str]:
    """The environment of every Airflow process here: its home, the DAGs, the port."""
    values = {
        **os.environ,
        "PATH": f"{BIN}{os.pathsep}{os.environ.get('PATH', '')}",
        "AIRFLOW_HOME": str(AIRFLOW_HOME),
        "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        # A new DAG is paused until someone unpauses it: the notebooks do, on purpose.
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "True",
        "AIRFLOW__API__HOST": "127.0.0.1",
        "AIRFLOW__API__PORT": str(PORT),
        "AIRFLOW__API__BASE_URL": f"http://127.0.0.1:{PORT}",
        # The scheduler's and the triggerer's log servers, off Airflow's defaults (8793, 8794).
        "AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT": str(PORT + 1),
        "AIRFLOW__LOGGING__TRIGGER_LOG_SERVER_PORT": str(PORT + 2),
        # Local only: every user is an admin, and the UI asks for no password.
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "True",
        # Pick up a changed DAG file within seconds.
        "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "5",
        "AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC": "1",
        "AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT": "600",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    values.update(extra)
    return values


def airflow(*args: str, check: bool = True) -> str:
    """Run `airflow <args>` against the local home; its stdout."""
    done = subprocess.run(
        [str(BIN / "airflow"), *args], env=env(), cwd=ROOT, capture_output=True, text=True
    )
    if check and done.returncode != 0:
        raise RuntimeError(f"airflow {' '.join(args)} failed:\n{done.stderr[-3000:]}")
    return done.stdout


def _json(*args: str) -> list[dict]:
    out = airflow(*args, "--output", "json")
    start = out.find("[")  # the CLI may log a line or two before the JSON
    return json.loads(out[start:]) if start >= 0 else []


def is_up() -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/api/v2/monitor/health", timeout=2):
            return True
    except OSError:
        return False


def up(timeout: float = 120) -> None:
    """Start the standalone in the background, unless it runs; wait until it answers."""
    if is_up():
        return
    AIRFLOW_HOME.mkdir(exist_ok=True)
    with LOG_FILE.open("ab") as log:
        process = subprocess.Popen(
            [str(BIN / "airflow"), "standalone"],
            env=env(),
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # its own process group, so `down` stops all of it
        )
    PID_FILE.write_text(str(process.pid))
    deadline = time.monotonic() + timeout
    while not is_up():
        if process.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"airflow standalone did not start; see {LOG_FILE}")
        time.sleep(1)


def down() -> None:
    """Stop the standalone that `up` started: its whole process group."""
    if not PID_FILE.exists():
        return
    pid = int(PID_FILE.read_text())
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            break
        for _ in range(20):
            try:
                os.killpg(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.5)
    PID_FILE.unlink(missing_ok=True)


def wait_for_dag(dag_id: str = DAG_ID, timeout: float = 120) -> None:
    """Wait until the DAG processor has parsed the DAG, without import errors."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        errors = _json("dags", "list-import-errors")
        if errors:
            raise RuntimeError(f"DAG import errors: {errors}")
        if any(d["dag_id"] == dag_id for d in _json("dags", "list")):
            return
        time.sleep(2)
    raise TimeoutError(f"{dag_id} was not parsed in {timeout} s")


def reset(dag_id: str = DAG_ID) -> None:
    """Forget every run of the DAG and its Variable; wait until it is parsed again, paused.

    Each notebook starts here, with its own data directory: nothing it asserts depends on what
    ran before.
    """
    airflow("dags", "delete", dag_id, "--yes", check=False)
    airflow("variables", "delete", "broken_deliveries", check=False)
    # A new run of the same day has the same run id, and its log would be appended to the old.
    shutil.rmtree(AIRFLOW_HOME / "logs" / f"dag_id={dag_id}", ignore_errors=True)
    wait_for_dag(dag_id)
    airflow("dags", "pause", dag_id)


def api(method: str, path: str, body: dict | None = None) -> dict:
    """One call to the API server's REST API (/api/v2/...); its JSON answer.

    Every user is an admin here (SIMPLE_AUTH_MANAGER_ALL_ADMINS), so a call needs no token.
    """
    request = urllib.request.Request(
        f"http://127.0.0.1:{PORT}/api/v2/{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read() or b"{}")


_RUNS = {
    "run_id": pl.String,
    "run_type": pl.String,
    "day": pl.Date,
    "state": pl.String,
    "queued_at": pl.Datetime("us", "UTC"),
    "start_date": pl.Datetime("us", "UTC"),
    "end_date": pl.Datetime("us", "UTC"),
}


def runs(dag_id: str = DAG_ID) -> pl.DataFrame:
    """The DAG's runs, by the simulated day they handle: state and wall-clock times."""
    answer = api("GET", f"dags/{dag_id}/dagRuns?limit=100")
    rows = [
        {
            "run_id": r["dag_run_id"],
            "run_type": r["run_type"],
            "day": dt.date.fromisoformat(r["logical_date"][:10]) if r["logical_date"] else None,
            "state": r["state"],
            **{k: _timestamp(r[k]) for k in ("queued_at", "start_date", "end_date")},
        }
        for r in answer["dag_runs"]
    ]
    return pl.DataFrame(rows, schema=_RUNS).sort("day")


def _timestamp(value: str | None) -> dt.datetime | None:
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def run_of(day: dt.date, dag_id: str = DAG_ID) -> dict | None:
    """The run of one simulated day, as a dict, or None."""
    found = runs(dag_id).filter(pl.col("day") == day)
    return found.row(0, named=True) if found.height else None


def task_states(run_id: str, dag_id: str = DAG_ID) -> dict[str, str | None]:
    """{task_id: state} of one run; None for a task that has not been scheduled yet."""
    answer = api("GET", f"dags/{dag_id}/dagRuns/{urllib.parse.quote(run_id)}/taskInstances")
    return {t["task_id"]: t["state"] for t in answer["task_instances"]}


def unpause(dag_id: str = DAG_ID) -> None:
    api("PATCH", f"dags/{dag_id}", {"is_paused": False})


def backfill(first: dt.date, last: dt.date, dag_id: str = DAG_ID) -> int:
    """A backfill of the days first..last, one run at a time; reruns failed days. Its id."""
    answer = api(
        "POST",
        "backfills",
        {
            "dag_id": dag_id,
            "from_date": f"{first}T00:00:00Z",
            "to_date": f"{last}T00:00:00Z",
            "max_active_runs": 1,
            "reprocess_behavior": "failed",
        },
    )
    return answer["id"]


def trigger(day: dt.date, conf: dict | None = None, dag_id: str = DAG_ID) -> str:
    """A manual run of one simulated day; its run id."""
    answer = api(
        "POST",
        f"dags/{dag_id}/dagRuns",
        {
            "dag_run_id": f"manual__{day}",
            "logical_date": f"{day}T00:00:00Z",
            "conf": conf or {},
        },
    )
    return answer["dag_run_id"]


def clear(day: dt.date, dag_id: str = DAG_ID) -> None:
    """Clear every task of a day's run, so the scheduler runs it again (its next try)."""
    run_id = run_of(day, dag_id)["run_id"]
    api(
        "POST",
        f"dags/{dag_id}/clearTaskInstances",
        {"dry_run": False, "dag_run_id": run_id, "only_failed": False, "reset_dag_runs": True},
    )


def requeue(day: dt.date, dag_id: str = DAG_ID) -> None:
    """Send a day's run back to the queue: it gives up its place among the active runs."""
    run_id = run_of(day, dag_id)["run_id"]
    api("PATCH", f"dags/{dag_id}/dagRuns/{urllib.parse.quote(run_id)}", {"state": "queued"})


def break_deliveries(faults: dict[dt.date, str]) -> None:
    """Make the source break the delivery of these days (first try only): a Variable."""
    value = json.dumps({str(day): fault for day, fault in faults.items()})
    airflow("variables", "set", "broken_deliveries", value)


def wait_for_runs(days: list[dt.date], states=("success", "failed"), timeout: float = 900):
    """Wait until the runs of `days` have all reached one of `states`; the runs."""

    def reached():
        current = runs().filter(pl.col("day").is_in(days))
        done = current.filter(pl.col("state").is_in(list(states)))
        return current if done.height == len(days) else None

    return wait(reached, timeout=timeout)


def task_log(run_id: str, task_id: str, try_number: int = 1, dag_id: str = DAG_ID) -> list[dict]:
    """The events of one task's log, as Airflow wrote them (one JSON object per line); none if
    the task has no log."""
    path = (
        AIRFLOW_HOME
        / "logs"
        / f"dag_id={dag_id}"
        / f"run_id={run_id}"
        / f"task_id={task_id}"
        / f"attempt={try_number}.log"
    )
    if not path.exists():  # a task that ran nowhere, such as the watcher's "done" marker
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.startswith("{")]


def wait(until, timeout: float = 600, every: float = 3):
    """Poll `until()` until it returns something other than None or False; return that."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = until()
        if value is not None and value is not False:
            return value
        time.sleep(every)
    raise TimeoutError(f"gave up after {timeout} s")


def dbt(*args: str, warehouse: pathlib.Path, **variables: object) -> subprocess.CompletedProcess:
    """`dbt <args>` outside Airflow, on a warehouse of its own; never raises on failure."""
    from airflow_cosmos.settings import DATA, DBT_PROJECT

    variables = {"data_dir": str(DATA), **variables}
    return subprocess.run(
        [
            str(BIN / "dbt"),
            *args,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROJECT),
            "--vars",
            json.dumps({k: str(v) for k, v in variables.items()}),
        ],
        env=env(AIRFLOW_COSMOS_WAREHOUSE=str(warehouse)),
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
