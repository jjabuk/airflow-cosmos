"""The Makefile's steps: python -m airflow_cosmos up | down | versions."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys

import duckdb

from airflow_cosmos import local
from airflow_cosmos.settings import DBT_PROJECT, PORT, ROOT


def dbt_duckdb_version() -> str:
    """The DuckDB that dbt v2 runs: the system libduckdb if there is one, else its own."""
    out = subprocess.run(
        [
            "dbt",
            "show",
            "--inline",
            "select version() as v",
            "--output",
            "json",
            "--quiet",
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROJECT),
            "--target",
            "lint",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        env=local.env(),
    ).stdout
    return json.loads(out[out.index("[") :])[0]["v"].removeprefix("v")


def main() -> None:
    parser = argparse.ArgumentParser(prog="airflow_cosmos")
    sub = parser.add_subparsers(dest="step", required=True)
    sub.add_parser("up", help="start airflow standalone in the background")
    sub.add_parser("down", help="stop it")
    sub.add_parser("versions", help="fail unless dbt and Python run the same DuckDB")
    step = parser.parse_args().step
    if step == "up":
        local.up()
        print(f"Airflow is on http://127.0.0.1:{PORT} (no login); log: {local.LOG_FILE}")
    elif step == "down":
        local.down()
    else:
        in_dbt, in_python = dbt_duckdb_version(), duckdb.__version__
        print(f"DuckDB in dbt: {in_dbt}, in Python: {in_python}")
        sys.exit(0 if in_dbt == in_python else 1)


if __name__ == "__main__":
    main()
