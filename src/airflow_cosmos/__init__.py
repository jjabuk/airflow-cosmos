"""Airflow 3 and Cosmos on the shop's clickstream: a daily DAG that lands a day and builds dbt.

Importing the package points Airflow at this repository's home (.airflow/) unless the
environment already names one, so a notebook or a test that imports Airflow after it never
writes to ~/airflow.
"""

import os as _os
import pathlib as _pathlib

_ROOT = _pathlib.Path(__file__).resolve().parents[2]
_os.environ.setdefault("AIRFLOW_HOME", str(_ROOT / ".airflow"))
_os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(_ROOT / "dags"))
_os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
