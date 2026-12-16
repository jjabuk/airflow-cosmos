"""Where things are, and which days the shop's history covers.

Everything is under the repository, so nothing touches the user's own Airflow: AIRFLOW_HOME is
.airflow/ (the metadata database, logs, the standalone's password), the data and the warehouse
are in data/. AIRFLOW_COSMOS_DATA moves the data, for the tests.
"""

import datetime as dt
import os
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
DATA = pathlib.Path(os.environ.get("AIRFLOW_COSMOS_DATA", ROOT / "data")).resolve()
WAREHOUSE = DATA / "warehouse.duckdb"
DBT_PROJECT = ROOT / "dbt"
AIRFLOW_HOME = ROOT / ".airflow"
DAGS = ROOT / "dags"
# The API server of `make up`, on localhost only (trino-on-iceberg has 8080 and 8095).
PORT = 8098

# The simulated days: the DAG has runs for these days and no others.
FIRST_DAY = dt.date(2026, 1, 25)
LAST_DAY = dt.date(2026, 2, 7)
