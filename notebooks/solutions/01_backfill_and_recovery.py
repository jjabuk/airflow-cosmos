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
    # Solution · 01 A backfill, a broken delivery, and its recovery

    **Freshness on the simulated clock.** Run after the notebook: its warehouse holds the days
    2026-01-25..2026-01-28. As of 2026-01-28 the newest traffic day is that day, and the test
    passes. As of 2026-01-30 the marts are two days behind, and it fails, although nothing
    failed in Airflow: no run was made for those days. A failed task says the pipeline broke;
    only a freshness test on the data says the numbers are old.
    """)


@app.cell
def _():
    import datetime as dt

    from airflow_cosmos import local
    from airflow_cosmos.settings import WAREHOUSE

    def freshness(as_of: dt.date):
        return local.dbt(
            "test", "--select", "test_name:fresh_as_of", warehouse=WAREHOUSE, as_of=as_of
        )

    _now = freshness(dt.date(2026, 1, 28))
    assert _now.returncode == 0, _now.stdout[-2000:]
    _later = freshness(dt.date(2026, 1, 30))
    assert _later.returncode != 0
    assert "fresh_as_of" in _later.stdout
    return


if __name__ == "__main__":
    app.run()
