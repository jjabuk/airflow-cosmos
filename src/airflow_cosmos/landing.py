"""A day's delivery of click events: generated, audited, then published, in that order.

`land` asks clickstream-gen for the day's event file and puts it under data/landing/, where
nothing reads it. `audit` checks it against what a good delivery looks like. `publish` moves it
to data/clickstream/dt=<day>/events.jsonl, where dbt's source reads it. A delivery that fails
the audit stays in landing/, and dbt never sees it: write, audit, publish.

A fault (clickstream-gen's `--fault`) breaks a day's file the way a broken delivery would: cut
short (`truncated`), sent twice (`duplicated`) or with an event type a client release renamed
(`bad_event_type`). The audit catches each of the three.
"""

from __future__ import annotations

import datetime as dt
import pathlib
import shutil
import statistics

import polars as pl
from clickstream_gen.config import GeneratorConfig
from clickstream_gen.faults import Fault
from clickstream_gen.files import write_days

EVENT_TYPES = frozenset({"page_view", "add_to_cart"})
FAULTS = [f.value for f in Fault]
# A normal day repeats about 1 % of its events (the same event delivered twice); a file sent
# twice repeats every one of them.
MAX_REPEATED_SHARE = 0.05
# A day with less than half the median volume of the days before it was cut short.
MIN_VOLUME_SHARE = 0.5
# How many published days before it the volume is compared with.
VOLUME_DAYS = 7


class AuditFailed(Exception):
    """A delivery that breaks the contract of a good one: it stays in landing/."""


def landing_file(day: dt.date, data_dir: pathlib.Path) -> pathlib.Path:
    return data_dir / "landing" / str(day) / "clickstream" / f"dt={day}" / "events.jsonl"


def published_file(day: dt.date, data_dir: pathlib.Path) -> pathlib.Path:
    return data_dir / "clickstream" / f"dt={day}" / "events.jsonl"


def land(day: dt.date, data_dir: pathlib.Path, fault: str | None = None) -> pathlib.Path:
    """Write the day's event file under data/landing/<day>/, broken by `fault` if given."""
    target = data_dir / "landing" / str(day)
    shutil.rmtree(target, ignore_errors=True)
    faults = {day: Fault(fault)} if fault else None
    write_days(GeneratorConfig(), day, day, target, faults)
    return landing_file(day, data_dir)


def _events(path: pathlib.Path) -> pl.DataFrame:
    return pl.read_ndjson(path, schema={"event_id": pl.String, "event_type": pl.String})


def _published_volumes(day: dt.date, data_dir: pathlib.Path) -> list[int]:
    volumes = []
    for back in range(1, VOLUME_DAYS + 1):
        path = published_file(day - dt.timedelta(days=back), data_dir)
        if path.exists():
            volumes.append(_events(path).height)
    return volumes


def audit(day: dt.date, data_dir: pathlib.Path) -> dict:
    """Check the landed file of `day`; raise AuditFailed with every problem found.

    Returns what it measured, so the task's log and return value say why a day passed.
    """
    events = _events(landing_file(day, data_dir))
    previous = _published_volumes(day, data_dir)
    report = {
        "events": events.height,
        "unknown_event_types": sorted(set(events["event_type"].unique()) - EVENT_TYPES),
        "repeated_share": round(1 - events["event_id"].n_unique() / max(events.height, 1), 4),
        "median_previous": statistics.median(previous) if previous else None,
    }
    problems = []
    if events.height == 0:
        problems.append("the file is empty")
    if report["unknown_event_types"]:
        problems.append(f"unknown event types {report['unknown_event_types']}")
    if report["repeated_share"] > MAX_REPEATED_SHARE:
        problems.append(f"{report['repeated_share']:.0%} of the event ids repeat")
    if previous and events.height < MIN_VOLUME_SHARE * report["median_previous"]:
        problems.append(
            f"{events.height} events, under half the median of the {len(previous)} days before "
            f"({report['median_previous']:.0f})"
        )
    if problems:
        raise AuditFailed(f"{day}: " + "; ".join(problems))
    return report


def publish(day: dt.date, data_dir: pathlib.Path) -> pathlib.Path:
    """Move the audited file to where dbt reads it, and drop the rest of the landing."""
    target = published_file(day, data_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    landing_file(day, data_dir).replace(target)
    shutil.rmtree(data_dir / "landing" / str(day), ignore_errors=True)
    return target
