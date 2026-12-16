"""The audit lets a good delivery through and stops each kind of broken one."""

import datetime as dt

import pytest

from airflow_cosmos import landing

DAY = dt.date(2026, 1, 26)


@pytest.fixture(scope="module")
def published(tmp_path_factory):
    """A data directory with the day before DAY published."""
    data = tmp_path_factory.mktemp("data")
    before = DAY - dt.timedelta(days=1)
    landing.land(before, data)
    landing.audit(before, data)
    landing.publish(before, data)
    return data


def test_a_good_day_is_published(published):
    landing.land(DAY, published)
    report = landing.audit(DAY, published)
    assert report["events"] > 0 and report["unknown_event_types"] == []
    target = landing.publish(DAY, published)
    assert target == landing.published_file(DAY, published) and target.exists()
    assert not (published / "landing" / str(DAY)).exists()


@pytest.mark.parametrize("fault", landing.FAULTS)
def test_a_broken_delivery_fails_the_audit_and_stays_in_landing(published, fault):
    day = DAY + dt.timedelta(days=1)
    landing.land(day, published, fault)
    with pytest.raises(landing.AuditFailed):
        landing.audit(day, published)
    assert landing.landing_file(day, published).exists()
    assert not landing.published_file(day, published).exists()
