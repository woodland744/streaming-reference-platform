"""The business dashboard (U12) through Streamlit's AppTest, against built and published runs:
cards equal metrics.py for the same run and filter, JPY shows whole yen only, an empty cohort
shows the empty state, no generation shows nothing, and a publication in the middle of a script
run never changes the run that script run reads."""

import sys
from datetime import date
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from database import migrate
from producer import scenarios
from tests.analytics import compare
from tests.analytics.test_models_vs_oracle import ANALYTICS, build_phase

REPO = Path(__file__).resolve().parents[2]
APP = REPO / "booking-analytics" / "dashboard" / "app.py"
sys.path.insert(0, str(APP.parent))
sys.path.insert(0, str(APP.parents[1]))
import metrics  # noqa: E402
import views  # noqa: E402


@pytest.fixture
def dashboard(db, monkeypatch):
    monkeypatch.setenv("SRP_DBNAME", db.name)
    monkeypatch.setenv("SRP_DASHBOARD_READER_PASSWORD", migrate.role_password("dashboard_reader"))
    monkeypatch.setattr(views, "AFTER_FIRST_QUERY", None)
    views.QUERY_LOG.clear()
    return db


def publish_all(db, name, tmp_path):
    """Build every phase of a scenario, publishing as fixture mode allows; returns the pointer."""
    oracle = scenarios.load_analytics(name, "expected")
    for expected in oracle["phases"]:
        run_id = build_phase(db, name, expected["phase"], tmp_path)
        with db.connect("warehouse_runner") as wh:
            compare.publish_clean(wh, run_id, oracle["mode"])
    with db.connect("warehouse_runner") as wh:
        return compare.pointer(wh)


def app(f=None):
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    if f is not None:
        at.date_input(key="dates").set_value((f.date_from, f.date_to))
        at.multiselect(key="regions").set_value(list(f.regions or ()))
        at.selectbox(key="currency").set_value(f.currency)
        at.run()
    assert not at.exception, at.exception
    return at


def cards(at):
    return {m.label: m.value for m in at.metric}


def expected_cards(db, run_id, f):
    with db.connect("dashboard_reader") as dash:
        v = metrics.metrics(dash, run_id, f, metrics.currencies(dash))
    rate = v["cancellation_rate"]
    return {"Bookings": str(v["bookings"]),
            "Cancellation rate": "—" if rate is None else f"{100 * rate['numerator'] / rate['denominator']:.1f} %",
            "Active booking value": f"{v['display']['active_booking_value']} {f.currency}",
            "Net fee revenue": f"{v['display']['net_fee_revenue']} {f.currency}"}


def filters_for(name, run_id):
    """The scenario's own metric filters of its published phase, or its full span in EUR."""
    phase = next(p for p in scenarios.load_analytics(name, "expected")["phases"] if f"{name}-p{p['phase']}" == run_id)
    if phase["metrics"]:
        return [metrics.Filter.from_oracle(m["filter"]) for m in phase["metrics"]]
    days = sorted(r["date"] for r in phase["mart_booking_daily"] + phase["mart_fee_daily"])
    return [metrics.Filter(date.fromisoformat(days[0]), date.fromisoformat(days[-1]), "EUR")]


@pytest.mark.parametrize("name", ANALYTICS)
def test_cards_equal_the_metric_sql(dashboard, name, tmp_path):
    run_id = publish_all(dashboard, name, tmp_path)
    if run_id is None:   # blocked in every phase (scd-boundary): the dashboard has nothing to show
        assert not app().metric
        return
    for f in filters_for(name, run_id):
        at = app(f)
        assert cards(at) == expected_cards(dashboard, run_id, f), (name, f)
        assert run_id in at.caption[0].value
    assert {r for r, _ in views.QUERY_LOG} == {run_id}


def test_jpy_shows_whole_yen_only(dashboard, tmp_path):
    run_id = publish_all(dashboard, "mixed-currency", tmp_path)
    at = app(metrics.Filter(date(2026, 1, 10), date(2026, 1, 10), "JPY"))
    shown = cards(at)
    assert shown["Active booking value"] == "25000 JPY" and shown["Net fee revenue"] == "1200 JPY"
    rows = at.dataframe[0].value
    assert list(rows["currency"]) == ["JPY"] and list(rows["amount"]) == ["25000"]
    assert all("EUR" not in value for value in shown.values())
    assert run_id == "mixed-currency-p1"


def test_an_empty_cohort_shows_the_empty_state_not_zero_percent(dashboard, tmp_path):
    publish_all(dashboard, "mixed-currency", tmp_path)
    at = app(metrics.Filter(date(2026, 1, 11), date(2026, 1, 11), "EUR"))
    assert cards(at)["Cancellation rate"] == "—" and cards(at)["Bookings"] == "0"
    assert any("no value" in i.value for i in at.info)
    assert all("%" not in m.value for m in at.metric)
    control = app(metrics.Filter(date(2026, 1, 10), date(2026, 1, 10), "EUR"))   # control: a cohort with bookings
    assert cards(control)["Cancellation rate"] == "50.0 %" and not any("no value" in i.value for i in control.info)


def test_no_published_generation_shows_no_cards(dashboard, tmp_path):
    build_phase(dashboard, "fee-reversal", 1, tmp_path)   # built but never published
    at = app()
    assert not at.exception and not at.metric and not at.caption
    assert any("No published generation" in w.value for w in at.warning)


def test_a_publication_during_a_script_run_does_not_change_its_run(dashboard, tmp_path):
    first = publish_all(dashboard, "fee-reversal", tmp_path)
    with dashboard.connect("warehouse_runner") as wh:
        compare.seal(wh, "moved")
    assert compare.dbt("build", dashboard.name, "moved", tmp_path).success
    moved = []

    def publish_moved():
        with dashboard.connect("warehouse_runner") as wh:
            moved.append(wh.execute("SELECT ops.publish('moved', %s)", (first,)).fetchone()[0])

    views.AFTER_FIRST_QUERY = publish_moved
    at = app()
    views.AFTER_FIRST_QUERY = None
    assert moved == [True]                                   # the pointer did move, after the first query
    assert len(views.QUERY_LOG) == 7 and {r for r, _ in views.QUERY_LOG} == {first}
    assert first in at.caption[0].value
    views.QUERY_LOG.clear()
    later = app()                                            # control: the next script run reads the move
    assert "moved" in later.caption[0].value and {r for r, _ in views.QUERY_LOG} == {"moved"}


def test_the_unknown_member_is_labelled_and_selectable(dashboard, tmp_path):
    """Live mode publishes with the unknown region: it is offered as "Unknown", selecting it shows
    exactly the unknown bookings, labelled "Unknown" in the table."""
    run_id = publish_all(dashboard, "unknown-member-live", tmp_path)
    at = app()
    regions = at.multiselect(key="regions")
    assert "Unknown" in regions.options and "unknown" not in regions.options and "north" in regions.options
    at = app(metrics.Filter(date(2026, 12, 1), date(2026, 12, 2), "EUR", ("unknown",)))
    rows = at.dataframe[0].value
    assert sorted(rows["booking_id"]) == ["UN2", "UN3"] and set(rows["property_region"]) == {"Unknown"}
    assert cards(at)["Bookings"] == "2" and run_id == "unknown-member-live-p1"


def test_the_detail_table_is_capped_and_says_so(dashboard, tmp_path, monkeypatch):
    publish_all(dashboard, "unknown-member-live", tmp_path)
    monkeypatch.setattr(metrics, "DETAIL_LIMIT", 4)
    at = app(metrics.Filter(date(2026, 12, 1), date(2026, 12, 2), "EUR"))
    assert len(at.dataframe[0].value) == 4
    assert any(c.value == "Showing 4 of 6 bookings" for c in at.caption)
    monkeypatch.setattr(metrics, "DETAIL_LIMIT", 5000)   # control: under the cap, everything shows
    at = app(metrics.Filter(date(2026, 12, 1), date(2026, 12, 2), "EUR"))
    assert len(at.dataframe[0].value) == 6 and any(c.value == "Showing 6 of 6 bookings" for c in at.caption)


def test_the_dashboard_reconnects_after_its_connection_is_dropped(dashboard, tmp_path):
    """The server drops every dashboard_reader connection, as a PostgreSQL restart does to its
    clients (the test runs in dev, which cannot restart the postgres container); the next script
    run must reconnect and render, not fail on the dead cached connection."""
    publish_all(dashboard, "fee-reversal", tmp_path)
    before = app(metrics.Filter(date(2026, 2, 1), date(2026, 2, 6), "EUR"))
    assert cards(before)["Bookings"] == "1"
    with dashboard.connect() as su:
        dropped = su.execute("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                             "WHERE usename = 'dashboard_reader' AND datname = current_database()").fetchone()[0]
    assert dropped >= 1
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    assert not at.exception, at.exception
    assert at.caption and "fee-reversal-p1" in at.caption[0].value
