"""Metric SQL (U11, KTD11) against the hand-written oracle: every analytics scenario is built and
published phase by phase as fixture mode allows, and every expected metric (single and multi-day
ranges, region subsets, currencies, empty cohorts) is computed by metrics.py as dashboard_reader
on the published generation. A run that was never published returns nothing."""

import json
import os
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from producer import scenarios
from tests.analytics import compare
from tests.analytics.test_models_vs_oracle import ANALYTICS, build_phase

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "booking-analytics"))
import metrics  # noqa: E402

REPORT_DIR = os.environ.get("SRP_M5_METRICS_DIR")  # set by `make metrics-oracle` to keep the evidence


def pointer(conn):
    return conn.execute("SELECT run_id FROM ops.published_pointer").fetchone()[0]


@pytest.mark.parametrize("name", ANALYTICS)
def test_every_expected_metric_matches_the_oracle(db, name, tmp_path):
    report = []
    for expected in scenarios.load_analytics(name, "expected")["phases"]:
        run_id = build_phase(db, name, expected["phase"], tmp_path)
        with db.connect("warehouse_runner") as wh:
            published = compare.publish_clean(wh, run_id)
            current = pointer(wh)
        want_pointer = None if expected["published_phase"] is None else f"{name}-p{expected['published_phase']}"
        assert (published, current) == (expected["publication"] == "published", want_pointer)
        with db.connect("dashboard_reader") as dash:
            assert (metrics.published_run(dash) or {}).get("run_id") == current
            exponents = metrics.currencies(dash)
            got = [metrics.metrics(dash, current, metrics.Filter.from_oracle(m["filter"]), exponents)
                   for m in expected["metrics"]]
        report.append({"phase": expected["phase"], "published_run": current, "metrics": got,
                       "matches": got == expected["metrics"]})
        assert got == expected["metrics"]
    if REPORT_DIR:
        Path(REPORT_DIR).mkdir(parents=True, exist_ok=True)
        (Path(REPORT_DIR) / f"{name}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")


def test_a_run_that_was_never_published_returns_nothing(db, tmp_path):
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    f = metrics.Filter(date(2026, 2, 1), date(2026, 2, 6), "EUR")

    def everything(dash):
        exponents = metrics.currencies(dash)
        return (metrics.metrics(dash, run_id, f, exponents), metrics.trend_booking(dash, run_id, f),
                metrics.trend_fee(dash, run_id, f), metrics.detail(dash, run_id, f))

    with db.connect("dashboard_reader") as dash:
        values, trend_b, trend_f, rows = everything(dash)
        assert metrics.published_run(dash) is None
    assert (values["bookings"], values["cancellation_rate"], values["active_booking_value_minor"],
            values["net_fee_revenue_minor"], trend_b, trend_f, rows) == (0, None, 0, 0, [], [], [])
    with db.connect("warehouse_runner") as wh:
        assert compare.publish_clean(wh, run_id)
    with db.connect("dashboard_reader") as dash:  # control: the same run, once published
        values, trend_b, trend_f, rows = everything(dash)
    assert (values["bookings"], values["net_fee_revenue_minor"], len(trend_b), len(trend_f), len(rows)) == (1, 0, 1, 4, 1)


def test_a_multi_region_rate_is_the_ratio_of_sums(db, tmp_path):
    """North 1/1 cancelled, south 0/3: both together are 1/4, not the mean of 1 and 0."""
    run_id = build_phase(db, "cancellation-cohorts", 1, tmp_path)
    with db.connect("warehouse_runner") as wh:
        assert compare.publish_clean(wh, run_id)
    day = date(2026, 11, 2)
    with db.connect("dashboard_reader") as dash:
        rate = {regions: metrics.run_sql(dash, "cancellation_rate", run_id, metrics.Filter(day, day, "EUR", regions))[0]
                for regions in (("north",), ("south",), ("north", "south"))}
    assert (rate[("north",)]["rate"], rate[("south",)]["rate"]) == (1, 0)
    assert (rate[("north", "south")]["numerator"], rate[("north", "south")]["denominator"]) == (1, 4)
    assert rate[("north", "south")]["rate"] == Decimal("0.25")
    assert rate[("north", "south")]["rate"] != (rate[("north",)]["rate"] + rate[("south",)]["rate"]) / 2


def test_the_dashboard_role_reads_published_views_only(db, tmp_path):
    run_id = build_phase(db, "mixed-currency", 1, tmp_path)
    with db.connect("warehouse_runner") as wh:
        assert compare.publish_clean(wh, run_id)
    with db.connect("dashboard_reader") as dash:
        assert dash.execute("SELECT count(*) FROM published.mart_booking_daily").fetchone()[0] == 3
        for table in ("wh.mart_booking_daily", "wh.fct_booking", "ops.run", "source.fee_entry", "ingest.ledger"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with dash.transaction():
                    dash.execute(f"SELECT 1 FROM {table} LIMIT 1")


def test_metric_sql_is_read_from_the_files_unchanged():
    """KTD11: one definition per metric, the file metrics.py runs, with the filter applied the same way."""
    names = sorted(p.stem for p in metrics.SQL.glob("*.sql"))
    assert names == ["active_booking_value", "bookings", "cancellation_rate", "daily_trend_booking",
                     "daily_trend_fee", "detail", "net_fee_revenue"]
    for name in names:
        text = (metrics.SQL / f"{name}.sql").read_text("utf-8")
        assert "%(run_id)s" in text and "%(currency)s" in text and "%(regions)s" in text
        assert "published." in text and " wh." not in text
