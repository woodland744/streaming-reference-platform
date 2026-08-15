"""Data access of the business dashboard (U12): every number comes from metrics.py (KTD11), as
dashboard_reader, for the run the script read from the pointer at its top.

Results are cached per (connection target, run, filter), so a new published run is never served
another run's numbers. QUERY_LOG records (run_id, metric file) for every query actually run, and
AFTER_FIRST_QUERY, when set (tests only), is called once after the first metric query of each
script run; together they let a test move the pointer in the middle of a script run.
"""

import os
import sys
from pathlib import Path

import psycopg
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import metrics  # noqa: E402

QUERY_LOG = []
AFTER_FIRST_QUERY = None
_queries_this_run = {"n": 0}


def target():
    """Where the dashboard reads: host and database from the environment, as dashboard_reader."""
    return os.environ.get("PGHOST", "postgres"), os.environ.get("SRP_DBNAME", "booking")


@st.cache_resource(show_spinner=False)
def _connection(host, dbname):
    password = os.environ.get("SRP_DASHBOARD_READER_PASSWORD")
    if not password:
        raise RuntimeError("SRP_DASHBOARD_READER_PASSWORD is not set")
    return psycopg.connect(host=host, dbname=dbname, user="dashboard_reader", password=password, autocommit=True)


def connection():
    return _connection(*target())


def start_script_run():
    _queries_this_run["n"] = 0


def _logged_sql(conn, name, run_id, f):
    rows = metrics.run_sql(conn, name, run_id, f)
    QUERY_LOG.append((run_id, name))
    _queries_this_run["n"] += 1
    if _queries_this_run["n"] == 1 and AFTER_FIRST_QUERY is not None:
        AFTER_FIRST_QUERY()
    return rows


def published_run():
    return metrics.published_run(connection())


def currencies():
    return metrics.currencies(connection())


def regions_and_dates(run_id):
    """The run's regions and booking/fee date span, for the filter widgets (not a metric)."""
    conn = connection()
    regions = [r for (r,) in conn.execute(
        "SELECT region FROM published.mart_booking_daily WHERE run_id = %(r)s UNION "
        "SELECT region FROM published.mart_fee_daily WHERE run_id = %(r)s ORDER BY 1", {"r": run_id}).fetchall()]
    first, last = conn.execute(
        "SELECT min(date), max(date) FROM (SELECT date FROM published.mart_booking_daily WHERE run_id = %(r)s "
        "UNION ALL SELECT date FROM published.mart_fee_daily WHERE run_id = %(r)s) AS d", {"r": run_id}).fetchone()
    return regions, first, last


@st.cache_data(show_spinner=False)
def _cards(where, run_id, f, exponents):
    return metrics.metrics(connection(), run_id, f, dict(exponents), sql=_logged_sql)


@st.cache_data(show_spinner=False)
def _series(where, run_id, f):
    conn = connection()
    return (metrics.trend_booking(conn, run_id, f, sql=_logged_sql), metrics.trend_fee(conn, run_id, f, sql=_logged_sql),
            metrics.detail(conn, run_id, f, sql=_logged_sql))


def cards(run_id, f, exponents):
    return _cards(target(), run_id, f, tuple(sorted(exponents.items())))


def series(run_id, f):
    return _series(target(), run_id, f)
