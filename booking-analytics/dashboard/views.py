"""Data access of the business dashboard (U12): every number comes from metrics.py (KTD11), as
dashboard_reader, for the run the script read from the pointer at its top.

Results are cached per (connection target, run, filter), so a new published run is never served
another run's numbers. QUERY_LOG records (run_id, metric file) for every query actually run, and
AFTER_FIRST_QUERY, when set (tests only), is called once after the first metric query of each
script run; together they let a test move the pointer in the middle of a script run.
"""

import os
import sys
from collections import deque
from pathlib import Path

import psycopg
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import metrics  # noqa: E402
import status  # noqa: E402

QUERY_LOG = deque(maxlen=1000)   # bounded: the dashboard process runs for days
AFTER_FIRST_QUERY = None
_queries_this_run = {"n": 0}


def target():
    """Where the dashboard reads: host and database from the environment, as dashboard_reader."""
    return os.environ.get("PGHOST", "postgres"), os.environ.get("SRP_DBNAME", "booking")


@st.cache_resource(show_spinner=False)
def _connection(host, dbname):  # one per target; connection() replaces it when it has died
    password = os.environ.get("SRP_DASHBOARD_READER_PASSWORD")
    if not password:
        raise RuntimeError("SRP_DASHBOARD_READER_PASSWORD is not set")
    return psycopg.connect(host=host, dbname=dbname, user="dashboard_reader", password=password, autocommit=True)


def connection():
    """The cached connection, checked before use: a connection the server has dropped (a restart,
    a terminated backend) is replaced instead of failing every later script run."""
    conn = _connection(*target())
    try:
        if conn.closed or conn.broken:
            raise psycopg.OperationalError("connection is closed")
        conn.execute("SELECT 1")
    except psycopg.OperationalError:
        _connection.clear()
        conn = _connection(*target())
    return conn


def start_script_run():
    _queries_this_run["n"] = 0


def _logged_sql(conn, name, run_id, f, **extra):
    rows = metrics.run_sql(conn, name, run_id, f, **extra)
    QUERY_LOG.append((run_id, name))
    _queries_this_run["n"] += 1
    if _queries_this_run["n"] == 1 and AFTER_FIRST_QUERY is not None:
        AFTER_FIRST_QUERY()
    return rows


def published_run():
    """The one read of the pointer per script run, with its status line (status.py, U15)."""
    return status.status(connection())


@st.cache_data(show_spinner=False, ttl=300)
def _currencies(target_key):
    return metrics.currencies(connection())


def currencies():
    return _currencies(target())


@st.cache_data(show_spinner=False, max_entries=64)
def _regions_and_dates(target_key, run_id):
    rows = connection().execute(
        "SELECT region, min(date), max(date) FROM (SELECT region, date FROM published.mart_booking_daily "
        "WHERE run_id = %(r)s UNION ALL SELECT region, date FROM published.mart_fee_daily WHERE run_id = %(r)s) AS d "
        "GROUP BY region ORDER BY region", {"r": run_id}).fetchall()
    if not rows:
        return [], None, None
    return [r[0] for r in rows], min(r[1] for r in rows), max(r[2] for r in rows)


def regions_and_dates(run_id):
    """The run's regions and booking/fee date span, for the filter widgets (not a metric). A
    published generation never changes, so this is cached by run."""
    return _regions_and_dates(target(), run_id)


@st.cache_data(show_spinner=False, max_entries=64)
def _cards(target_key, run_id, f, exponents):
    return metrics.metrics(connection(), run_id, f, dict(exponents), sql=_logged_sql)


# Entries are bounded in number here and in size by the detail row limit (KTD60).
@st.cache_data(show_spinner=False, max_entries=16)
def _series(target_key, run_id, f, row_limit):
    conn = connection()
    return (metrics.trend_booking(conn, run_id, f, sql=_logged_sql), metrics.trend_fee(conn, run_id, f, sql=_logged_sql),
            metrics.detail(conn, run_id, f, sql=_logged_sql, row_limit=row_limit))


def cards(run_id, f, exponents):
    return _cards(target(), run_id, f, tuple(sorted(exponents.items())))


def series(run_id, f):
    return _series(target(), run_id, f, metrics.DETAIL_LIMIT)
