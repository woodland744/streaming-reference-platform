"""The publication pointer (KTD10 minimum, KTD59): ops.publish is a compare-and-swap on one row,
only for sealed runs, and the dashboard role reads the pointer and currency views only."""

import psycopg
import pytest

from tests.analytics import compare


def sealed(db, *runs):
    with db.connect("warehouse_runner") as wh:
        for run in runs:
            compare.seal(wh, run)


def test_publish_is_a_compare_and_swap(db):
    sealed(db, "run-1", "run-2", "run-3")
    with db.connect("warehouse_runner") as wh:
        publish = lambda run, base: wh.execute("SELECT ops.publish(%s, %s)", (run, base)).fetchone()[0]  # noqa: E731
        assert publish("run-1", None) is True
        assert publish("run-2", None) is False          # the pointer is no longer empty: superseded
        assert publish("run-2", "run-1") is True
        assert publish("run-3", "run-1") is False       # based on a stale pointer
        assert wh.execute("SELECT run_id FROM ops.published_pointer").fetchall() == [("run-2",)]
        assert wh.execute("SELECT run_id, base_run_id FROM ops.publication ORDER BY published_at").fetchall() \
            == [("run-1", None), ("run-2", "run-1")]


def test_only_a_sealed_run_can_be_published(db):
    with db.connect("warehouse_runner") as wh:
        with pytest.raises(psycopg.errors.ForeignKeyViolation, match="only a sealed run"):
            wh.execute("SELECT ops.publish('never-sealed', NULL)")
        assert wh.execute("SELECT run_id FROM ops.published_pointer").fetchone() == (None,)


def test_the_dashboard_reads_the_pointer_and_currencies_only(db):
    sealed(db, "run-1")
    with db.connect("warehouse_runner") as wh:
        wh.execute("SELECT ops.publish('run-1', NULL)")
    with db.connect("dashboard_reader") as dash:
        run_id, published_at, cutoff = dash.execute("SELECT run_id, published_at, source_cutoff FROM published.pointer").fetchone()
        assert run_id == "run-1" and published_at is not None and cutoff is not None
        assert dash.execute("SELECT code, exponent FROM published.currency ORDER BY code").fetchall() \
            == [("EUR", 2), ("JPY", 0), ("USD", 2)]
        for statement in ("SELECT * FROM ops.published_pointer", "SELECT * FROM ops.run", "SELECT * FROM ingest.ledger",
                          "SELECT ops.publish('run-1', 'run-1')"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with dash.transaction():
                    dash.execute(statement)


def test_publications_are_append_only(db):
    sealed(db, "run-1")
    with db.connect("warehouse_runner") as wh:
        wh.execute("SELECT ops.publish('run-1', NULL)")
    with db.connect() as su:
        su.execute("SET ROLE srp_owner")
        for statement in ("UPDATE ops.publication SET base_run_id = NULL", "DELETE FROM ops.publication",
                          "TRUNCATE ops.publication CASCADE"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
                with su.transaction():
                    su.execute(statement)
