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
        def publish(run, base):
            return wh.execute("SELECT ops.publish(%s, %s)", (run, base)).fetchone()[0]

        assert publish("run-1", None) is True
        assert publish("run-2", None) is False          # the pointer is no longer empty: superseded
        assert publish("run-2", "run-1") is True
        assert publish("run-3", "run-1") is False       # based on a stale pointer
        assert compare.pointer(wh) == "run-2"
        assert wh.execute("SELECT run_id, base_run_id FROM ops.publication ORDER BY published_at").fetchall() \
            == [("run-1", None), ("run-2", "run-1")]


def test_only_a_sealed_run_can_be_published(db):
    with db.connect("warehouse_runner") as wh:
        with pytest.raises(psycopg.errors.ForeignKeyViolation, match="only a sealed run"):
            wh.execute("SELECT ops.publish('never-sealed', NULL)")
        assert compare.pointer(wh) is None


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


def test_every_pointer_move_is_an_event_and_rebuilds_the_history(db):
    """KTD59: publications, a republication and a lost compare-and-swap; the events alone give the
    pointer's history, and ops.publication stays the set of runs ever published."""
    sealed(db, "run-1", "run-2")
    with db.connect("warehouse_runner") as wh:
        def publish(run, base):
            return wh.execute("SELECT ops.publish(%s, %s)", (run, base)).fetchone()[0]

        assert [publish("run-1", None), publish("run-2", "run-1"), publish("run-2", "run-1"),  # stale base: lost
                publish("run-1", "run-2")] == [True, True, False, True]                        # a republication
        events = wh.execute("SELECT run_id, previous_run_id, actor FROM ops.publication_event ORDER BY event_id").fetchall()
        assert events == [("run-1", None, "warehouse_runner"), ("run-2", "run-1", "warehouse_runner"),
                          ("run-1", "run-2", "warehouse_runner")]
        assert events[-1][0] == compare.pointer(wh)
        assert all(prev == events[i - 1][0] for i, (_, prev, _) in enumerate(events) if i)
        assert wh.execute("SELECT run_id FROM ops.publication ORDER BY run_id").fetchall() == [("run-1",), ("run-2",)]
    with db.connect() as su:
        su.execute("SET ROLE srp_owner")
        for statement in ("UPDATE ops.publication_event SET actor = 'x'", "DELETE FROM ops.publication_event",
                          "TRUNCATE ops.publication_event"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
                with su.transaction():
                    su.execute(statement)


def test_concurrent_publishes_on_one_base_serialise_and_exactly_one_wins(db):
    """KTD10: A publishes against base NULL and holds its transaction open; B's publish against the
    same base must wait on A's row lock (seen in pg_locks from a third connection, outside any
    transaction), then return false once A commits. Outcomes are counted: one win, one loss."""
    import threading
    import time

    sealed(db, "run-a", "run-b")
    outcomes = {}
    a = db.connect("warehouse_runner", autocommit=False)
    b = db.connect("warehouse_runner")
    observer = db.connect()
    try:
        outcomes["a"] = a.execute("SELECT ops.publish('run-a', NULL)").fetchone()[0]   # A: not committed yet
        b_pid = b.execute("SELECT pg_backend_pid()").fetchone()[0]

        def run_b():
            outcomes["b"] = b.execute("SELECT ops.publish('run-b', NULL)").fetchone()[0]
        thread = threading.Thread(target=run_b)
        thread.start()
        waiting = False
        for _ in range(100):
            waiting = observer.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted",
                                       (b_pid,)).fetchone()[0] > 0
            if waiting:
                break
            time.sleep(0.05)
        assert waiting, "B did not wait on A's lock"
        assert "b" not in outcomes and thread.is_alive()
        a.commit()
        thread.join(30)
        assert not thread.is_alive()
        assert outcomes == {"a": True, "b": False}
        assert compare.pointer(observer) == "run-a"
        assert observer.execute("SELECT count(*) FROM ops.publication_event").fetchone()[0] == 1
    finally:
        a.close()
        b.close()
        observer.close()
