"""Role permissions (KTD8, M2 exit): each role reaches only what the plan grants it."""

import psycopg
import pytest

from ingest_helpers import apply, envelope


def denied(conn, statement, params=()):
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with conn.transaction():
            conn.execute(statement, params)


def test_dashboard_reader_cannot_read_ingest_or_source(db):
    with db.connect("dashboard_reader") as conn:
        denied(conn, "SELECT * FROM ingest.ledger")
        denied(conn, "SELECT * FROM source.fee_entry")
        denied(conn, "SELECT * FROM ingest.digests()")


def test_writers_reach_the_ledger_only_through_the_function(db):
    with db.connect("loader") as conn:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created"))
    for role in ("ingest_writer", "loader"):
        with db.connect(role) as conn:
            denied(conn, "INSERT INTO ingest.ledger (event_id) VALUES ('x')")
            denied(conn, "UPDATE ingest.ledger SET amount_minor = 0")
            denied(conn, "DELETE FROM ingest.booking_current")
            denied(conn, "UPDATE ingest.booking_current SET amount_minor = 0")
            denied(conn, "INSERT INTO ingest.rejection (identity) VALUES ('x')")
            denied(conn, "SELECT * FROM ingest.ledger")


def test_ingest_writer_cannot_load_source_and_loader_cannot_write_windows(db):
    with db.connect("ingest_writer") as conn:
        denied(conn, "INSERT INTO source.fee_entry (fee_entry_id) VALUES ('x')")
    with db.connect("loader") as conn:
        denied(conn, "INSERT INTO ingest.window_provisional (window_start, window_end, window_key, event_count) "
                     "VALUES (now(), now(), 'k', 1)")
        denied(conn, "INSERT INTO ingest.late_route (event_id) VALUES ('x')")


def test_observer_and_warehouse_runner_read_but_cannot_write(db):
    for role in ("observer", "warehouse_runner"):
        with db.connect(role) as conn:
            conn.execute("SELECT count(*) FROM ingest.ledger")
            conn.execute("SELECT count(*) FROM source.fee_entry")
            denied(conn, "SELECT * FROM ingest.apply_event(''::bytea, '', '', '{}'::jsonb, 'loader')")
            denied(conn, "INSERT INTO ingest.window_provisional (window_start, window_end, window_key, event_count) "
                         "VALUES (now(), now(), 'k', 1)")


def test_functions_do_not_run_as_superuser(db):
    with db.connect() as su:
        owner, definer = su.execute(
            "SELECT r.rolname, r.rolsuper FROM pg_proc p JOIN pg_roles r ON r.oid = p.proowner "
            "WHERE p.proname = 'apply_event'").fetchone()
        assert (owner, definer) == ("srp_owner", False)
