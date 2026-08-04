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


LOGIN_ROLES = ("ingest_writer", "loader", "warehouse_runner", "dashboard_reader", "observer")
INGEST_TABLES = ("currency", "ledger", "booking_current", "rejection", "ingest_attempt", "late_route",
                 "window_provisional", "fault_log")
SOURCE_TABLES = ("dimension_revision", "fee_entry")
PRIVILEGES = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
# The full KTD8/KTD38 grant matrix: (role, schema.table) -> granted privileges. Everything absent
# from it must be denied.
GRANTS = {
    **{("ingest_writer", "ingest.late_route"): {"SELECT", "INSERT"},
       ("ingest_writer", "ingest.window_provisional"): {"SELECT", "INSERT", "UPDATE"},
       ("ingest_writer", "ingest.fault_log"): {"SELECT", "INSERT"}},
    **{("loader", f"source.{t}"): {"SELECT", "INSERT"} for t in SOURCE_TABLES},
    **{(r, f"ingest.{t}"): {"SELECT"} for r in ("warehouse_runner", "observer") for t in INGEST_TABLES},
    **{(r, f"source.{t}"): {"SELECT"} for r in ("warehouse_runner", "observer") for t in SOURCE_TABLES},
}
FUNCTIONS = {"ingest.apply_event(bytea,text,text,jsonb,text,integer,bigint)": {"ingest_writer", "loader"},
             "ingest.reject_contract(bytea,text,text,integer,bigint)": {"ingest_writer", "loader"},
             "ingest.digests()": {"ingest_writer", "loader", "warehouse_runner", "observer"},
             "ingest.canonical_v1(jsonb,text[])": set(),
             "ingest.stamp_attempt()": set(),
             "ops.seal_manifest(text,text)": {"warehouse_runner"}}


def test_table_grant_matrix_is_exactly_the_plan(db):
    with db.connect() as su:
        for role in LOGIN_ROLES:
            for table in [f"ingest.{t}" for t in INGEST_TABLES] + [f"source.{t}" for t in SOURCE_TABLES]:
                granted = {p for p in PRIVILEGES
                           if su.execute("SELECT has_table_privilege(%s, %s, %s)", (role, table, p)).fetchone()[0]}
                assert granted == GRANTS.get((role, table), set()), (role, table, granted)


def test_function_grant_matrix_is_exactly_the_plan(db):
    with db.connect() as su:
        for function, allowed in FUNCTIONS.items():
            for role in LOGIN_ROLES:
                can = su.execute("SELECT has_function_privilege(%s, %s, 'EXECUTE')", (role, function)).fetchone()[0]
                assert can == (role in allowed), (role, function)


def test_security_definer_functions_resolve_pg_temp_last(db):
    with db.connect() as su:
        rows = dict(su.execute(
            "SELECT p.proname, p.proconfig FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname IN ('ingest', 'ops') AND p.prosecdef").fetchall())
    assert set(rows) == {"apply_event", "reject_contract", "digests", "seal_manifest"}
    for name, config in rows.items():
        paths = [c for c in config if c.startswith("search_path=")]
        assert len(paths) == 1 and paths[0].startswith("search_path=pg_catalog, ") \
            and paths[0].endswith(", pg_temp"), (name, config)


def test_no_login_role_can_create_temporary_objects(db):
    with db.connect() as su:
        for role in LOGIN_ROLES:
            assert su.execute("SELECT has_database_privilege(%s, current_database(), 'TEMP')",
                              (role,)).fetchone()[0] is False, role
    with db.connect("ingest_writer") as conn:
        denied(conn, "CREATE TEMPORARY TABLE ledger (x int)")
