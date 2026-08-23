"""Helpers of the runner tests: the Runner's connection string and small database reads."""

import os
import sys
from pathlib import Path

from database import migrate
from loader import load

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "warehouse-runner"))
from runner import core  # noqa: E402,F401


def dsn(db):
    return (f"host={os.environ.get('PGHOST', 'postgres')} dbname={db.name} user=warehouse_runner "
            f"password={migrate.role_password('warehouse_runner')}")


def load_phase(db, name, phase):
    with db.connect("loader") as conn:
        load.load(conn, name, phase)


def pointer(db):
    with db.connect() as su:
        return su.execute("SELECT run_id FROM ops.published_pointer").fetchone()[0]


def states(db, run_id):
    with db.connect() as su:
        return [tuple(r) for r in su.execute(
            "SELECT state, category FROM ops.run_event WHERE run_id = %s ORDER BY event_id", (run_id,)).fetchall()]


def logical(db, run_id):
    """Every run-scoped warehouse table's rows for run_id, without run_id, as sorted JSON (the
    logical output of R33, execution metadata excluded)."""
    import json
    out = {}
    with db.connect() as su:
        tables = [t for (t,) in su.execute(
            "SELECT c.table_name FROM information_schema.columns c JOIN information_schema.tables t "
            "USING (table_schema, table_name) WHERE c.table_schema = 'wh' AND c.column_name = 'run_id' "
            "AND t.table_type = 'BASE TABLE' AND c.table_name NOT IN ('affected', 'affected_group') ORDER BY 1")]
        for table in tables:
            rows = su.execute(f"SELECT to_jsonb(t) - 'run_id' FROM wh.{table} t WHERE run_id = %s", (run_id,)).fetchall()
            out[table] = sorted(json.dumps(r, sort_keys=True) for (r,) in rows)
    return out


def checksum(rows):
    import hashlib
    import json
    return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


def batches(name):
    """Two ingestion batches of a scenario: its phases (phase 1, then the rest), or for a
    one-phase scenario the first and second half of its emissions, revisions and fee entries."""
    from producer import scenarios
    s = scenarios.load(name)
    dims = scenarios.load_analytics(name, "dimensions")["revisions"]
    fees = scenarios.load_analytics(name, "fees")["entries"]
    if len(scenarios.load_analytics(name, "expected")["phases"]) > 1:
        part = lambda items, first: [i for i in items if (i.get("phase", 1) == 1) == first]  # noqa: E731
        return [(part(s["emissions"], True), part(dims, True), part(fees, True)),
                (part(s["emissions"], False), part(dims, False), part(fees, False))]
    # the first batch gets the larger half, so it holds at least one event (a live run with no
    # accepted event at all is stale, rightly)
    half = lambda items: (items[:(len(items) + 1) // 2], items[(len(items) + 1) // 2:])  # noqa: E731
    (e1, e2), (d1, d2), (f1, f2) = half(s["emissions"]), half(dims), half(fees)
    return [(e1, d1, f1), (e2, d2, f2)]


def load_batch(db, batch):
    emissions, revisions, entries = batch
    with db.connect("loader") as conn:
        load.load_emissions(conn, emissions)
        with conn.transaction():
            load.append_source(conn, revisions, entries)
