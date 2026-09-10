"""The runner's Prometheus metrics (U16; R36, KTD12): tick outcomes and the SQL-backed gauges."""

from datetime import datetime, timezone
from pathlib import Path

from tests.runner.support import load_phase

from runner import metrics  # noqa: E402  (support puts warehouse-runner on the path)


def value(name, **labels):
    return metrics.REGISTRY.get_sample_value(name, labels or None)


def route_late(db):
    """The late scenario's two late-routed events: lt-late1 in the ledger, lt-late2 rejected."""
    with db.connect() as su:
        for ref_event, booking in (("lt-late1", "LB1"), ("lt-late2", "LB7")):
            su.execute("INSERT INTO ingest.late_route (event_id, envelope_hash, booking_id, event_time, window_start) "
                       "SELECT %s, envelope_hash, %s, event_time, date_trunc('minute', event_time) "
                       "FROM ingest.ledger WHERE event_id = %s "
                       "UNION ALL SELECT %s, envelope_hash, %s, now(), date_trunc('minute', now()) "
                       "FROM ingest.rejection WHERE identity = %s",
                       (ref_event, booking, ref_event, ref_event, booking, ref_event))


def test_the_reconciliation_backlog_gauge_follows_the_pending_count(db, make_runner):
    """Before the publication that includes lt-late1 the gauge equals the SQL count of pending
    late events (1, not 0, and not 2: lt-late2 is rejected); after it, 0."""
    load_phase(db, "late", 1)
    route_late(db)
    runner = make_runner(input_mode="live")
    with db.connect("warehouse_runner") as conn:
        metrics.refresh(conn, datetime.now(timezone.utc))
        pending = conn.execute("SELECT count(*) FROM published.reconciliation WHERE status = 'pending'").fetchone()[0]
    assert pending == 1 and value("srp_reconciliation_pending") == pending
    assert value("srp_published_input_age_seconds") != value("srp_published_input_age_seconds")   # NaN: nothing published
    before = value("srp_runner_ticks_total", outcome="published") or 0
    run_id, state = runner.tick()
    assert state == "published"
    with db.connect("warehouse_runner") as conn:
        metrics.observe(conn, state, datetime.now(timezone.utc))
    assert value("srp_reconciliation_pending") == 0
    assert value("srp_runner_ticks_total", outcome="published") == before + 1
    assert value("srp_runner_last_outcome", outcome="published") == 1
    assert value("srp_runner_last_outcome", outcome="no_change") == 0
    with db.connect() as su:
        newest = su.execute("SELECT max(l.emitted_at) FROM ops.manifest_ledger m JOIN ingest.ledger l USING (event_id) "
                            "WHERE m.run_id = %s", (run_id,)).fetchone()[0]
    expected = (datetime.now(timezone.utc) - newest).total_seconds()
    assert expected - 60 <= value("srp_published_input_age_seconds") <= expected   # the fixture's old input


def reported_states():
    """Every state literal core.py and schedule.py can report: an Abort's state, and the state in
    a returned (run_id, state) or (state, detail) pair."""
    import ast

    found = set()
    for name in ("core.py", "schedule.py"):
        tree = ast.parse((Path(metrics.__file__).parent / name).read_bytes())
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Abort" and node.args:
                found.add(node.args[0].value)
            if isinstance(node, ast.Return) and isinstance(node.value, ast.Tuple) and len(node.value.elts) == 2:
                first, second = node.value.elts
                # (state, detail) from the pre-check, else (run_id, state)
                state = first if isinstance(first, ast.Constant) and isinstance(first.value, str) else second
                if isinstance(state, ast.Constant) and isinstance(state.value, str):
                    found.add(state.value)
    return found


def test_every_reported_state_is_a_metrics_outcome():
    """A new state the runner can report must be labelled in LAST_OUTCOME, so OUTCOMES (one list,
    in core, imported by metrics) must cover every state literal the code returns."""
    found = reported_states()
    assert {"published", "no_change", "blocked_stale", "skipped", "checked", "superseded"} <= found
    assert found <= set(metrics.OUTCOMES), found - set(metrics.OUTCOMES)
