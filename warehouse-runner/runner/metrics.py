"""Prometheus metrics of the scheduled runner (U16; R36, KTD12). The runner exports what only it
knows (each tick's outcome) and two gauges computed from SQL after every tick: the late events
routed but not yet in the published run (the reconciliation backlog) and the published input's
age (published.status.input_cutoff, the analytical freshness input). The metrics live in their
own registry, served on --metrics-port by the schedule command."""

import sys

import psycopg
from prometheus_client import CollectorRegistry, Counter, Gauge, start_http_server

from runner.core import OUTCOMES

REGISTRY = CollectorRegistry()
TICKS = Counter("srp_runner_ticks", "Scheduled ticks by outcome", ["outcome"], registry=REGISTRY)
LAST_OUTCOME = Gauge("srp_runner_last_outcome", "1 for the last tick's outcome, 0 for the others", ["outcome"],
                     registry=REGISTRY)
LAST_TICK = Gauge("srp_runner_last_tick_timestamp_seconds", "When the last tick was recorded", registry=REGISTRY)
BACKLOG = Gauge("srp_reconciliation_pending", "Late-routed events in the ledger but not in the published run",
                registry=REGISTRY)
INPUT_AGE = Gauge("srp_published_input_age_seconds",
                  "Now minus the newest emitted_at of the published run's manifest", registry=REGISTRY)


def serve(port):
    start_http_server(port, registry=REGISTRY)


def refresh(conn, now):
    """The SQL-backed gauges, as of now."""
    BACKLOG.set(conn.execute("SELECT count(*) FROM published.reconciliation WHERE status = 'pending'").fetchone()[0])
    cutoff = conn.execute("SELECT analytical_newest FROM published.freshness").fetchone()[0]
    INPUT_AGE.set(float("nan") if cutoff is None else (now - cutoff).total_seconds())


def tick_hook(runner, port):
    """Serve the metrics on port, refresh them once, and return the scheduler's on_tick callback.
    A database error leaves the gauges stale (the gap shows in Grafana); it never stops the
    schedule."""
    serve(port)
    with runner.connect() as conn:
        refresh(conn, runner.now())

    def on_tick(outcome):
        try:
            with runner.connect() as conn:
                observe(conn, outcome, runner.now())
        except psycopg.Error as exc:
            print(f"metrics: not refreshed ({type(exc).__name__})", file=sys.stderr, flush=True)
    return on_tick


def observe(conn, outcome, now):
    """After a tick: count its outcome, mark it as the last one and refresh the SQL gauges."""
    TICKS.labels(outcome).inc()
    for o in OUTCOMES:
        LAST_OUTCOME.labels(o).set(1 if o == outcome else 0)
    LAST_TICK.set(now.timestamp())
    refresh(conn, now)
