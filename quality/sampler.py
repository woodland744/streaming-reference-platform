"""The SLO sampler (U17; R35, R37, KTD12, KTD72): the second process of the warehouse-runner
container. It freezes an observation window (its definition and a SHA-256 of it in
ops.slo_window) before the first sample, then at every scheduled slot records the scheduled and
actual sample time and the freshness inputs of published.freshness (the view the dashboard
status reads) in ops.slo_sample. PostgreSQL is the authority; the Prometheus gauges mirror the
latest sample and the window's results so far (quality.evaluator) for Grafana.

Without --window it samples an open-ended continuous window from the next minute, with the
demo objectives of quality/windows/continuous.json.

Usage: python -m quality.sampler [--window FILE] [--window-id ID] [--first-sample-at ISO]
       [--metrics-port P]
"""

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from prometheus_client import CollectorRegistry, Gauge, start_http_server

from quality import evaluator

WINDOWS = Path(__file__).with_name("windows")
REGISTRY = CollectorRegistry()
FRESHNESS = Gauge("srp_freshness_seconds", "Latest sample's age of the newest event", ["indicator"],
                  registry=REGISTRY)
GOOD_RATIO = Gauge("srp_slo_good_ratio", "Good over counted samples of the window so far", ["indicator"],
                   registry=REGISTRY)
ALERTING = Gauge("srp_slo_alerting", "1 while the rolling-window alert is raised", ["indicator"], registry=REGISTRY)
MISSED = Gauge("srp_slo_missed_samples", "Missed scheduled samples of the window so far", ["indicator"],
               registry=REGISTRY)
LAST_SAMPLE = Gauge("srp_slo_last_sample_timestamp_seconds", "When the last sample was taken", registry=REGISTRY)


def digest(definition):
    return hashlib.sha256(json.dumps(definition, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def freeze(conn, window_id, definition):
    """Record the window before its first sample; a window is frozen once (its ID is its key)."""
    conn.execute("INSERT INTO ops.slo_window (window_id, definition, definition_sha256) VALUES (%s, %s::jsonb, %s)",
                 (window_id, json.dumps(definition), digest(definition)))


def take(conn, window_id, slot, scheduled_at, sampled_at):
    source, analytical, run_id, rows = conn.execute(
        "SELECT source_newest, analytical_newest, run_id, ledger_rows FROM published.freshness").fetchone()
    conn.execute("INSERT INTO ops.slo_sample (window_id, slot, scheduled_at, sampled_at, source_newest, "
                 "analytical_newest, run_id, ledger_rows) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                 (window_id, slot, scheduled_at, sampled_at, source, analytical, run_id, rows))
    return {"slot": slot, "scheduled_at": scheduled_at, "sampled_at": sampled_at, "source_newest": source,
            "analytical_newest": analytical, "run_id": run_id, "ledger_rows": rows}


def mirror(definition, samples):
    """The gauges, from the latest sample and the evaluation of the window so far."""
    latest = samples[-1]
    for name, field, _ in evaluator.INDICATORS:
        newest = latest[field]
        FRESHNESS.labels(name).set(float("nan") if newest is None else (latest["sampled_at"] - newest).total_seconds())
    # a continuous window keeps only its recent samples: evaluate the slots they span
    base = samples[0]["slot"]
    span = {**definition, "first_sample_at": evaluator.scheduled(definition, base).isoformat()}
    results = evaluator.evaluate_freshness(span, [{**s, "slot": s["slot"] - base} for s in samples],
                                           latest["slot"] - base + 1)
    for name, r in results.items():
        GOOD_RATIO.labels(name).set(r["numerator"] / r["denominator"] if r["denominator"] else float("nan"))
        MISSED.labels(name).set(r["missed"])
        recent = [s for s in r["slots"] if "excluded" not in s][-definition["rolling_alert"]["slots"]:]
        ALERTING.labels(name).set(1 if [s["good"] for s in recent].count(False) >= definition["rolling_alert"]["bad"] else 0)
    LAST_SAMPLE.set(latest["sampled_at"].timestamp())


def run(connect, window_id, definition, now=lambda: datetime.now(timezone.utc), sleep=time.sleep, slots=None):
    """Freeze the window, then take each scheduled sample (definition["samples"], or `slots`, or
    forever). A slot whose time has passed by more than its tolerance is not taken late: it
    stays missing, which the evaluator counts as a missed sample."""
    with connect() as conn:
        freeze(conn, window_id, definition)
    samples, slot = [], 0
    limit = definition["samples"] if slots is None else slots
    while limit is None or slot < limit:
        due = evaluator.scheduled(definition, slot)
        wait = (due - now()).total_seconds()
        if wait > 0:
            sleep(wait)
        elif -wait > definition["sample_tolerance_s"]:
            slot += 1
            continue
        with connect() as conn:
            samples.append(take(conn, window_id, slot, due, now()))
        mirror(definition, samples)
        print(f"sample {slot} {due:%Y-%m-%dT%H:%M:%SZ}", flush=True)
        if limit is None:
            samples = samples[-definition.get("keep_samples", 60):]
        slot += 1
    return samples


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--window", type=Path, default=WINDOWS / "continuous.json")
    parser.add_argument("--window-id")
    parser.add_argument("--first-sample-at", help="ISO time of slot 0 (default: the next minute)")
    parser.add_argument("--metrics-port", type=int)
    args = parser.parse_args(argv)
    definition = json.loads(args.window.read_bytes())
    start = datetime.now(timezone.utc)
    first = (datetime.fromisoformat(args.first_sample_at) if args.first_sample_at
             else start.replace(second=0, microsecond=0) + timedelta(minutes=1))
    definition = {**definition, "first_sample_at": first.isoformat()}
    window_id = args.window_id or f"{definition['kind']}-{start:%Y%m%dt%H%M%S}"
    from runner import core   # the warehouse-runner container's code; its role's connection string

    dsn = core.dsn(os.environ.get("SRP_DBNAME", "booking"))
    if args.metrics_port:
        start_http_server(args.metrics_port, registry=REGISTRY)
    print(f"window {window_id} frozen from {first.isoformat()}", flush=True)
    run(lambda: psycopg.connect(dsn, autocommit=True, application_name="srp-sampler"), window_id, definition)
    return 0


if __name__ == "__main__":
    sys.exit(main())
