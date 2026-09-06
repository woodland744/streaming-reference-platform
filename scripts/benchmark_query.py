"""The R38 query experiment (U18; KTD11, KTD15, KTD73): a seeded dataset is loaded into a database
of its own and built and published by the warehouse runner. Then the filtered booking query
(sql/metrics/detail.sql) and the fee trend query (daily_trend_fee.sql) run unchanged, with fixed
parameters, before and after one change (database/experiments/benchmark_index.sql). Each phase
records:
- execution plans with buffers (EXPLAIN ANALYZE, BUFFERS);
- table and index sizes;
- a result checksum;
- the timing distribution of repeated runs: the first run on each fresh connection, then warm
  runs on one connection;
- the host load.

The script refuses to run when the generated dataset's SHA-256 differs from the one recorded in
database/experiments/benchmark.json, and it fails when the change alters a result. It reports observations
only: no improvement is preselected, and nothing is translated into cost.

Usage (dev): python scripts/benchmark_query.py OUT_DIR [--query NAME] [--events N --expect-hash H]
(--events and --expect-hash are for the tests' small datasets.)
"""

import argparse
import hashlib
import json
import secrets
import statistics
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg
from psycopg import sql

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))
sys.path.insert(0, str(REPO / "warehouse-runner"))
sys.path.insert(0, str(REPO / "booking-analytics"))

from database import migrate  # noqa: E402
from loader import load  # noqa: E402
from producer import canonical, generator  # noqa: E402

CONFIG = REPO / "database/experiments/benchmark.json"
CHANGE = REPO / "database/experiments/benchmark_index.sql"


def dataset(seed, events):
    """The generated emissions, dimensions and fee entries, and their SHA-256."""
    emissions = generator.generate(seed, events)
    dimensions = generator.dimensions(seed)
    fees = generator.fees(seed, emissions)
    # item by item, over each item's RFC 8785 canonical bytes
    h = hashlib.sha256(f"benchmark-v1 seed={seed} events={events}\n".encode())
    for item in [*emissions, *dimensions, *fees]:
        h.update(canonical.canonical_bytes(item) + b"\n")
    return emissions, dimensions, fees, h.hexdigest()


def load_dataset(dbname, emissions, dimensions, fees, batch=1000):
    """Every event through the loader's own apply path (contract validation and ingest.apply_event),
    1,000 per transaction (each event under its own savepoint, as when applied alone), then the
    dimensions and fee entries."""
    from producer import scenarios

    with psycopg.connect(dbname=dbname, user=load.ROLE, password=migrate.role_password(load.ROLE),
                         autocommit=True) as conn:
        outcomes = {}
        for i in range(0, len(emissions), batch):
            with conn.transaction():
                for e in emissions[i:i + batch]:
                    outcome = load.apply_bytes(conn, scenarios.emission_bytes(e))[0]
                    outcomes[outcome] = outcomes.get(outcome, 0) + 1
        with conn.transaction():
            rejected = load.append_source(conn, dimensions, fees)
    if rejected or set(outcomes) != {"applied"}:
        raise SystemExit(f"benchmark: the dataset did not load cleanly: {outcomes}, {len(rejected)} rejected")
    return outcomes


BUILD_WALL_CLOCK_S = 3600   # the scheduled runner's limit is 10 minutes; a 500,000-event full build needs more


def publish(dbname):
    """A full fixture-mode run of the warehouse runner over the loaded dataset: its run ID and its
    stage records. A run that does not publish stops the experiment with its stages and state."""
    from runner import core

    core.WALL_CLOCK_S = BUILD_WALL_CLOCK_S
    runner = core.Runner(core.dsn(dbname), input_mode="fixture")
    try:
        run_id, state = runner.one_shot("full")
    finally:
        runner.close()
    with psycopg.connect(dbname=dbname, autocommit=True) as su:
        stages = [dict(zip(("stage", "attempt", "status", "category", "detail", "seconds"), r)) for r in su.execute(
            "SELECT stage, attempt, status, error_category, error_detail, "
            "extract(epoch FROM ended_at - started_at)::float FROM ops.stage WHERE run_id = %s ORDER BY stage_id",
            (run_id,))]
        last = su.execute("SELECT state, category, detail FROM ops.run_event WHERE run_id = %s "
                          "ORDER BY event_id DESC LIMIT 1", (run_id,)).fetchone()
    if state != "published":
        raise SystemExit(f"benchmark: the warehouse run ended {state} {last}: stages {stages}")
    return run_id, stages


def sizes(conn):
    return {r[0]: {"table_bytes": r[1], "index_bytes": r[2], "rows": r[3]} for r in conn.execute(
        "SELECT c.relname, pg_relation_size(c.oid), pg_indexes_size(c.oid), c.reltuples::bigint "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'wh' AND c.relname IN ('fct_booking', 'mart_fee_daily') ORDER BY 1")}


def checksum(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, default=str).encode()).hexdigest()


def loadavg():
    return Path("/proc/loadavg").read_text().split()[:3]


def measure(dbname, text, params, cold, warm):
    """Timings (ms) of `cold` first runs on fresh connections and `warm` runs on one connection,
    the plan with buffers, and the result checksum (identical across runs, or the run fails)."""
    def connect():
        return psycopg.connect(dbname=dbname, user="dashboard_reader",
                               password=migrate.role_password("dashboard_reader"), autocommit=True)

    timings, sums = {"cold": [], "warm": []}, set()
    for _ in range(cold):
        with connect() as conn:
            start = time.perf_counter()
            rows = conn.execute(text, params).fetchall()
            timings["cold"].append((time.perf_counter() - start) * 1000)
            sums.add(checksum(rows))
    with connect() as conn:
        for _ in range(warm):
            start = time.perf_counter()
            rows = conn.execute(text, params).fetchall()
            timings["warm"].append((time.perf_counter() - start) * 1000)
            sums.add(checksum(rows))
        plan = conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + text, params).fetchone()[0]
    if len(sums) != 1:
        raise SystemExit("benchmark: a query returned different results on repeated runs")
    stats = {k: {"n": len(v), "min": min(v), "median": statistics.median(v), "max": max(v),
                 "p90": statistics.quantiles(v, n=10)[-1] if len(v) >= 2 else v[0]} for k, v in timings.items()}
    return {"timings_ms": timings, "stats_ms": stats, "checksum": sums.pop(), "plan": plan}


def run(out, config, events=None, expect_hash=None, only=None):
    seed = config["seed"]
    events = config["events"] if events is None else events
    expected = config["dataset_sha256"] if expect_hash is None else expect_hash
    emissions, dimensions, fees, digest = dataset(seed, events)
    if digest != expected:
        raise SystemExit(f"benchmark: the dataset SHA-256 {digest} is not the recorded {expected}; refusing to report")
    from stream_scenario import create_db, drop_db

    marker = secrets.token_hex(4)
    dbname = f"srp_bench_{datetime.now(timezone.utc):%Y%m%dt%H%M%S}_{marker}"
    create_db(dbname, marker)
    report = {"dataset": {"seed": seed, "events": events, "sha256": digest, "dimensions": len(dimensions),
                          "fee_entries": len(fees)}, "database": dbname, "config": config}
    try:
        started = time.perf_counter()
        report["dataset"]["outcomes"] = load_dataset(dbname, emissions, dimensions, fees)
        report["load_s"] = time.perf_counter() - started
        started = time.perf_counter()
        run_id, report["build_stages"] = publish(dbname)
        report["build_s"], report["run_id"] = time.perf_counter() - started, run_id
        report["build_wall_clock_s"] = BUILD_WALL_CLOCK_S
        import metrics

        queries = {q: v for q, v in config["queries"].items() if only in (None, q)}
        phases = {}
        for phase in ("before", "after"):
            if phase == "after":
                with psycopg.connect(dbname=dbname, user="warehouse_runner",
                                     password=migrate.role_password("warehouse_runner"), autocommit=True) as wh:
                    wh.execute(CHANGE.read_bytes().decode("utf-8"))
                    wh.execute("ANALYZE wh.fct_booking")
                    wh.execute("ANALYZE wh.mart_fee_daily")
            with psycopg.connect(dbname=dbname, autocommit=True) as su:
                su.execute("ANALYZE")
                phase_sizes = sizes(su)
            results = {}
            for name, q in queries.items():
                f = metrics.Filter(date.fromisoformat(q["date_from"]), date.fromisoformat(q["date_to"]), q["currency"],
                                   None if q["regions"] is None else tuple(q["regions"]))
                params = {**f.params(run_id), **q.get("extra", {})}
                results[name] = measure(dbname, metrics.sql_text(q["sql"]), params, config["cold_runs"],
                                        config["warm_runs"])
            phases[phase] = {"sizes": phase_sizes, "loadavg": loadavg(), "queries": results}
        report["phases"] = phases
        report["change"] = CHANGE.read_bytes().decode("utf-8")
        report["identical_results"] = {
            q: phases["before"]["queries"][q]["checksum"] == phases["after"]["queries"][q]["checksum"] for q in queries}
    finally:
        drop_db(dbname, marker)
    Path(out).mkdir(parents=True, exist_ok=True)
    (Path(out) / "benchmark.json").write_text(json.dumps(report, indent=1, default=str) + "\n", encoding="utf-8")
    if not all(report["identical_results"].values()):
        raise SystemExit(f"benchmark: the change altered a result: {report['identical_results']}")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("out")
    parser.add_argument("--query")
    parser.add_argument("--events", type=int)
    parser.add_argument("--expect-hash")
    args = parser.parse_args(argv)
    config = json.loads(CONFIG.read_bytes())
    report = run(args.out, config, args.events, args.expect_hash, args.query)
    print(json.dumps({q: {p: report["phases"][p]["queries"][q]["stats_ms"] for p in report["phases"]}
                      for q in report["identical_results"]}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
