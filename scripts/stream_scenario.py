"""Container-side steps of a stream scenario run (KTD13, KTD40, KTD46), called by scripts/scenario.sh.

  create-db NAME RUN          create and migrate a database and mark it with the run id (dev)
  drop-db NAME RUN            drop a database only if it carries this run's marker (dev)
  ensure-topic TOPIC          create the scenario topic; refuses one that already exists (producer)
  delete-topic TOPIC RUN      delete a topic whose name carries this run id (producer)
  wait DB SCENARIO            wait until every emission's Kafka coordinates have an attempt and every
                              declared late event is in the late route (producer, observer role)
  check DB SCENARIO MANIFEST REPORT [--recovery FACTS] [--fault on|off]
                              compare DB with the oracle and with a fresh loader run of the same
                              scenario; write a JSON report whatever the outcome; exit 1 on any
                              difference (dev). With --recovery (M3) the late-route and window checks
                              are skipped, because a restart resets the watermark, and the scenario's
                              recovery assertions (recovery_steps.py) run against the driver's facts.
"""

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import psycopg
from psycopg import sql

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from producer import canonical, credentials, scenarios, topics  # noqa: E402

DB_PREFIXES = ("srp_stream_", "srp_loader_", "srp_bench_")   # srp_bench_: the query experiment (U18)
TOPIC_PREFIX = "booking-"


class Report:
    """Checks recorded by name: a failing check is recorded with its error, never lost, and the
    report is written whatever the outcome (KTD46)."""

    def __init__(self, **header):
        self.data = {**header, "checks": {}}
        self.failures = []

    def record(self, name, fn):
        try:
            self.data["checks"][name] = {"status": "passed", **(fn() or {})}
        except Exception as exc:  # an assertion or any error
            self.data["checks"][name] = {"status": "failed", "detail": f"{type(exc).__name__}: {exc}"}
            self.failures.append(name)

    def write(self, path):
        self.data["status"] = "failed" if self.failures else "passed"
        Path(path).write_text(json.dumps(self.data, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(self.data, indent=2))
        return 1 if self.failures else 0


def admin():
    return psycopg.connect(dbname="postgres", autocommit=True)


def guard_db(name):
    if not name.startswith(DB_PREFIXES):
        raise SystemExit(f"refusing {name}: not a scenario database name")


def create_db(name, run):
    guard_db(name)
    with admin() as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    from database import migrate  # dev only: creating a database is a superuser step (KTD58)

    migrate.migrate(f"dbname={name}")
    with psycopg.connect(dbname=name, autocommit=True) as conn:
        conn.execute("CREATE TABLE public.srp_scenario_run (run text PRIMARY KEY)")
        conn.execute("INSERT INTO public.srp_scenario_run VALUES (%s)", (run,))


def drop_db(name, run):
    """Drops the database only when it carries this run's marker (delete only what you created)."""
    guard_db(name)
    with admin() as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
            print(f"drop-db: {name} does not exist")
            return
    with psycopg.connect(dbname=name, autocommit=True) as conn:
        try:
            marked = conn.execute("SELECT 1 FROM public.srp_scenario_run WHERE run = %s", (run,)).fetchone()
        except psycopg.errors.UndefinedTable:
            marked = None
    if not marked:
        raise SystemExit(f"refusing to drop {name}: it has no marker for run {run}")
    with admin() as conn:
        conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
    print(f"drop-db: dropped {name}")


def ensure_topic(topic):
    if not topic.startswith(TOPIC_PREFIX):
        raise SystemExit(f"refusing topic {topic}: not a scenario topic name")
    if not topics.ensure_topic("kafka:9092", topic):
        raise SystemExit(f"topic {topic} already exists; a run creates its own")
    print(f"created {topic}")


def delete_topic(topic, run):
    if not topic.startswith(TOPIC_PREFIX) or not topic.endswith(run):
        raise SystemExit(f"refusing to delete {topic}: not this run's topic")
    topics.delete_topic("kafka:9092", topic)
    print(f"deleted {topic}")


def observer(db):
    return psycopg.connect(host="postgres", dbname=db, user="observer",
                           password=credentials.password("observer"), autocommit=True)


def late_event_ids(s):
    refs = {e["ref"]: e for e in s["emissions"]}
    return {refs[r]["event"]["event_id"] for r in s["expected"]["late"]}


def attempted_coordinates(conn):
    return set(conn.execute("SELECT DISTINCT kafka_partition, kafka_offset FROM ingest.ingest_attempt "
                            "WHERE source = 'stream'").fetchall())


def wait(db, name, timeout):
    """At-least-once delivery may apply a record more than once, so progress is the set of
    distinct Kafka coordinates attempted, not the attempt count (KTD46)."""
    s = scenarios.load(name)
    want, late = len(s["emissions"]), late_event_ids(s)
    deadline = time.monotonic() + timeout
    coords, routed = set(), set()
    with observer(db) as conn:
        while time.monotonic() < deadline:
            coords = attempted_coordinates(conn)
            routed = {r for (r,) in conn.execute("SELECT event_id FROM ingest.late_route").fetchall()}
            if len(coords) >= want and late <= routed:
                print(f"wait: {len(coords)} distinct coordinates for {want} emissions, late route {sorted(routed)}")
                return 0
            time.sleep(1)
    print(f"wait: timed out after {timeout} s with {len(coords)}/{want} coordinates, late route {sorted(routed)}, "
          f"expected late {sorted(late)}", file=sys.stderr)
    return 1


def check(db, name, manifest_path, report_path, recovery_path=None, fault="on"):
    """Oracle, attempts by coordinate, late-route and window bounds, and loader-versus-stream
    digests. Every check is recorded, so the report is written even when one fails."""
    from loader import load
    from tests.oracle import assert_matches, window_bounds, windows_that_must_fire

    s = scenarios.load(name)
    cfg = scenarios.config(s)
    refs = {e["ref"]: e for e in s["emissions"]}
    manifest = canonical.parse(Path(manifest_path).read_bytes(), canonical.MAX_FILE_BYTES)
    report = Report(scenario=name, stream_db=db)
    record = report.record
    digests = {}

    with psycopg.connect(dbname=db, autocommit=True) as conn:
        def oracle():
            digests["stream"] = assert_matches(conn, name, exact_attempts=False)
            return {"digests": dict(zip(("ledger", "rejection", "state"), digests["stream"]))}

        def every_emission_attempted():
            want = {(e["partition"], e["offset"]) for e in manifest["emissions"]}
            got = attempted_coordinates(conn)
            assert got == want, f"attempted coordinates differ: missing {sorted(want - got)}, extra {sorted(got - want)}"
            sources = dict(conn.execute("SELECT source, count(*) FROM ingest.ingest_attempt GROUP BY source").fetchall())
            assert set(sources) == {"stream"}, f"attempt sources {sources}"
            return {"distinct_coordinates": len(got), "attempts": sources["stream"]}

        def late_route():
            routed = {r for (r,) in conn.execute("SELECT event_id FROM ingest.late_route").fetchall()}
            must = late_event_ids(s)
            may = must | {refs[r]["event"]["event_id"] for r in s["expected"]["late_possible"]}
            assert must <= routed, f"declared late events missing from the late route: {sorted(must - routed)}"
            assert routed <= may, f"unexpected events in the late route: {sorted(routed - may)}"
            return {"late_route": sorted(routed), "late": sorted(must), "late_possible": sorted(may - must)}

        def late_not_in_windows():
            """Each provisional window row counts only records that were not late (AE4): between
            its on-time records and those plus its possibly-late ones."""
            bounds = window_bounds(s, cfg)
            rows = conn.execute(
                "SELECT (extract(epoch FROM window_start) * 1000000)::bigint, window_key, event_count "
                "FROM ingest.window_provisional ORDER BY 1, 2").fetchall()
            present = {(start, key) for start, key, _ in rows}
            unfired = windows_that_must_fire(s, cfg) - present
            assert not unfired, f"windows that must have fired have no row: {sorted(unfired)}"
            checked = []
            for start, key, count in rows:
                least, most = bounds.get((start, key), (0, 0))
                assert least <= count <= most, f"window {start} {key} counts {count}, expected {least}..{most}"
                checked.append({"window_start_us": start, "key": key, "count": count, "bounds": [least, most]})
            return {"windows": checked}

        record("stream_matches_oracle", oracle)
        record("every_emission_attempted", every_emission_attempted)
        if recovery_path is None:
            record("late_route_within_bounds", late_route)
            record("late_not_in_windows", late_not_in_windows)
        else:
            from recovery_steps import recovery_checks

            facts = canonical.parse(Path(recovery_path).read_bytes(), canonical.MAX_FILE_BYTES)
            report.data["recovery_facts"] = facts
            record("recovery", lambda: recovery_checks(conn, s, facts, fault))

    loader_db = "srp_loader_" + uuid.uuid4().hex[:12]
    loader_run = "loader-" + loader_db
    create_db(loader_db, loader_run)
    try:
        def loader_digests():
            with psycopg.connect(dbname=loader_db, user="loader", password=credentials.password("loader"),
                                 autocommit=True) as lconn, psycopg.connect(dbname=loader_db, autocommit=True) as su:
                load.load(lconn, name)
                digests["loader"] = assert_matches(su, name)
            assert "stream" in digests, "stream digests unavailable"
            assert tuple(digests["loader"]) == tuple(digests["stream"]), \
                f"loader {digests['loader']} != stream {digests['stream']}"
            return {"loader_digests": dict(zip(("ledger", "rejection", "state"), digests["loader"]))}

        record("loader_and_stream_digests_identical", loader_digests)
    finally:
        drop_db(loader_db, loader_run)

    return report.write(report_path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for cmd in ("create-db", "drop-db"):
        p = sub.add_parser(cmd)
        p.add_argument("name")
        p.add_argument("run")
    sub.add_parser("ensure-topic").add_argument("topic")
    p = sub.add_parser("delete-topic")
    p.add_argument("topic")
    p.add_argument("run")
    w = sub.add_parser("wait")
    w.add_argument("db")
    w.add_argument("scenario", choices=scenarios.names())
    w.add_argument("--timeout", type=float, default=240)
    c = sub.add_parser("check")
    c.add_argument("db")
    c.add_argument("scenario", choices=scenarios.names())
    c.add_argument("manifest")
    c.add_argument("report")
    c.add_argument("--recovery")
    c.add_argument("--fault", choices=("on", "off"), default="on")
    args = parser.parse_args(argv)
    if args.command == "create-db":
        create_db(args.name, args.run)
    elif args.command == "drop-db":
        drop_db(args.name, args.run)
    elif args.command == "ensure-topic":
        ensure_topic(args.topic)
    elif args.command == "delete-topic":
        delete_topic(args.topic, args.run)
    elif args.command == "wait":
        return wait(args.db, args.scenario, args.timeout)
    elif args.command == "check":
        return check(args.db, args.scenario, args.manifest, args.report, args.recovery, args.fault)
    return 0


if __name__ == "__main__":
    sys.exit(main())
