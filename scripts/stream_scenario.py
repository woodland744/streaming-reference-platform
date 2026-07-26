"""Container-side steps of a stream scenario run (KTD13, KTD40), called by scripts/scenario.sh.

  create-db NAME              create and migrate a database (dev, superuser)
  drop-db NAME                drop a database this run created (dev, superuser)
  ensure-topic TOPIC          create the scenario topic (producer)
  delete-topic TOPIC          delete a topic this run created (producer)
  wait DB SCENARIO            wait until every emission has an attempt row and every declared
                              late event is in the late route (producer, observer role)
  check DB SCENARIO REPORT    compare DB with the oracle and with a fresh loader run of the same
                              scenario; write a JSON report; exit 1 on any difference (dev)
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
sys.path[:0] = [str(REPO), str(REPO / "database")]

import migrate  # noqa: E402
from producer import contract, scenarios, topics  # noqa: E402

RUN_PREFIXES = ("srp_stream_", "srp_loader_")


def admin():
    return psycopg.connect(dbname="postgres", autocommit=True)


def create_db(name):
    if not name.startswith(RUN_PREFIXES):
        raise SystemExit(f"refusing to create {name}: not a scenario database name")
    with admin() as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    migrate.migrate(f"dbname={name}")


def drop_db(name):
    if not name.startswith(RUN_PREFIXES):
        raise SystemExit(f"refusing to drop {name}: not a scenario database name")
    with admin() as conn:
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def observer(db):
    return psycopg.connect(host="postgres", dbname=db, user="observer",
                           password=migrate.role_password("observer"), autocommit=True)


def late_event_ids(s):
    refs = {e["ref"]: e for e in s["emissions"]}
    return {refs[r]["event"]["event_id"] for r in s["expected"]["late"]}


def wait(db, name, timeout):
    s = scenarios.load(name)
    want, late = len(s["emissions"]), late_event_ids(s)
    deadline = time.monotonic() + timeout
    attempts, routed = 0, set()
    with observer(db) as conn:
        while time.monotonic() < deadline:
            attempts = conn.execute("SELECT count(*) FROM ingest.ingest_attempt").fetchone()[0]
            routed = {r for (r,) in conn.execute("SELECT event_id FROM ingest.late_route").fetchall()}
            if attempts >= want and late <= routed:
                print(f"wait: {attempts} attempts for {want} emissions, late route {sorted(routed)}")
                return 0
            time.sleep(1)
    print(f"wait: timed out after {timeout} s with {attempts}/{want} attempts, late route {sorted(routed)}, "
          f"expected late {sorted(late)}", file=sys.stderr)
    return 1


def check(db, name, report_path):
    """Oracle, late-route bounds and loader-versus-stream digests for one stream run."""
    from loader import load
    from tests.oracle import assert_matches

    s = scenarios.load(name)
    refs = {e["ref"]: e for e in s["emissions"]}
    report = {"scenario": name, "stream_db": db, "checks": {}}
    failures = []

    def record(check_name, fn):
        try:
            report["checks"][check_name] = {"status": "passed", **(fn() or {})}
        except AssertionError as exc:
            report["checks"][check_name] = {"status": "failed", "detail": str(exc)}
            failures.append(check_name)

    with psycopg.connect(dbname=db, autocommit=True) as conn:
        stream_digests = None

        def oracle():
            nonlocal stream_digests
            stream_digests = assert_matches(conn, name)
            return {"digests": dict(zip(("ledger", "rejection", "state"), stream_digests))}

        record("stream_matches_oracle", oracle)

        def late_route():
            routed = {r for (r,) in conn.execute("SELECT event_id FROM ingest.late_route").fetchall()}
            must = late_event_ids(s)
            may = must | {refs[r]["event"]["event_id"] for r in s["expected"]["late_possible"]}
            assert must <= routed, f"declared late events missing from the late route: {sorted(must - routed)}"
            assert routed <= may, f"unexpected events in the late route: {sorted(routed - may)}"
            return {"late_route": sorted(routed), "late": sorted(must), "late_possible": sorted(may - must)}

        record("late_route_within_bounds", late_route)

        def stream_source():
            sources = dict(conn.execute("SELECT source, count(*) FROM ingest.ingest_attempt GROUP BY source").fetchall())
            assert sources == {"stream": len(s["emissions"])}, f"attempt sources {sources}"
            return {"attempts": sources}

        record("every_attempt_came_from_the_stream", stream_source)

    loader_db = "srp_loader_" + uuid.uuid4().hex[:12]
    create_db(loader_db)
    try:
        with psycopg.connect(dbname=loader_db, user="loader", password=migrate.role_password("loader"),
                             autocommit=True) as lconn, psycopg.connect(dbname=loader_db, autocommit=True) as su:
            load.load(lconn, name)
            loader_digests = assert_matches(su, name)

        def same_digests():
            assert stream_digests is not None, "stream digests unavailable"
            assert tuple(loader_digests) == tuple(stream_digests), \
                f"loader {loader_digests} != stream {stream_digests}"
            return {"loader_digests": dict(zip(("ledger", "rejection", "state"), loader_digests))}

        record("loader_and_stream_digests_identical", same_digests)
    finally:
        drop_db(loader_db)

    report["status"] = "failed" if failures else "passed"
    Path(report_path).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 1 if failures else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for cmd in ("create-db", "drop-db"):
        sub.add_parser(cmd).add_argument("name")
    for cmd in ("ensure-topic", "delete-topic"):
        sub.add_parser(cmd).add_argument("topic")
    w = sub.add_parser("wait")
    w.add_argument("db")
    w.add_argument("scenario", choices=scenarios.names())
    w.add_argument("--timeout", type=float, default=240)
    c = sub.add_parser("check")
    c.add_argument("db")
    c.add_argument("scenario", choices=scenarios.names())
    c.add_argument("report")
    args = parser.parse_args(argv)
    if args.command == "create-db":
        create_db(args.name)
    elif args.command == "drop-db":
        drop_db(args.name)
    elif args.command == "ensure-topic":
        topics.ensure_topic("kafka:9092", args.topic)
    elif args.command == "delete-topic":
        topics.delete_topic("kafka:9092", args.topic)
    elif args.command == "wait":
        return wait(args.db, args.scenario, args.timeout)
    elif args.command == "check":
        return check(args.db, args.scenario, args.report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
