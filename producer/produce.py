"""Seeded scenario producer (U6): sends a scenario's emissions to Kafka in order.

Each emission goes to the partition it names, keyed by its booking_id, with idempotent
delivery and acks=all; structured events are sent as their canonical bytes, raw ones as
written. Before an emission that a barrier names, the producer flushes and waits until the
barrier's provisional window row exists in PostgreSQL (KTD36). The emission manifest records
each emission's partition, offset, SHA-256 and delivery time, and the final emission time.

Usage: python -m producer.produce SCENARIO --topic TOPIC [--manifest PATH|-]
       [--bootstrap kafka:9092] [--dsn DSN] [--barrier-timeout 180]
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Producer

from producer import canonical, scenarios, topics

OBSERVER = "observer"


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def wait_for_window(conninfo, window_start, timeout):
    deadline = time.monotonic() + timeout
    with psycopg.connect(conninfo, autocommit=True) as conn:
        while time.monotonic() < deadline:
            if conn.execute("SELECT 1 FROM ingest.window_provisional WHERE window_start = %s",
                            (window_start,)).fetchone():
                return
            time.sleep(0.5)
    raise TimeoutError(f"no provisional window row for {window_start} within {timeout} s")


def produce(name, bootstrap, topic, conninfo=None, barrier_timeout=180.0):
    s = scenarios.load(name)
    topics.ensure_topic(bootstrap, topic, scenarios.config(s)["partitions"])
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 0})
    barriers = {b["before"]: b for b in s["barriers"]}
    delivered, errors = {}, []

    def on_delivery(err, msg, ref):
        if err is not None:
            errors.append((ref, str(err)))
        else:
            delivered[ref] = {"partition": msg.partition(), "offset": msg.offset(), "delivered_at": now()}

    manifest = {"scenario": name, "topic": topic, "started_at": now(), "barriers": [], "emissions": []}
    for e in s["emissions"]:
        if e["ref"] in barriers:
            producer.flush()
            started = now()
            wait_for_window(conninfo, barriers[e["ref"]]["wait_for_window_start"], barrier_timeout)
            manifest["barriers"].append({"before": e["ref"], "waited_from": started, "released_at": now()})
        raw = scenarios.emission_bytes(e)
        key = e["event"]["booking_id"].encode() if "event" in e else None
        producer.produce(topic, value=raw, key=key, partition=e["partition"],
                         on_delivery=lambda err, msg, ref=e["ref"]: on_delivery(err, msg, ref))
        producer.poll(0)
        manifest["emissions"].append({"ref": e["ref"], "partition": e["partition"],
                                      "sha256": canonical.sha256_hex(raw)})
    remaining = producer.flush(60)
    if remaining or errors:
        raise RuntimeError(f"delivery failed: {remaining} undelivered, errors {errors}")
    for entry in manifest["emissions"]:
        entry.update(delivered[entry["ref"]])
    manifest["final_emission_at"] = max(entry["delivered_at"] for entry in manifest["emissions"])
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scenario", choices=scenarios.names())
    parser.add_argument("--topic", required=True)
    parser.add_argument("--manifest", default="-", help="file to write, or - for stdout (the default)")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--dsn", default="", help="database the job writes to, for barriers")
    parser.add_argument("--barrier-timeout", type=float, default=180.0)
    args = parser.parse_args(argv)
    sys.path.insert(0, str(scenarios.REPO / "database"))
    import migrate

    conninfo = psycopg.conninfo.make_conninfo(args.dsn, user=OBSERVER, password=migrate.role_password(OBSERVER))
    manifest = produce(args.scenario, args.bootstrap, args.topic, conninfo, args.barrier_timeout)
    text = json.dumps(manifest, indent=2) + "\n"
    if args.manifest == "-":
        sys.stdout.write(text)
    else:
        with open(args.manifest, "w", encoding="utf-8") as f:
            f.write(text)
    print(f"produced {len(manifest['emissions'])} emissions to {args.topic}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
