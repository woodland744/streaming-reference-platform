"""Seeded scenario producer (U6): sends a scenario's emissions to Kafka in order.

Each emission goes to the partition it names, keyed by its booking_id, with idempotent
delivery and acks=all; structured events are sent as their canonical bytes, raw ones as
written. Before an emission that a barrier names, the producer flushes and waits until the
barrier's provisional window row exists in PostgreSQL (KTD36). The emission manifest records
each emission's partition, offset, SHA-256 and delivery time, and the final emission time.

Usage: python -m producer.produce SCENARIO --topic TOPIC [--manifest PATH|-]
       [--from-ref REF] [--to-ref REF]     only the emissions in [from, to) (KTD48 recovery steps)
       python -m producer.produce --generated SEED COUNT --topic TOPIC [--from-index I] [--to-index J]
       [--bootstrap kafka:9092] [--dsn DSN] [--barrier-timeout 180]
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Producer

from database import migrate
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


def select(emissions, start=None, stop=None, key="ref"):
    """The emissions from `start` up to, not including, `stop` (by ref or index)."""
    refs = [e["ref"] for e in emissions]
    i = 0 if start is None else (refs.index(start) if key == "ref" else int(start))
    j = len(emissions) if stop is None else (refs.index(stop) if key == "ref" else int(stop))
    return emissions[i:j]


def produce(name, bootstrap, topic, conninfo=None, barrier_timeout=180.0, emissions=None, barriers=None,
            partitions=None):
    """Send a scenario's emissions, or the given ones, in order. Returns the manifest."""
    s = scenarios.load(name) if emissions is None or barriers is None or partitions is None else None
    emissions = s["emissions"] if emissions is None else emissions
    barriers = s["barriers"] if barriers is None else barriers
    partitions = scenarios.config(s)["partitions"] if partitions is None else partitions
    topics.ensure_topic(bootstrap, topic, partitions)
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 0})
    barriers = {b["before"]: b for b in barriers}
    delivered, errors = {}, []

    def on_delivery(err, msg, ref):
        if err is not None:
            errors.append((ref, str(err)))
        else:
            delivered[ref] = {"partition": msg.partition(), "offset": msg.offset(), "delivered_at": now()}

    manifest = {"scenario": name, "topic": topic, "started_at": now(), "barriers": [], "emissions": []}
    for e in emissions:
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
    parser.add_argument("scenario", nargs="?", choices=scenarios.names())
    parser.add_argument("--generated", nargs=2, type=int, metavar=("SEED", "COUNT"))
    parser.add_argument("--from-ref")
    parser.add_argument("--to-ref")
    parser.add_argument("--from-index")
    parser.add_argument("--to-index")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--manifest", default="-", help="file to write, or - for stdout (the default)")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--dsn", default="", help="database the job writes to, for barriers")
    parser.add_argument("--barrier-timeout", type=float, default=180.0)
    args = parser.parse_args(argv)
    conninfo = psycopg.conninfo.make_conninfo(args.dsn, user=OBSERVER, password=migrate.role_password(OBSERVER))
    if args.generated:
        from producer import generator

        seed, count = args.generated
        chosen = select(generator.generate(seed, count), args.from_index, args.to_index, key="index")
        manifest = produce(f"generated-{seed}-{count}", args.bootstrap, args.topic, conninfo,
                           args.barrier_timeout, emissions=chosen, barriers=[], partitions=3)
    else:
        if not args.scenario:
            parser.error("a scenario or --generated is required")
        chosen = select(scenarios.load(args.scenario)["emissions"], args.from_ref, args.to_ref)
        manifest = produce(args.scenario, args.bootstrap, args.topic, conninfo, args.barrier_timeout,
                           emissions=chosen, barriers=scenarios.load(args.scenario)["barriers"])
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
