"""Seeded volume generator (U6, KTD15): booking emissions for load runs, byte-identical for a
given seed, count, start and pause. Bookings are created, then updated or cancelled; every event
is a contract-valid canonical envelope. Events are 200 ms apart (5 events/s) from `start`; a
pause (index, seconds) shifts every event from that index on, so a live producer that sends
each event at its emitted_at leaves that gap in the stream (U17). dimensions() gives a revision
for every customer and property the events can name, with its required attribute (KTD70).

Usage: python -m producer.generator --seed N --count N --out PATH
"""

import argparse
import json
import random
import sys
from datetime import datetime, timedelta, timezone

from producer import canonical

START = datetime(2026, 9, 1, tzinfo=timezone.utc)
CURRENCIES = ("EUR", "USD", "JPY")
CUSTOMERS, PROPERTIES = 500, 200
SEGMENTS = ("leisure", "business", "group")
REGIONS = ("north", "south", "east", "west")


def ts(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def generate(seed, count, partitions=3, start=START, pause=None):
    rng = random.Random(seed)
    emissions, versions, created = [], {}, {}
    for i in range(count):
        t = start + timedelta(milliseconds=200 * i)
        if pause is not None and i >= pause[0]:
            t += timedelta(seconds=pause[1])
        if not versions or rng.random() < 0.6:
            booking = f"G{seed}-{len(versions) + 1:07d}"
            versions[booking] = 1
            created[booking] = (t, rng.choice(CURRENCIES), f"C{rng.randrange(CUSTOMERS)}", f"P{rng.randrange(PROPERTIES)}")
            event_type, status = "booking_created", "confirmed"
        else:
            booking = rng.choice(sorted(versions))
            versions[booking] += 1
            event_type, status = rng.choice((("booking_updated", "confirmed"), ("booking_cancelled", "cancelled")))
        booked_at, currency, customer, prop = created[booking]
        event = {"event_id": f"g{seed}-{i:08d}", "event_type": event_type, "booking_id": booking,
                 "booking_version": versions[booking], "event_time": ts(t), "emitted_at": ts(t + timedelta(milliseconds=5)),
                 "schema_version": 1, "booked_at": ts(booked_at), "customer_id": customer, "property_id": prop,
                 "status": status, "amount_minor": rng.randrange(1000, 500000), "currency": currency}
        emissions.append({"ref": f"g{i}", "partition": int(booking.rsplit("-", 1)[1]) % partitions, "event": event})
    return emissions


def dimensions(seed):
    """Revision 1 of every customer and property the generator can name, valid from 2025-01-01."""
    rng = random.Random(f"dimensions-{seed}")
    stamp = "2025-01-01T00:00:00.000000Z"
    return ([{"dimension_name": "customer", "natural_key": f"C{i}", "revision": 1, "valid_from": stamp,
              "recorded_at": stamp, "attributes": {"segment": rng.choice(SEGMENTS)}} for i in range(CUSTOMERS)]
            + [{"dimension_name": "property", "natural_key": f"P{i}", "revision": 1, "valid_from": stamp,
                "recorded_at": stamp, "attributes": {"region": rng.choice(REGIONS)}} for i in range(PROPERTIES)])


def write(seed, count, path):
    data = canonical.canonical_bytes({"seed": seed, "count": count, "emissions": generate(seed, count)})
    with open(path, "wb") as f:
        f.write(data)
    return canonical.sha256_hex(data)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    print(json.dumps({"seed": args.seed, "count": args.count, "sha256": write(args.seed, args.count, args.out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
