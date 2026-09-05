"""Seeded volume generator (U6, KTD15): booking emissions for load runs, byte-identical for a
given seed, count, start and pause. Bookings are created, then updated or cancelled; every event
is a contract-valid canonical envelope. Events are 200 ms apart (5 events/s) from `start`; a
pause (index, seconds) shifts every event from that index on, so a live producer that sends
each event at its emitted_at leaves that gap in the stream (U17). dimensions() gives a revision
for every customer and property the events can name, with its required attribute (KTD70);
fees() gives fee entries for the created bookings (U18).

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
    emissions, versions, created, bookings = [], {}, {}, []
    for i in range(count):
        t = start + timedelta(milliseconds=200 * i)
        if pause is not None and i >= pause[0]:
            t += timedelta(seconds=pause[1])
        if not versions or rng.random() < 0.6:
            booking = f"G{seed}-{len(versions) + 1:07d}"
            versions[booking] = 1
            bookings.append(booking)   # zero-padded and increasing: creation order is sorted order
            created[booking] = (t, rng.choice(CURRENCIES), f"C{rng.randrange(CUSTOMERS)}", f"P{rng.randrange(PROPERTIES)}")
            event_type, status = "booking_created", "confirmed"
        else:
            booking = rng.choice(bookings)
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


def fees(seed, emissions):
    """Fee entries for the generated bookings (U18): an earned fee on half of the created bookings,
    effective a day after booking, of 10 % of the booking amount, and a partial reversal of a fifth
    of those, two days after booking. Each entry matches its booking's currency and property, so
    every one is accepted (KTD53)."""
    rng = random.Random(f"fees-{seed}")
    entries = []
    for e in emissions:
        event = e["event"]
        if event["booking_version"] != 1 or rng.random() >= 0.5:
            continue
        booked = datetime.fromisoformat(event["booked_at"])
        earned = max(1, event["amount_minor"] // 10)
        fee_id = f"gf{seed}-{event['booking_id']}"
        entries.append({"fee_entry_id": fee_id, "booking_id": event["booking_id"], "property_id": event["property_id"],
                        "entry_type": "earned", "fee_minor": earned, "currency": event["currency"],
                        "effective_at": ts(booked + timedelta(days=1)), "reversed_entry_id": None})
        if rng.random() < 0.2:
            entries.append({"fee_entry_id": f"{fee_id}-r", "booking_id": event["booking_id"],
                            "property_id": event["property_id"], "entry_type": "reversal",
                            "fee_minor": -max(1, earned // 2), "currency": event["currency"],
                            "effective_at": ts(booked + timedelta(days=2)), "reversed_entry_id": fee_id})
    return entries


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
