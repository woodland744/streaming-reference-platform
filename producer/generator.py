"""Seeded volume generator (U6, KTD15): booking emissions for load runs, byte-identical for a
given seed and count. Bookings are created, then updated or cancelled; every event is a
contract-valid canonical envelope.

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


def ts(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def generate(seed, count, partitions=3):
    rng = random.Random(seed)
    emissions, versions, created = [], {}, {}
    for i in range(count):
        t = START + timedelta(milliseconds=200 * i)
        if not versions or rng.random() < 0.6:
            booking = f"G{seed}-{len(versions) + 1:07d}"
            versions[booking] = 1
            created[booking] = (t, rng.choice(CURRENCIES), f"C{rng.randrange(500)}", f"P{rng.randrange(200)}")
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
