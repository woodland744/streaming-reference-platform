"""Seeded generator (U6): the same seed gives byte-identical emission files."""

from producer import contract, generator, scenarios


def test_same_seed_gives_byte_identical_files(tmp_path):
    a, b, c = tmp_path / "a.json", tmp_path / "b.json", tmp_path / "c.json"
    assert generator.write(7, 500, a) == generator.write(7, 500, b)
    assert a.read_bytes() == b.read_bytes()
    assert generator.write(8, 500, c) != generator.write(7, 500, a)


def test_generated_events_are_contract_valid_and_keep_one_partition_per_booking():
    seen = {}
    for e in generator.generate(3, 300):
        assert contract.validate(scenarios.emission_bytes(e)).reason is None
        assert seen.setdefault(e["event"]["booking_id"], e["partition"]) == e["partition"]


def reference_generate(seed, count, partitions=3):
    """The generator as M2 shipped it (rng.choice over sorted booking IDs, quadratic): the list it
    now keeps in creation order must give byte-identical events."""
    import random
    from datetime import timedelta

    rng = random.Random(seed)
    emissions, versions, created = [], {}, {}
    for i in range(count):
        t = generator.START + timedelta(milliseconds=200 * i)
        if not versions or rng.random() < 0.6:
            booking = f"G{seed}-{len(versions) + 1:07d}"
            versions[booking] = 1
            created[booking] = (t, rng.choice(generator.CURRENCIES), f"C{rng.randrange(500)}", f"P{rng.randrange(200)}")
            event_type, status = "booking_created", "confirmed"
        else:
            booking = rng.choice(sorted(versions))
            versions[booking] += 1
            event_type, status = rng.choice((("booking_updated", "confirmed"), ("booking_cancelled", "cancelled")))
        booked_at, currency, customer, prop = created[booking]
        event = {"event_id": f"g{seed}-{i:08d}", "event_type": event_type, "booking_id": booking,
                 "booking_version": versions[booking], "event_time": generator.ts(t),
                 "emitted_at": generator.ts(t + timedelta(milliseconds=5)), "schema_version": 1,
                 "booked_at": generator.ts(booked_at), "customer_id": customer, "property_id": prop,
                 "status": status, "amount_minor": rng.randrange(1000, 500000), "currency": currency}
        emissions.append({"ref": f"g{i}", "partition": int(booking.rsplit("-", 1)[1]) % partitions, "event": event})
    return emissions


def test_the_linear_generator_matches_the_original_byte_for_byte():
    for seed, count in ((11, 3000), (7, 400), (41, 5000)):
        assert generator.generate(seed, count) == reference_generate(seed, count)
