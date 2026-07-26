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
