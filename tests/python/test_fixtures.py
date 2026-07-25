"""Scenario fixtures and the hand-written oracle (U4): structure, contract outcomes, hashes.

These checks are structural. They never recompute the ingestion or analytics rules, so the
oracle stays independent of the code under test. The contract outcome check also runs in
Java (flink/src/test/java/dc/srp/contract/FixtureContractTest.java).
"""

import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

from producer import canonical, contract, scenarios

REPO = Path(__file__).resolve().parents[2]
REASONS = json.loads((REPO / "contracts/reason-codes.json").read_bytes())
CURRENCIES = json.loads((REPO / "contracts/currencies.json").read_bytes())["currencies"]
NAMES = scenarios.names()
ANALYTICS = [n for n in NAMES if scenarios.load(n)["analytics"]]


def by_ref(scenario):
    return {e["ref"]: e for e in scenario["emissions"]}


def test_fixture_set_is_complete():
    assert len(NAMES) == 15
    assert len(ANALYTICS) == 6
    for kind in ("dimensions", "fees", "expected"):
        present = sorted(p.stem for p in (REPO / "booking-analytics/fixtures" / kind).glob("*.json"))
        assert present == sorted(ANALYTICS)


def test_every_fixture_file_is_safe_json():
    files = [*(REPO / "scenarios").rglob("*.json"), *(REPO / "booking-analytics/fixtures").rglob("*.json")]
    assert files
    for path in files:
        canonical.parse(path.read_bytes(), max_bytes=scenarios.MAX_FIXTURE_BYTES)


@pytest.mark.parametrize("name", NAMES)
def test_declared_sets_are_disjoint_and_complete(name):
    s = scenarios.load(name)
    exp = s["expected"]
    refs = [e["ref"] for e in s["emissions"]]
    assert len(refs) == len(set(refs)), "emission refs must be unique"
    declared = exp["accepted"] + [r["ref"] for r in exp["retries"]] + [r["ref"] for r in exp["rejected"]]
    assert Counter(declared) == Counter(refs), "every emission is accepted, a retry or rejected, exactly once"
    contract_valid = {r for r in refs if scenarios.declared_contract_outcome(s, r) == "accepted"}
    assert set(exp["late"]) <= contract_valid


@pytest.mark.parametrize("name", NAMES)
def test_rejections_use_published_codes_and_collide_with_earlier_emissions(name):
    s = scenarios.load(name)
    order = [e["ref"] for e in s["emissions"]]
    accepted = set(s["expected"]["accepted"])
    for r in s["expected"]["rejected"]:
        assert r["reason"] in REASONS["ingestion"]
        if r["reason"] in REASONS["contract"]:
            assert "collides_with" not in r
        else:
            assert r["collides_with"] in accepted
            assert order.index(r["collides_with"]) < order.index(r["ref"])


@pytest.mark.parametrize("name", NAMES)
def test_retries_repeat_an_earlier_emission_byte_for_byte(name):
    s = scenarios.load(name)
    refs = by_ref(s)
    order = [e["ref"] for e in s["emissions"]]
    for r in s["expected"]["retries"]:
        assert order.index(r["of"]) < order.index(r["ref"])
        assert scenarios.emission_bytes(refs[r["ref"]]) == scenarios.emission_bytes(refs[r["of"]])
        assert refs[r["ref"]]["partition"] == refs[r["of"]]["partition"]


@pytest.mark.parametrize("name", NAMES)
def test_every_emission_validates_to_its_declared_outcome(name):
    s = scenarios.load(name)
    for e in s["emissions"]:
        outcome = contract.validate(scenarios.emission_bytes(e))
        assert (outcome.reason or "accepted") == scenarios.declared_contract_outcome(s, e["ref"]), e["ref"]


@pytest.mark.parametrize("name", NAMES)
def test_partitions_follow_the_booking(name):
    s = scenarios.load(name)
    partitions = scenarios.config(s)["partitions"]
    seen = {}
    for e in s["emissions"]:
        assert 0 <= e["partition"] < partitions
        if "event" in e:
            booking = e["event"]["booking_id"]
            assert seen.setdefault(booking, e["partition"]) == e["partition"], booking
    refs = by_ref(s)
    for r in s["expected"]["rejected"]:
        if "collides_with" in r:
            assert refs[r["ref"]]["partition"] == refs[r["collides_with"]]["partition"]


@pytest.mark.parametrize("name", NAMES)
def test_final_booking_rows_match_their_events(name):
    s = scenarios.load(name)
    refs = by_ref(s)
    accepted = set(s["expected"]["accepted"])
    rows = s["expected"]["bookings"]
    booked = {refs[r]["event"]["booking_id"] for r in accepted}
    assert sorted(row["booking_id"] for row in rows) == sorted(booked), "one final row per accepted booking"
    for row in rows:
        assert row["event_ref"] in accepted
        event = refs[row["event_ref"]]["event"]
        for field, value in row.items():
            if field != "event_ref":
                assert event[field] == value, (row["booking_id"], field)


def test_config_overrides_name_known_settings():
    default = scenarios.load_config("default")
    for name in NAMES:
        overrides = scenarios.load(name)["config"].get("overrides", {})
        assert set(overrides) <= set(default) | {"fault_halt_after_commits"}


# --------------------------------------------------------------------------- analytics oracle
@pytest.mark.parametrize("name", ANALYTICS)
def test_analytics_expectations_reference_known_inputs(name):
    s = scenarios.load(name)
    dims, fees, expected = (scenarios.load_analytics(name, kind) for kind in ("dimensions", "fees", "expected"))
    phases = [p["phase"] for p in expected["phases"]]
    assert phases == list(range(1, len(phases) + 1))
    input_phases = {e.get("phase", 1) for e in s["emissions"]} | {d["phase"] for d in dims["revisions"]} \
        | {f["phase"] for f in fees["entries"]}
    assert input_phases <= set(phases)
    event_ids = {e["event"]["event_id"] for e in s["emissions"] if "event" in e}
    bookings = {e["event"]["booking_id"] for e in s["emissions"] if "event" in e}
    dim_keys = {(d["dimension_name"], d["natural_key"], d["revision"]) for d in dims["revisions"]}
    fee_entries = fees["entries"]
    fee_ids = {f["fee_entry_id"] for f in fee_entries}
    for p in expected["phases"]:
        assert p["publication"] in ("published", "blocked_unresolved")
        assert (p["published_phase"] == p["phase"]) == (p["publication"] == "published")
        assert set(p["fct_booking_event"]) <= event_ids
        assert {b["booking_id"] for b in p["fct_booking"]} <= bookings
        for kind, rows in (("customer", p["dim_customer_history"]), ("property", p["dim_property_history"])):
            for r in rows:
                assert (kind, r["natural_key"], r["revision"]) in dim_keys
                assert r["valid_from"] < r["valid_to"]
                assert r["is_current"] == (r["valid_to"] == scenarios.OPEN_INTERVAL_END)
        assert {f["fee_entry_id"] for f in p["fct_booking_fee"]} <= fee_ids
        for r in p["fee_rejections"]:
            assert r["reason"] in REASONS["fee"]
            assert fee_entries[r["entry_index"]]["fee_entry_id"] == r["fee_entry_id"]
        for r in p["fee_retries"]:
            assert fee_entries[r["entry_index"]]["fee_entry_id"] == r["fee_entry_id"]
        if p["unresolved"]:
            assert p["publication"] == "blocked_unresolved"
        for row in p["mart_booking_daily"] + p["mart_fee_daily"]:
            assert row["currency"] in CURRENCIES
        for m in p["metrics"]:
            assert m["filter"]["currency"] in CURRENCIES
            rate = m["cancellation_rate"]
            if m["bookings"] == 0:
                assert rate is None
            else:
                assert rate["denominator"] == m["bookings"] and 0 <= rate["numerator"] <= m["bookings"]


@pytest.mark.parametrize("name", ANALYTICS)
def test_fee_inputs_are_well_formed(name):
    for f in scenarios.load_analytics(name, "fees")["entries"]:
        assert f["currency"] in CURRENCIES
        if f["entry_type"] == "earned":
            assert f["fee_minor"] > 0 and f["reversed_entry_id"] is None
        else:
            assert f["entry_type"] == "reversal" and f["fee_minor"] < 0 and f["reversed_entry_id"]


# --------------------------------------------------------------------------- hashes and doc
def run_fixture_hash(lc_all, tz):
    env = {**os.environ, "LC_ALL": lc_all, "LANG": lc_all, "TZ": tz}
    result = subprocess.run([sys.executable, str(REPO / "scripts/fixture_hash.py")], capture_output=True,
                            text=True, env=env, check=True)
    return json.loads(result.stdout)


def test_fixture_hashes_are_stable_across_locales_and_time_zones():
    a = run_fixture_hash("en_US.UTF-8", "UTC")
    b = run_fixture_hash("tr_TR.UTF-8", "Asia/Tokyo")
    assert (a["locale"], a["tz"]) == ("en_US.UTF-8", ["UTC", "UTC"])
    assert (b["locale"], b["tz"]) == ("tr_TR.UTF-8", ["JST", "JST"])
    assert a["files"] == b["files"] and a["manifest_sha256"] == b["manifest_sha256"]
    assert len(a["files"]) >= 15 + 18 + 5


def test_fixtures_doc_is_current():
    rendered = subprocess.run([sys.executable, str(REPO / "scripts/render_fixtures.py")], capture_output=True,
                              check=True).stdout
    assert rendered == (REPO / "docs/fixtures.md").read_bytes(), "run: python scripts/render_fixtures.py > docs/fixtures.md"
