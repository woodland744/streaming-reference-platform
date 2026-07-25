"""Reads the scenario fixtures (scenarios/*.json) and their analytics inputs (U4).

Fixture files are JSON read through the same safe parser as events (KTD32). A structured
emission is sent as its RFC 8785 canonical bytes; a `raw` emission is sent exactly as written.
"""

from pathlib import Path

from producer import canonical

REPO = Path(__file__).resolve().parents[1]
SCENARIOS = REPO / "scenarios"
ANALYTICS = REPO / "booking-analytics/fixtures"
MAX_FIXTURE_BYTES = 1 << 20
OPEN_INTERVAL_END = "9999-12-31T00:00:00.000000Z"
CONTRACT_REASONS = frozenset(
    canonical.parse((REPO / "contracts/reason-codes.json").read_bytes(), MAX_FIXTURE_BYTES)["contract"])


def _read(path):
    return canonical.parse(path.read_bytes(), MAX_FIXTURE_BYTES)


def names():
    return sorted(p.stem for p in SCENARIOS.glob("*.json"))


def load(name):
    return _read(SCENARIOS / f"{name}.json")


def load_config(name):
    return _read(SCENARIOS / "config" / f"{name}.json")


def config(scenario):
    """The scenario's effective configuration: its base file plus overrides."""
    return {**load_config(scenario["config"]["base"]), **scenario["config"].get("overrides", {})}


def load_analytics(name, kind):
    """kind is dimensions, fees or expected."""
    return _read(ANALYTICS / kind / f"{name}.json")


def emission_bytes(emission):
    if "raw" in emission:
        return emission["raw"].encode("utf-8")
    return canonical.canonical_bytes(emission["event"])


def declared_contract_outcome(scenario, ref):
    """'accepted', or the contract reason the scenario declares for this emission."""
    for r in scenario["expected"]["rejected"]:
        if r["ref"] == ref and r["reason"] in CONTRACT_REASONS:
            return r["reason"]
    for r in scenario["expected"]["retries"]:
        if r["ref"] == ref:
            return declared_contract_outcome(scenario, r["of"])
    return "accepted"
