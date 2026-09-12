"""Fixture loader (U6, R14): applies a scenario's emissions through the same database
ingestion function as the Flink sink, one transaction per event in emission order, and appends
its dimension revisions and fee entries to the source tables.

Usage: python -m loader.load SCENARIO [--phase N] [--dsn DSN]
       python -m loader.load --generated-dimensions SEED [--dsn DSN]   the generator's dimensions (U17, U18)
(connects as the `loader` role; the default DSN takes host and database from the PG* environment).
"""

import argparse
import json
import sys
from pathlib import Path

import psycopg

from database import migrate
from producer import canonical, contract, scenarios

ROLE = "loader"
MISSING_ATTRIBUTE = "dimension_missing_attribute"   # contracts/reason-codes.json "source"
REQUIRED_ATTRIBUTES = canonical.parse(
    (Path(__file__).resolve().parents[1] / "contracts/dimension-attributes.json").read_bytes(),
    canonical.MAX_FILE_BYTES)["required"]


def apply_bytes(conn, raw, source=ROLE):
    """Validate one raw event and apply it in its own transaction; returns the function's row."""
    outcome = contract.validate(raw)
    with conn.transaction():
        if outcome.reason:
            return conn.execute("SELECT * FROM ingest.reject_contract(%s, %s, %s)",
                                (raw, outcome.reason, source)).fetchone()
        return conn.execute("SELECT * FROM ingest.apply_event(%s, %s, %s, %s::jsonb, %s)",
                            (raw, outcome.envelope_hash, outcome.business_hash, json.dumps(outcome.event),
                             source)).fetchone()


def content_hash(entry):
    return canonical.sha256_hex(canonical.canonical_bytes({k: v for k, v in entry.items() if k != "phase"}))


def missing_attribute(revision):
    """True when a required attribute of the revision's dimension is not a non-empty string,
    including a revision with no attributes object at all."""
    attributes = revision.get("attributes")
    if not isinstance(attributes, dict):
        return True
    return any(not isinstance(attributes.get(a), str) or attributes.get(a) == ""
               for a in REQUIRED_ATTRIBUTES.get(revision["dimension_name"], ()))


def append_source(conn, revisions, entries):
    """Append dimension revisions and fee entries, in the order given (source commit order). An
    identical re-load is a no-op. A revision without a required attribute never enters source: it
    is recorded in source.dimension_rejection (KTD70). Returns the rejections made by this call,
    as (dimension, key, revision, reason)."""
    rejected = []
    for d in revisions:
        if missing_attribute(d):
            conn.execute(
                "INSERT INTO source.dimension_rejection (dimension_name, natural_key, revision, content_hash, reason) "
                "VALUES (%s, %s, %s, %s, %s) "
                "ON CONFLICT (dimension_name, natural_key, revision, content_hash) DO NOTHING",
                (d["dimension_name"], d["natural_key"], d["revision"], content_hash(d), MISSING_ATTRIBUTE))
            rejected.append((d["dimension_name"], d["natural_key"], d["revision"], MISSING_ATTRIBUTE))
            continue
        conn.execute(
            "INSERT INTO source.dimension_revision (dimension_name, natural_key, revision, valid_from, "
            "recorded_at, attributes, content_hash) VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s) "
            "ON CONFLICT (dimension_name, natural_key, revision, content_hash) DO NOTHING",
            (d["dimension_name"], d["natural_key"], d["revision"], d["valid_from"], d["recorded_at"],
             json.dumps(d["attributes"]), content_hash(d)))
    for f in entries:
        conn.execute(
            "INSERT INTO source.fee_entry (fee_entry_id, booking_id, property_id, entry_type, fee_minor, "
            "currency, effective_at, reversed_entry_id, content_hash) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (fee_entry_id, content_hash) DO NOTHING",
            (f["fee_entry_id"], f["booking_id"], f["property_id"], f["entry_type"], f["fee_minor"],
             f["currency"], f["effective_at"], f["reversed_entry_id"], content_hash(f)))
    return rejected


def load_source(conn, name, phase):
    """Append the scenario's dimension revisions and fee entries for one phase, in file order
    (source commit order). An identical re-load is a no-op."""
    append_source(conn, [d for d in scenarios.load_analytics(name, "dimensions")["revisions"] if d["phase"] == phase],
                  [f for f in scenarios.load_analytics(name, "fees")["entries"] if f["phase"] == phase])


def load_emissions(conn, emissions):
    """Apply the given emissions in order; returns [(ref, outcome, reason, collided)]."""
    return [(e["ref"], *apply_bytes(conn, scenarios.emission_bytes(e))) for e in emissions]


def load(conn, name, phase=None):
    """Load one phase (default: every phase in order). Returns [(ref, outcome, reason, collided)]."""
    s = scenarios.load(name)
    phases = sorted({e.get("phase", 1) for e in s["emissions"]}) if phase is None else [phase]
    results = []
    for p in phases:
        for e in s["emissions"]:
            if e.get("phase", 1) == p:
                results.append((e["ref"], *apply_bytes(conn, scenarios.emission_bytes(e))))
        if s["analytics"]:
            with conn.transaction():
                load_source(conn, name, p)
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scenario", nargs="?", choices=scenarios.names())
    parser.add_argument("--generated-dimensions", type=int, metavar="SEED")
    parser.add_argument("--phase", type=int)
    parser.add_argument("--dsn", default="")
    args = parser.parse_args(argv)
    if (args.scenario is None) == (args.generated_dimensions is None):
        parser.error("give a scenario or --generated-dimensions SEED")
    with psycopg.connect(args.dsn, user=ROLE, password=migrate.role_password(ROLE), autocommit=True) as conn:
        if args.generated_dimensions is not None:
            from producer import generator

            with conn.transaction():
                rejected = append_source(conn, generator.dimensions(args.generated_dimensions), [])
            print(f"generated dimensions appended, {len(rejected)} rejected")
            return 1 if rejected else 0
        for ref, outcome, reason, collided in load(conn, args.scenario, args.phase):
            print(f"{ref}: {outcome}" + (f" {reason}" if reason else "") + (f" (collides with {collided})" if collided else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
