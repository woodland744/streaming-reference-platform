"""Required dimension attributes at load (M7 carried item, KTD70): a revision whose required
attribute (contracts/dimension-attributes.json) is missing, null, not a string or empty never
enters source.dimension_revision. The loader records it in source.dimension_rejection with reason
dimension_missing_attribute; the database refuses a direct insert too."""

import json
from pathlib import Path

import psycopg
import pytest

from loader import load
from producer import canonical

REPO = Path(__file__).resolve().parents[2]
REQUIRED = canonical.parse((REPO / "contracts/dimension-attributes.json").read_bytes(),
                           canonical.MAX_FILE_BYTES)["required"]


def revision(dimension, key, attributes, rev=1):
    return {"dimension_name": dimension, "natural_key": key, "revision": rev, "valid_from": "2025-01-01T00:00:00.000000Z",
            "recorded_at": "2025-01-01T00:00:00.000000Z", "attributes": attributes}


def test_the_contract_names_a_required_attribute_per_dimension():
    assert REQUIRED == {"customer": ["segment"], "property": ["region"]}
    codes = canonical.parse((REPO / "contracts/reason-codes.json").read_bytes(), canonical.MAX_FILE_BYTES)
    assert codes["source"] == ["dimension_missing_attribute"]


def test_a_revision_without_a_required_attribute_is_rejected_at_load(db):
    good = [revision("customer", "C1", {"segment": "leisure"}), revision("property", "P1", {"region": "north"})]
    bad = [revision("property", "P2", {"name": "no region"}), revision("property", "P3", {"region": None}),
           revision("property", "P4", {"region": ""}), revision("property", "P5", {"region": 7}),
           revision("customer", "C2", {"tier": "gold"})]
    with db.connect("loader") as conn:
        with conn.transaction():
            assert load.append_source(conn, good + bad, []) == [
                ("property", "P2", 1, "dimension_missing_attribute"), ("property", "P3", 1, "dimension_missing_attribute"),
                ("property", "P4", 1, "dimension_missing_attribute"), ("property", "P5", 1, "dimension_missing_attribute"),
                ("customer", "C2", 1, "dimension_missing_attribute")]
        with conn.transaction():                                   # an identical re-load is a no-op
            load.append_source(conn, good + bad, [])
    with db.connect() as su:
        kept = su.execute("SELECT dimension_name, natural_key FROM source.dimension_revision ORDER BY load_seq").fetchall()
        rejected = su.execute("SELECT dimension_name, natural_key, revision, reason FROM source.dimension_rejection "
                              "ORDER BY rejection_id").fetchall()
    assert kept == [("customer", "C1"), ("property", "P1")]
    assert rejected == [("property", "P2", 1, "dimension_missing_attribute"),
                        ("property", "P3", 1, "dimension_missing_attribute"),
                        ("property", "P4", 1, "dimension_missing_attribute"),
                        ("property", "P5", 1, "dimension_missing_attribute"),
                        ("customer", "C2", 1, "dimension_missing_attribute")]


def test_the_rejection_never_echoes_the_payload(db):
    """Canary: a secret-looking value in every field of the rejected revision appears nowhere in
    the rejection record."""
    canary = "canary-7f3a-SECRET"
    bad = revision("property", "P9", {"name": canary, "note": canary})
    with db.connect("loader") as conn, conn.transaction():
        load.append_source(conn, [bad], [])
    with db.connect() as su:
        row = su.execute("SELECT to_jsonb(r)::text FROM source.dimension_rejection r").fetchone()[0]
    assert canary not in row and json.loads(row)["reason"] == "dimension_missing_attribute"


@pytest.mark.parametrize("dimension, attributes", [
    ("property", {"name": "x"}), ("property", {"region": None}), ("property", {"region": ""}),
    ("property", {"region": 7}), ("customer", {"tier": "gold"})])
def test_the_database_refuses_a_direct_insert_without_the_attribute(db, dimension, attributes):
    with db.connect("loader") as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("INSERT INTO source.dimension_revision (dimension_name, natural_key, revision, valid_from, "
                         "recorded_at, attributes, content_hash) VALUES (%s, 'K', 1, now(), now(), %s::jsonb, %s)",
                         (dimension, json.dumps(attributes), "0" * 64))


def test_a_revision_without_an_attributes_object_is_rejected_not_an_error(db):
    no_attributes = {k: v for k, v in revision("property", "P7", {}).items() if k != "attributes"}
    not_an_object = revision("customer", "C7", ["leisure"])
    with db.connect("loader") as conn, conn.transaction():
        assert load.append_source(conn, [no_attributes, not_an_object], []) == [
            ("property", "P7", 1, "dimension_missing_attribute"), ("customer", "C7", 1, "dimension_missing_attribute")]
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM source.dimension_revision").fetchone() == (0,)
