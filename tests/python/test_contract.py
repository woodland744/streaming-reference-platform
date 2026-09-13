"""Booking envelope contract and RFC 8785 hashes (U3), against the shared vector files.

The same vectors run in flink/src/test/java/dc/srp/contract/ContractVectorsTest.java.
"""

import base64
import hashlib
import json
from pathlib import Path

import pytest

from producer import canonical, contract

REPO = Path(__file__).resolve().parents[2]
VECTORS = canonical.parse((REPO / "contracts/vectors/canonical-hash.json").read_bytes(), canonical.MAX_FILE_BYTES)
CASES = canonical.parse((REPO / "contracts/vectors/schema-cases.json").read_bytes(), canonical.MAX_FILE_BYTES)["cases"]


def raw_input(case):
    if "input_base64" in case:
        return base64.b64decode(case["input_base64"])
    if "input_template" in case:
        return case["input_template"].replace("@PAD@", case["pad_char"] * case["pad_count"]).encode()
    return case["input"].encode("utf-8")


@pytest.mark.parametrize("vector", VECTORS["canonical"], ids=lambda v: v["name"])
def test_canonical_vectors(vector):
    value = canonical.parse(vector["input"].encode("utf-8"))
    out = canonical.canonical_bytes(value)
    assert out == vector["canonical"].encode("utf-8")
    assert hashlib.sha256(out).hexdigest() == vector["sha256"]


@pytest.mark.parametrize("vector", VECTORS["envelopes"], ids=lambda v: v["name"])
def test_envelope_hash_vectors(vector):
    outcome = contract.validate(vector["input"].encode("utf-8"))
    assert outcome.reason is None
    assert canonical.canonical_bytes(outcome.event) == vector["canonical"].encode("utf-8")
    assert outcome.envelope_hash == vector["envelope_hash"]
    assert outcome.business_hash == vector["business_hash"]


@pytest.mark.parametrize("vector", VECTORS["rejected"], ids=lambda v: v["name"])
def test_parser_refuses_json_outside_the_safe_subset(vector):
    with pytest.raises(canonical.InvalidJson):
        canonical.parse(raw_input(vector))


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
def test_schema_cases(case):
    outcome = contract.validate(raw_input(case))
    assert (outcome.reason or "accepted") == case["outcome"]
    if outcome.reason:
        assert outcome.event is None and outcome.envelope_hash is None


def test_raw_size_limit_is_inclusive():
    padded = b'{"a":"' + b"x" * (canonical.MAX_EVENT_BYTES - 8) + b'"}'
    assert len(padded) == canonical.MAX_EVENT_BYTES
    assert canonical.parse(padded) == {"a": "x" * (canonical.MAX_EVENT_BYTES - 8)}
    with pytest.raises(canonical.InvalidJson):
        canonical.parse(padded[:-2] + b'x"}')


def test_reasons_are_the_published_contract_codes():
    codes = canonical.parse((REPO / "contracts/reason-codes.json").read_bytes(), canonical.MAX_FILE_BYTES)
    assert {c["outcome"] for c in CASES} - {"accepted"} <= set(codes["contract"])
    assert set(codes["contract"]) <= set(codes["ingestion"])


def test_schema_currencies_match_the_currency_table():
    schema = canonical.parse((REPO / "contracts/booking-envelope/v1.schema.json").read_bytes(), canonical.MAX_FILE_BYTES)
    currencies = canonical.parse((REPO / "contracts/currencies.json").read_bytes(), canonical.MAX_FILE_BYTES)["currencies"]
    assert sorted(schema["properties"]["currency"]["enum"]) == sorted(currencies)


def test_every_vector_input_is_distinct():
    inputs = [raw_input(c) for c in CASES]
    assert len(inputs) == len(set(inputs))
