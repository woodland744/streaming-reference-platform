"""Booking envelope validation (R2, R42; schema in contracts/booking-envelope/).

Order: safe parse, schema_version, JSON Schema 2020-12, calendar check of every timestamp,
then status against event type. The first failing step decides the reason. The Java
validator (flink/src/main/java/dc/srp/contract/ContractValidator.java) follows the same
order; contracts/vectors/schema-cases.json keeps the two in agreement.
"""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from jsonschema import Draft202012Validator

from producer import canonical

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
SCHEMAS = {1: canonical.parse((CONTRACTS / "booking-envelope/v1.schema.json").read_bytes(), canonical.MAX_FILE_BYTES)}
VALIDATORS = {version: Draft202012Validator(schema) for version, schema in SCHEMAS.items()}
TIMESTAMP_FIELDS = ("event_time", "emitted_at", "booked_at")
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


@dataclass(frozen=True)
class Outcome:
    reason: str | None
    event: dict | None = None
    envelope_hash: str | None = None
    business_hash: str | None = None


def _calendar_ok(value):
    try:
        datetime.strptime(value, TIMESTAMP_FORMAT)
    except ValueError:
        return False
    return True


def validate(raw):
    """Validate one raw event; Outcome.reason is None when the contract accepts it."""
    try:
        event = canonical.parse(raw)
    except canonical.InvalidJson:
        return Outcome("invalid_contract")
    if not isinstance(event, dict):
        return Outcome("invalid_contract")
    version = event.get("schema_version")
    if type(version) is not int:  # bool is an int subclass and must not pass
        return Outcome("invalid_contract")
    if version not in SCHEMAS:
        return Outcome("unknown_schema_version")
    if not VALIDATORS[version].is_valid(event):
        return Outcome("invalid_contract")
    if not all(_calendar_ok(event[field]) for field in TIMESTAMP_FIELDS):
        return Outcome("invalid_contract")
    if SCHEMAS[version]["x-status-by-event-type"][event["event_type"]] != event["status"]:
        return Outcome("status_type_mismatch")
    return Outcome(None, event, canonical.envelope_hash(event), canonical.business_hash(event))
