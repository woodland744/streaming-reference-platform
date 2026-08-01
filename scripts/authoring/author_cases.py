"""Generate contracts/vectors/schema-cases.json: a base envelope with one hand-chosen change
per case and the outcome both validators must reach. ASCII-only (see README.md here).
Usage: python scripts/authoring/author_cases.py REPO_ROOT

Rule for every helper here: it computes no rule of the system under test, and it imports only
the Python standard library, never producer/, flink/, rfc8785 or jsonschema
(tests/python/test_fixture_generators.py enforces both the imports and byte equality).
"""
import base64, json, sys

BS = "\\"
BASE = {
    "event_id": "e1", "event_type": "booking_created", "booking_id": "B1", "booking_version": 1,
    "event_time": "2026-01-10T09:00:00.000000Z", "emitted_at": "2026-01-10T09:00:01.000000Z",
    "schema_version": 1, "booked_at": "2026-01-10T09:00:00.000000Z", "customer_id": "C1",
    "property_id": "P1", "status": "confirmed", "amount_minor": 120000, "currency": "EUR",
}

def text(obj):
    return json.dumps(obj, separators=(",", ":"))

def env(**changes):
    obj = dict(BASE)
    for k, v in changes.items():
        if v is DROP:
            obj.pop(k)
        else:
            obj[k] = v
    return text(obj)

DROP = object()

def raw_field(field, literal):
    """The base envelope with one field's value replaced by literal JSON text."""
    obj = dict(BASE)
    obj[field] = "@@"
    return text(obj).replace('"@@"', literal)

cases = [
    ("base envelope", env(), "accepted"),
    ("booking_updated with confirmed", env(event_type="booking_updated"), "accepted"),
    ("booking_cancelled with cancelled", env(event_type="booking_cancelled", status="cancelled"), "accepted"),
    ("booking_deleted with deleted", env(event_type="booking_deleted", status="deleted"), "accepted"),
    ("amount 2^53-1", env(amount_minor=9007199254740991), "accepted"),
    ("amount 0", env(amount_minor=0), "accepted"),
    ("id of 128 characters", env(booking_id="B" * 128), "accepted"),
    ("id with dot, colon, dash and underscore", env(event_id="a.b:c-d_e"), "accepted"),
    ("leap day in a leap year", env(booked_at="2028-02-29T00:00:00.000000Z"), "accepted"),
    ("JPY currency", env(currency="JPY"), "accepted"),
    # unknown_schema_version is decided before the payload is validated
    ("schema_version 2 with an otherwise invalid payload", text({"schema_version": 2, "x": True}), "unknown_schema_version"),
    ("schema_version 0", env(schema_version=0), "unknown_schema_version"),
    ("schema_version as a string", env(schema_version="1"), "invalid_contract"),
    ("schema_version true", env(schema_version=True), "invalid_contract"),
    ("schema_version missing", env(schema_version=DROP), "invalid_contract"),
    ("schema_version null", env(schema_version=None), "invalid_contract"),
    # status and event type
    ("booking_cancelled with confirmed", env(event_type="booking_cancelled"), "status_type_mismatch"),
    ("booking_created with cancelled", env(status="cancelled"), "status_type_mismatch"),
    ("booking_updated with deleted", env(event_type="booking_updated", status="deleted"), "status_type_mismatch"),
    ("booking_deleted with confirmed", env(event_type="booking_deleted"), "status_type_mismatch"),
    ("unknown event_type", env(event_type="booking_moved"), "invalid_contract"),
    ("unknown status", env(status="pending"), "invalid_contract"),
    # timestamps
    ("timestamp with +00:00", env(event_time="2026-01-10T09:00:00.000000+00:00"), "invalid_contract"),
    ("timestamp with five fractional digits", env(event_time="2026-01-10T09:00:00.00000Z"), "invalid_contract"),
    ("timestamp with seven fractional digits", env(event_time="2026-01-10T09:00:00.0000000Z"), "invalid_contract"),
    ("timestamp without fraction", env(emitted_at="2026-01-10T09:00:01Z"), "invalid_contract"),
    ("timestamp with lowercase z", env(booked_at="2026-01-10T09:00:00.000000z"), "invalid_contract"),
    ("timestamp with a space separator", env(booked_at="2026-01-10 09:00:00.000000Z"), "invalid_contract"),
    ("timestamp with a trailing newline", env(event_time="2026-01-10T09:00:00.000000Z\n"), "invalid_contract"),
    ("29 February in a common year", env(event_time="2026-02-29T00:00:00.000000Z"), "invalid_contract"),
    ("31 April", env(event_time="2026-04-31T00:00:00.000000Z"), "invalid_contract"),
    ("leap second", env(event_time="2026-12-31T23:59:60.000000Z"), "invalid_contract"),
    ("hour 24", env(event_time="2026-01-10T24:00:00.000000Z"), "invalid_contract"),
    ("year 0000", env(booked_at="0000-01-01T00:00:00.000000Z"), "invalid_contract"),
    ("month 13", env(booked_at="2026-13-01T00:00:00.000000Z"), "invalid_contract"),
    # numbers
    ("amount 2^53", env(amount_minor=9007199254740992), "invalid_contract"),
    ("amount -1", env(amount_minor=-1), "invalid_contract"),
    ("amount with a fraction", raw_field("amount_minor", "1200.5"), "invalid_contract"),
    ("amount as an integer-valued float", raw_field("amount_minor", "120000.0"), "invalid_contract"),
    ("amount with an exponent", raw_field("amount_minor", "12E4"), "invalid_contract"),
    ("amount as a string", env(amount_minor="120000"), "invalid_contract"),
    ("booking_version 0", env(booking_version=0), "invalid_contract"),
    ("booking_version as a string", env(booking_version="1"), "invalid_contract"),
    ("booking_version true", env(booking_version=True), "invalid_contract"),
    # identifiers and fields
    ("id with a trailing newline", env(booking_id="B1\n"), "invalid_contract"),
    ("id with a space", env(customer_id="C 1"), "invalid_contract"),
    ("empty id", env(property_id=""), "invalid_contract"),
    ("id of 129 characters", env(booking_id="B" * 129), "invalid_contract"),
    ("id starting with a dash", env(event_id="-e1"), "invalid_contract"),
    ("non-ASCII id", raw_field("booking_id", '"B' + BS + 'u00e9"'), "invalid_contract"),
    ("currency GBP", env(currency="GBP"), "invalid_contract"),
    ("lowercase currency", env(currency="eur"), "invalid_contract"),
    ("extra field", text({**BASE, "note": "x"}), "invalid_contract"),
    ("missing amount_minor", env(amount_minor=DROP), "invalid_contract"),
    ("null amount_minor", env(amount_minor=None), "invalid_contract"),
    ("nested object as booking_id", env(booking_id={"id": "B1"}), "invalid_contract"),
    # parsing
    ("top-level array", "[" + env() + "]", "invalid_contract"),
    ("top-level string", '"e1"', "invalid_contract"),
    ("malformed JSON", env()[:-1], "invalid_contract"),
    ("trailing data", env() + " x", "invalid_contract"),
    ("duplicate key", env()[:-1] + ',"currency":"EUR"}', "invalid_contract"),
    ("lone surrogate in a value", raw_field("customer_id", '"C' + BS + 'ud800"'), "invalid_contract"),
    ("NaN amount", raw_field("amount_minor", "NaN"), "invalid_contract"),
    ("deeply nested extra field", text({**BASE, "x": "@@"}).replace('"@@"', "[" * 40 + "]" * 40), "invalid_contract"),
]
byte_cases = [
    ("byte order mark before a valid envelope", b"\xef\xbb\xbf" + env().encode(), "invalid_contract"),
    ("invalid UTF-8 inside a string", env(customer_id="C1").replace('"C1"', '"C@"').encode().replace(b"@", b"\xff"), "invalid_contract"),
]
# Line terminators that Python's and Java's `$` treat differently: CR, NEL, LS and PS at the
# end of every identifier and timestamp field. json.dumps escapes them in the input text; the
# raw variants put the UTF-8 character itself into the input.
TERMINATORS = [0x0D, 0x85, 0x2028, 0x2029]
ID_FIELDS = ["event_id", "booking_id", "customer_id", "property_id"]
TS_FIELDS = ["event_time", "emitted_at", "booked_at"]
for field in ID_FIELDS + TS_FIELDS:
    for code in TERMINATORS:
        cases.append(("%s ending in U+%04X" % (field, code), env(**{field: BASE[field] + chr(code)}), "invalid_contract"))
raw_text_cases = []
for code in TERMINATORS[1:]:
    raw_text_cases.append(("event_id ending in a raw U+%04X" % code,
                           json.dumps({**BASE, "event_id": "e1" + chr(code)}, separators=(",", ":"), ensure_ascii=False),
                           "invalid_contract"))

pad_cases = [
    # 16 KiB limit on the raw event: the padding goes into a field that would otherwise be valid
    ("event of 16385 bytes", env(customer_id="@PAD@"), "x", 16385 - len(env(customer_id=""))),
    ("event of exactly 16384 bytes is parsed, then fails only on the id length", env(customer_id="@PAD@"), "x", 16384 - len(env(customer_id=""))),
]

doc = {
    "description": (
        "Contract cases shared by the Python and Java validators (U3). 'outcome' is 'accepted' or "
        "the reason code. Inputs are JSON text ('input'), raw bytes ('input_base64'), or "
        "'input_template' with '@PAD@' replaced by 'pad_char' repeated 'pad_count' times. The "
        "raw event limit is 16384 bytes."),
    "cases": [{"name": n, "input": i, "outcome": o} for n, i, o in cases + raw_text_cases]
    + [{"name": n, "input_base64": base64.b64encode(b).decode(), "outcome": o} for n, b, o in byte_cases]
    + [{"name": n, "input_template": t, "pad_char": c, "pad_count": k, "outcome": "invalid_contract"}
       for n, t, c, k in pad_cases],
}
with open(sys.argv[1] + "/contracts/vectors/schema-cases.json", "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=2, ensure_ascii=True)
    f.write("\n")
