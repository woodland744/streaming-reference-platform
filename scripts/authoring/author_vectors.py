"""Generate contracts/vectors/canonical-hash.json from hand-typed inputs and hand-typed
expected canonical strings. It hashes the expected strings only; it never runs a
canonicaliser or validator. Usage: python scripts/authoring/author_vectors.py REPO_ROOT

This file stays ASCII-only: every non-ASCII expected character is built with chr(), and every
JSON escape in an input is built from BS + "u" + hex, so no editor or tool can silently turn
an escape into the character it names (see README.md in this directory).

Rule for every helper here: it computes no rule of the system under test, and it imports only
the Python standard library, never producer/, flink/, rfc8785 or jsonschema
(tests/python/test_fixture_generators.py enforces both the imports and byte equality).
"""
import base64
import hashlib
import json
import sys

OUT = sys.argv[1] + "/contracts/vectors/canonical-hash.json"


def h(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


BS = "\\"
def u(hexes):  # JSON text escapes, e.g. u("20ac") -> backslash u 2 0 a c
    return "".join(BS + "u" + x for x in hexes.split())

EURO, DALET, GRIN, CTRL80, OUML = chr(0x20AC), chr(0xFB33), chr(0x1F600), chr(0x80), chr(0xF6)
canonical = [
    ("nested objects and key order",
     '{"b": 1, "a": {"d": [3, 2, 1], "c": null}}',
     '{"a":{"c":null,"d":[3,2,1]},"b":1}'),
    ("keys sorted by UTF-16 code units (RFC 8785 section 3.2.3)",
     '{"' + u("20ac") + '":"Euro Sign","' + BS + 'r":"Carriage Return","' + u("fb33")
     + '":"Hebrew Letter Dalet With Dagesh","1":"One","' + u("d83d de00") + '":"Emoji: Grinning Face","'
     + u("0080") + '":"Control","' + u("00f6") + '":"Latin Small Letter O With Diaeresis"}',
     '{"' + BS + 'r":"Carriage Return","1":"One","' + CTRL80 + '":"Control","' + OUML
     + '":"Latin Small Letter O With Diaeresis","' + EURO + '":"Euro Sign","' + GRIN
     + '":"Emoji: Grinning Face","' + DALET + '":"Hebrew Letter Dalet With Dagesh"}'),
    ("string escapes: short forms, \\u00xx for other controls, everything else raw",
     '["' + u("0000 0007") + BS + "b" + BS + "t" + BS + "n" + BS + "f" + BS + "r" + u("001f") + BS + '"'
     + BS + BS + BS + "/" + u("007f 00e9 2028 feff d83d de00") + "A" + u("0042") + '"]',
     '["' + u("0000 0007") + BS + "b" + BS + "t" + BS + "n" + BS + "f" + BS + "r" + u("001f") + BS + '"'
     + BS + BS + "/" + chr(0x7F) + chr(0xE9) + chr(0x2028) + chr(0xFEFF) + GRIN + "AB" + '"]'),
    ("integers at the safe limits and negative zero",
     '[0, -0, 9007199254740991, -9007199254740991, 1, -1]',
     '[0,0,9007199254740991,-9007199254740991,1,-1]'),
    ("literals and empty containers, empty key sorts first",
     '{"z": [true, false, null], "a": {}, "": []}',
     '{"":[],"a":{},"z":[true,false,null]}'),
    ("whitespace between tokens is dropped",
     ' \t\r\n{ "a" : [ 1 , 2 ] }\n ',
     '{"a":[1,2]}'),
]

base = {
    "amount_minor": 120000, "booked_at": "2026-01-10T09:00:00.000000Z", "booking_id": "B1",
    "booking_version": 1, "currency": "EUR", "customer_id": "C1",
    "emitted_at": "2026-01-10T09:00:01.000000Z", "event_id": "e1",
    "event_time": "2026-01-10T09:00:00.000000Z", "event_type": "booking_created",
    "property_id": "P1", "schema_version": 1, "status": "confirmed",
}
BASE_CANON = ('{"amount_minor":120000,"booked_at":"2026-01-10T09:00:00.000000Z","booking_id":"B1",'
              '"booking_version":1,"currency":"EUR","customer_id":"C1",'
              '"emitted_at":"2026-01-10T09:00:01.000000Z","event_id":"e1",'
              '"event_time":"2026-01-10T09:00:00.000000Z","event_type":"booking_created",'
              '"property_id":"P1","schema_version":1,"status":"confirmed"}')
BASE_BUSINESS = ('{"amount_minor":120000,"booked_at":"2026-01-10T09:00:00.000000Z","booking_id":"B1",'
                 '"booking_version":1,"currency":"EUR","customer_id":"C1",'
                 '"event_time":"2026-01-10T09:00:00.000000Z","event_type":"booking_created",'
                 '"property_id":"P1","schema_version":1,"status":"confirmed"}')
REDELIVERED_CANON = ('{"amount_minor":120000,"booked_at":"2026-01-10T09:00:00.000000Z","booking_id":"B1",'
                     '"booking_version":1,"currency":"EUR","customer_id":"C1",'
                     '"emitted_at":"2026-01-10T09:05:00.000000Z","event_id":"e1-again",'
                     '"event_time":"2026-01-10T09:00:00.000000Z","event_type":"booking_created",'
                     '"property_id":"P1","schema_version":1,"status":"confirmed"}')
MAX_CANON = ('{"amount_minor":9007199254740991,"booked_at":"2026-01-10T09:00:00.000000Z","booking_id":"B-max",'
             '"booking_version":9007199254740991,"currency":"JPY","customer_id":"C1",'
             '"emitted_at":"2026-01-10T09:00:01.000000Z","event_id":"e-max",'
             '"event_time":"2026-01-10T09:00:00.000000Z","event_type":"booking_updated",'
             '"property_id":"P1","schema_version":1,"status":"confirmed"}')
MAX_BUSINESS = ('{"amount_minor":9007199254740991,"booked_at":"2026-01-10T09:00:00.000000Z","booking_id":"B-max",'
                '"booking_version":9007199254740991,"currency":"JPY","customer_id":"C1",'
                '"event_time":"2026-01-10T09:00:00.000000Z","event_type":"booking_updated",'
                '"property_id":"P1","schema_version":1,"status":"confirmed"}')
ZERO_CANON = BASE_CANON.replace('"amount_minor":120000', '"amount_minor":0').replace('"event_id":"e1"', '"event_id":"e-zero"')
ZERO_BUSINESS = BASE_BUSINESS.replace('"amount_minor":120000', '"amount_minor":0')

envelopes = [
    ("base envelope, already canonical", BASE_CANON, BASE_CANON, BASE_BUSINESS),
    ("same envelope reordered, spaced and with escaped ASCII: same hashes",
     '{\n  "status": "confirmed", "schema_version": 1, "property_id": "\\u0050\\u0031",\n'
     '  "event_type": "booking_created", "event_time": "2026-01-10T09:00:00.000000Z",\n'
     '  "event_id": "e1", "emitted_at": "2026-01-10T09:00:01.000000Z", "customer_id": "C1",\n'
     '  "currency": "EUR", "booking_version": 1, "booking_id": "B\\u0031",\n'
     '  "booked_at": "2026-01-10T09:00:00.000000Z", "amount_minor": 120000\n}\n',
     BASE_CANON, BASE_BUSINESS),
    ("new event_id and emitted_at, same business content: business_hash equals the base",
     REDELIVERED_CANON, REDELIVERED_CANON, BASE_BUSINESS),
    ("integers at 2^53-1 in JPY", MAX_CANON, MAX_CANON, MAX_BUSINESS),
    ("negative zero amount canonicalises to 0", ZERO_CANON.replace('"amount_minor":0', '"amount_minor":-0'),
     ZERO_CANON, ZERO_BUSINESS),
]

B = BASE_CANON
rejected = [
    ("float with a fraction", '{"a":1.5}'),
    ("integer-valued float", '{"a":2.0}'),
    ("exponent", '{"a":1E2}'),
    ("NaN", '{"a":NaN}'),
    ("Infinity", '{"a":-Infinity}'),
    ("integer above 2^53-1", '{"a":9007199254740992}'),
    ("integer below -(2^53-1)", '{"a":-9007199254740992}'),
    ("leading zero", '{"a":01}'),
    ("lone high surrogate escape", '{"a":"' + u("d800") + '"}'),
    ("lone low surrogate escape in a key", '{"' + u("dc00") + '":1}'),
    ("duplicate key", '{"a":1,"a":1}'),
    ("duplicate key in a nested object", '{"a":{"b":1,"b":2}}'),
    ("unescaped control character in a string", '{"a":"x' + chr(9) + 'y"}'),
    ("trailing data", '{"a":1} x'),
    ("two documents", '{"a":1}{"a":2}'),
    ("unterminated", '{"a":1'),
    ("33 levels of nesting", '[' * 33 + ']' * 33),
    ("empty input", ''),
]
rejected_bytes = [
    ("UTF-8 byte order mark", b'\xef\xbb\xbf' + B.encode()),
    ("invalid UTF-8 byte", b'{"a":"\xff"}'),
    ("UTF-8 encoded surrogate (CESU)", b'{"a":"\xed\xa0\x80"}'),
    ("UTF-16 with BOM", b'\xff\xfe' + '{"a":1}'.encode("utf-16-le")),
]
accepted_limits = [
    ("32 levels of nesting", '[' * 32 + ']' * 32, '[' * 32 + ']' * 32),
]

doc = {
    "description": (
        "RFC 8785 known-answer vectors shared by the Python and Java suites (KTD4). Every "
        "expected canonical string was written by hand; sha256 values are of those strings "
        "as UTF-8. 'input' is JSON text, 'input_base64' raw bytes. Parse limits: integers in "
        "[-(2^53-1), 2^53-1] only, no floats/exponents/NaN, no duplicate keys, no lone "
        "surrogates, nesting depth at most 32, strict UTF-8 without a byte order mark."),
    "canonical": [
        {"name": n, "input": i, "canonical": c, "sha256": h(c)} for n, i, c in canonical + accepted_limits
    ],
    "envelopes": [
        {"name": n, "input": i, "canonical": c, "envelope_hash": h(c),
         "business_canonical": b, "business_hash": h(b)} for n, i, c, b in envelopes
    ],
    "rejected": [{"name": n, "input": i} for n, i in rejected]
    + [{"name": n, "input_base64": base64.b64encode(b).decode()} for n, b in rejected_bytes],
}
with open(OUT, "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=2, ensure_ascii=True)
    f.write("\n")
