"""Safe JSON parsing and RFC 8785 canonical hashing (KTD4).

Every reader of event or fixture JSON parses through `parse`, which accepts only the subset
the contract can hash identically in Python and Java: strict UTF-8 without a byte order
mark, integers in [-(2^53-1), 2^53-1], no floats, exponents or NaN, no duplicate keys, no
lone surrogates and nesting depth at most 32. Canonical bytes come from the pinned
`rfc8785` package; flink/src/main/java/dc/srp/contract/Canonical.java implements the same
rules and both pass contracts/vectors/canonical-hash.json.
"""

import hashlib
import json

import rfc8785

MAX_EVENT_BYTES = 16 * 1024
MAX_FILE_BYTES = 1 << 20  # contract and fixture files
MAX_DEPTH = 32
MAX_SAFE_INTEGER = 2**53 - 1
BUSINESS_EXCLUDED = ("event_id", "emitted_at")


class InvalidJson(ValueError):
    """Input outside the safe JSON subset."""


def _no_float(text):
    raise InvalidJson(f"non-integer number {text!r}")


def _safe_int(text):
    if len(text) > 17:  # longer than "-9007199254740991"
        raise InvalidJson(f"integer {text[:20]!r}... out of range")
    value = int(text)
    if abs(value) > MAX_SAFE_INTEGER:
        raise InvalidJson(f"integer {text} out of range")
    return value


def _no_constant(name):
    raise InvalidJson(f"{name} is not allowed")


def _unique_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise InvalidJson(f"duplicate key {key!r}")
        obj[key] = value
    return obj


def _has_lone_surrogate(text):
    return any(0xD800 <= ord(ch) <= 0xDFFF for ch in text)


def _check_tree(value):
    """Depth and lone-surrogate checks, iteratively so depth never costs recursion."""
    stack = [(value, 1)]
    while stack:
        node, depth = stack.pop()
        if isinstance(node, (dict, list)):
            if depth > MAX_DEPTH:
                raise InvalidJson(f"nesting deeper than {MAX_DEPTH}")
            items = node.items() if isinstance(node, dict) else enumerate(node)
            for key, child in items:
                if isinstance(key, str) and _has_lone_surrogate(key):
                    raise InvalidJson("lone surrogate in a key")
                stack.append((child, depth + 1))
        elif isinstance(node, str) and _has_lone_surrogate(node):
            raise InvalidJson("lone surrogate in a string")


def _float(text):
    return float(text)


def parse(raw, max_bytes=MAX_EVENT_BYTES, allow_floats=False):
    """Parse bytes into dicts, lists, str, int, bool and None, or raise InvalidJson.

    allow_floats keeps finite floats for JSON that is never hashed (Flink REST responses,
    metric samples); every other rule still applies (KTD50)."""
    if len(raw) > max_bytes:
        raise InvalidJson(f"input of {len(raw)} bytes exceeds {max_bytes}")
    if raw.startswith(b"\xef\xbb\xbf"):
        raise InvalidJson("byte order mark")
    try:
        text = raw.decode("utf-8")
        value = json.loads(text, object_pairs_hook=_unique_keys, parse_float=_float if allow_floats else _no_float,
                           parse_int=_safe_int, parse_constant=_no_constant)
    except InvalidJson:
        raise
    except (ValueError, RecursionError) as exc:  # UnicodeDecodeError and JSONDecodeError are ValueErrors
        raise InvalidJson(str(exc)) from None
    _check_tree(value)
    return value


def canonical_bytes(value):
    return rfc8785.dumps(value)


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def envelope_hash(event):
    """Identity of the full envelope (R3, KTD4)."""
    return sha256_hex(canonical_bytes(event))


def business_hash(event):
    """Identity of the business content: the envelope without event_id and emitted_at."""
    return sha256_hex(canonical_bytes({k: v for k, v in event.items() if k not in BUSINESS_EXCLUDED}))
