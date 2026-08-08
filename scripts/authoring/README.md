# Fixture and vector authoring helpers

These scripts write the committed vector and fixture files. Every expected value in them
(canonical strings, contract outcomes, final booking rows, late identities, marts, metrics)
was worked out by hand and typed in; the scripts only expand compact tuples and serialise.
They never call the canonicaliser, the validators or any rule of the system under test, and
they import only the Python standard library: nothing from `producer/` or `flink/`, and neither
`rfc8785` nor `jsonschema`. Use them, not hand edits, when later milestones add scenarios.

| Script | Writes |
|---|---|
| `author_vectors.py` | `contracts/vectors/canonical-hash.json` |
| `author_cases.py` | `contracts/vectors/schema-cases.json` |
| `author_fixtures.py` | `scenarios/*.json`, `scenarios/config/default.json`, `booking-analytics/fixtures/{dimensions,fees,expected}/*.json` |

Regenerate from the repo root, then re-render the review page:

```
python scripts/authoring/author_vectors.py .
python scripts/authoring/author_cases.py .
python scripts/authoring/author_fixtures.py .
make fixtures-doc
```

`tests/python/test_fixture_generators.py` runs all three into a temporary directory and fails
unless the output equals the committed files byte for byte, so the files and their helpers cannot
drift apart. It also parses each helper and fails on any import outside the standard library.

## Escape-sensitive values

The scripts are ASCII-only, and the test enforces it. Some editing tools silently turn the
text `\u2028` into the character U+2028, which would change a vector without any visible
diff. So:

- an expected non-ASCII character is built with `chr()`, for example `chr(0x2028)`;
- a JSON escape inside an input is built from pieces, for example `BS + "u" + "2028"` with
  `BS = "\\"` (see `u()` in `author_vectors.py`);
- output is written with `json.dump(..., ensure_ascii=True)`, so the committed JSON files are
  ASCII too and every non-ASCII character in them is a visible `\uXXXX` escape.
